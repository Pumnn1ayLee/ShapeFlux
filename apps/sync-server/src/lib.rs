mod auth;
mod replication;

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use sync_core::{
    ChangeEnvelope, Checkpoint, Mutation, Record, RecordChange, ShapeSpec, SyncEngine, SyncError,
};
use sync_log::{DurableEventLog, EventLog, EventLogError};
use sync_protocol::{ClientMessage, ServerMessage};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, RwLock, broadcast, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

pub use auth::{
    AccessControlConfig, AccessControlError, AccessRegistry, PrincipalPolicy, RegisteredShape,
};
pub use replication::{ReplicationPhase, ReplicationStatus, SyncServerReplicationConfig};

#[derive(Debug, Clone)]
pub struct SyncServerConfig {
    pub listen_addr: String,
    pub status_listen_addr: Option<String>,
    pub control_api_enabled: bool,
    pub control_api_token: Option<String>,
    pub event_log_path: PathBuf,
    pub checkpoint_store_path: PathBuf,
    pub access_control_path: Option<PathBuf>,
    pub seed_demo_data: bool,
    pub replication: Option<SyncServerReplicationConfig>,
}

impl Default for SyncServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:7000".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path: PathBuf::from("./target/sync-server-events.jsonl"),
            checkpoint_store_path: PathBuf::from("./target/sync-server-checkpoints.json"),
            access_control_path: None,
            seed_demo_data: false,
            replication: None,
        }
    }
}

#[derive(Debug)]
pub struct RunningServer {
    local_addr: SocketAddr,
    status_addr: Option<SocketAddr>,
    connection_tasks: std::sync::Arc<AsyncMutex<Vec<JoinHandle<()>>>>,
    replication_task: Option<JoinHandle<()>>,
    status_task: Option<JoinHandle<()>>,
    replication_status: Option<replication::ReplicationStatusHandle>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), SyncServerError>>,
}

impl RunningServer {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn status_addr(&self) -> Option<SocketAddr> {
        self.status_addr
    }

    pub fn replication_status(&self) -> Option<ReplicationStatus> {
        self.replication_status.as_ref().map(|status| {
            status
                .lock()
                .expect("replication status mutex poisoned")
                .clone()
        })
    }

    pub async fn shutdown(mut self) -> Result<(), SyncServerError> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }

        if let Some(replication_task) = self.replication_task.take() {
            replication_task.abort();
            let _ = replication_task.await;
        }

        if let Some(status_task) = self.status_task.take() {
            status_task.abort();
            let _ = status_task.await;
        }

        self.task.await.map_err(SyncServerError::Join)??;

        let handles = {
            let mut handles = self.connection_tasks.lock().await;
            std::mem::take(&mut *handles)
        };
        for handle in handles {
            handle.await.map_err(SyncServerError::Join)?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCheckpoint {
    pub client_id: String,
    pub shape_id: String,
    pub last_acked_checkpoint: Checkpoint,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub ready: bool,
    pub active_connections: usize,
    pub server_checkpoint: Checkpoint,
    pub replication: Option<ReplicationStatus>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationStatusResponse {
    pub enabled: bool,
    pub ready: bool,
    pub status: Option<ReplicationStatus>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlSummaryResponse {
    pub enabled: bool,
    pub control_api_auth_enabled: bool,
    pub server_checkpoint: Checkpoint,
    pub active_connections: usize,
    pub event_log_path: String,
    pub event_log_backend: String,
    pub checkpoint_store_path: String,
    pub access_control_enabled: bool,
    pub registered_principal_count: usize,
    pub registered_shape_count: usize,
    pub stored_checkpoint_count: usize,
    pub replication_enabled: bool,
    pub replication_ready: bool,
    pub replication: Option<ReplicationStatus>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlPrincipalsResponse {
    pub enabled: bool,
    pub access_control_enabled: bool,
    pub principals: Vec<PrincipalPolicy>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlShapesResponse {
    pub enabled: bool,
    pub access_control_enabled: bool,
    pub shapes: Vec<RegisteredShape>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlCheckpointsResponse {
    pub enabled: bool,
    pub checkpoints: Vec<StoredCheckpoint>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlEventsResponse {
    pub enabled: bool,
    pub from_exclusive: Checkpoint,
    pub head_checkpoint: Checkpoint,
    pub limit: usize,
    pub returned: usize,
    pub has_more: bool,
    pub events: Vec<ChangeEnvelope>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlAccessControlResponse {
    pub enabled: bool,
    pub configured: bool,
    pub path: Option<String>,
    pub principal_count: usize,
    pub shape_count: usize,
    pub config: Option<AccessControlConfig>,
    pub updated_at_epoch_ms: u128,
}

#[derive(Debug)]
pub struct SessionCheckpointStore {
    path: PathBuf,
    records: Mutex<BTreeMap<String, StoredCheckpoint>>,
}

impl SessionCheckpointStore {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, SyncServerError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let records = if path.exists() {
            let content = std::fs::read_to_string(&path)?;
            if content.trim().is_empty() {
                BTreeMap::new()
            } else {
                serde_json::from_str(&content)?
            }
        } else {
            BTreeMap::new()
        };

        Ok(Self {
            path,
            records: Mutex::new(records),
        })
    }

    pub fn last_acked(&self, client_id: &str, shape_id: &str) -> Option<Checkpoint> {
        self.records
            .lock()
            .expect("checkpoint store mutex poisoned")
            .get(&session_key(client_id, shape_id))
            .map(|record| record.last_acked_checkpoint)
    }

    pub fn ack(
        &self,
        client_id: &str,
        shape_id: &str,
        checkpoint: Checkpoint,
    ) -> Result<(), SyncServerError> {
        let key = session_key(client_id, shape_id);
        let mut records = self
            .records
            .lock()
            .expect("checkpoint store mutex poisoned");
        records.insert(
            key,
            StoredCheckpoint {
                client_id: client_id.to_string(),
                shape_id: shape_id.to_string(),
                last_acked_checkpoint: checkpoint,
                updated_at_epoch_ms: now_epoch_ms(),
            },
        );
        persist_checkpoint_map(&self.path, &records)?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> usize {
        self.records
            .lock()
            .expect("checkpoint store mutex poisoned")
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.records
            .lock()
            .expect("checkpoint store mutex poisoned")
            .is_empty()
    }
    pub fn list(&self) -> Vec<StoredCheckpoint> {
        self.records
            .lock()
            .expect("checkpoint store mutex poisoned")
            .values()
            .cloned()
            .collect()
    }
}

#[derive(Debug)]
struct SubscriptionState {
    shape: ShapeSpec,
    sent_checkpoint: Checkpoint,
}

#[derive(Debug, Default)]
struct AccessControlRuntime {
    path: Option<PathBuf>,
    config: Option<AccessControlConfig>,
    registry: Option<auth::AccessRegistry>,
}

#[derive(Debug)]
struct AppState {
    engine: RwLock<SyncEngine>,
    event_log: AsyncMutex<DurableEventLog>,
    checkpoints: SessionCheckpointStore,
    notifications: broadcast::Sender<ServerNotification>,
    replication_status: Option<replication::ReplicationStatusHandle>,
    access_control: RwLock<AccessControlRuntime>,
    control_api_enabled: bool,
    control_api_token: Option<String>,
    active_connections: AtomicUsize,
    websocket_connections_accepted_total: AtomicU64,
    websocket_connections_closed_total: AtomicU64,
    mutations_accepted_total: AtomicU64,
    external_changes_applied_total: AtomicU64,
    replication_apply_success_total: AtomicU64,
    replication_apply_failure_total: AtomicU64,
    status_requests: Mutex<BTreeMap<(String, u16), u64>>,
    trace_events: Mutex<VecDeque<TraceEvent>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TraceEvent {
    timestamp_epoch_ms: u128,
    event: String,
    fields: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
struct StatusRequestCount {
    path: String,
    status_code: u16,
    count: u64,
}

#[derive(Debug, Clone)]
enum ServerNotification {
    Checkpoint,
    AccessControlUpdated,
}

#[derive(Debug, Clone)]
struct MetricsSnapshot {
    websocket_connections_accepted_total: u64,
    websocket_connections_closed_total: u64,
    mutations_accepted_total: u64,
    external_changes_applied_total: u64,
    replication_apply_success_total: u64,
    replication_apply_failure_total: u64,
    status_requests: Vec<StatusRequestCount>,
}

const TRACE_EVENT_CAPACITY: usize = 256;
const DEFAULT_CONTROL_EVENTS_LIMIT: usize = 100;
const MAX_CONTROL_EVENTS_LIMIT: usize = 1_000;
const MAX_CONTROL_BODY_BYTES: usize = 256 * 1024;

#[derive(Debug, Default)]
struct ParsedRequestTarget {
    path: String,
    query: BTreeMap<String, String>,
}

#[derive(Debug)]
struct HttpRequest {
    method: String,
    target: ParsedRequestTarget,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ControlApiErrorResponse {
    code: String,
    error: String,
}

#[derive(Debug, Error)]
enum ControlApiError {
    #[error("ShapeFlux access-control path is not configured")]
    AccessControlPathNotConfigured,
    #[error("ShapeFlux access-control request body is required")]
    MissingAccessControlBody,
    #[error("invalid ShapeFlux access-control payload: {0}")]
    InvalidAccessControlPayload(String),
    #[error("failed to persist ShapeFlux access-control config: {0}")]
    AccessControlPersistFailed(String),
}

#[derive(Debug, Error)]
enum ControlApiAuthError {
    #[error("missing ShapeFlux control API token")]
    MissingControlApiToken,
    #[error("invalid ShapeFlux control API token")]
    InvalidControlApiToken,
}

impl ControlApiAuthError {
    fn status_code(&self) -> u16 {
        401
    }

    fn code(&self) -> &'static str {
        match self {
            Self::MissingControlApiToken => "missing_control_api_token",
            Self::InvalidControlApiToken => "invalid_control_api_token",
        }
    }

    fn into_response(self) -> ControlApiErrorResponse {
        ControlApiErrorResponse {
            code: self.code().to_string(),
            error: self.to_string(),
        }
    }
}

impl ControlApiError {
    fn status_code(&self) -> u16 {
        match self {
            Self::AccessControlPathNotConfigured => 409,
            Self::MissingAccessControlBody | Self::InvalidAccessControlPayload(_) => 400,
            Self::AccessControlPersistFailed(_) => 500,
        }
    }

    fn code(&self) -> &'static str {
        match self {
            Self::AccessControlPathNotConfigured => "access_control_path_not_configured",
            Self::MissingAccessControlBody => "missing_access_control_body",
            Self::InvalidAccessControlPayload(_) => "invalid_access_control_payload",
            Self::AccessControlPersistFailed(_) => "access_control_persist_failed",
        }
    }

    fn into_response(self) -> ControlApiErrorResponse {
        ControlApiErrorResponse {
            code: self.code().to_string(),
            error: self.to_string(),
        }
    }
}

#[derive(Debug, Error)]
pub enum HttpRequestParseError {
    #[error("malformed http request line")]
    InvalidRequestLine,
    #[error("invalid http header")]
    InvalidHeader,
    #[error("unsupported transfer-encoding")]
    UnsupportedTransferEncoding,
    #[error("invalid content-length header")]
    InvalidContentLength,
    #[error("request body exceeds {limit} bytes")]
    BodyTooLarge { limit: usize },
    #[error("request body was truncated")]
    TruncatedBody,
    #[error("http headers exceed {limit} bytes")]
    HeadersTooLarge { limit: usize },
}

impl HttpRequestParseError {
    fn status_code(&self) -> u16 {
        match self {
            Self::BodyTooLarge { .. } | Self::HeadersTooLarge { .. } => 413,
            Self::InvalidRequestLine
            | Self::InvalidHeader
            | Self::UnsupportedTransferEncoding
            | Self::InvalidContentLength
            | Self::TruncatedBody => 400,
        }
    }
}

impl AppState {
    fn next_counter(counter: &AtomicU64) -> u64 {
        counter.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn record_trace(&self, event: impl Into<String>, fields: Vec<(String, String)>) {
        let mut mapped_fields = BTreeMap::new();
        for (key, value) in fields {
            mapped_fields.insert(key, value);
        }

        let mut traces = self
            .trace_events
            .lock()
            .expect("trace events mutex poisoned");
        if traces.len() >= TRACE_EVENT_CAPACITY {
            traces.pop_front();
        }
        traces.push_back(TraceEvent {
            timestamp_epoch_ms: now_epoch_ms(),
            event: event.into(),
            fields: mapped_fields,
        });
    }

    fn trace_snapshot(&self) -> Vec<TraceEvent> {
        self.trace_events
            .lock()
            .expect("trace events mutex poisoned")
            .iter()
            .cloned()
            .collect()
    }

    fn increment_websocket_accepted(&self) -> u64 {
        Self::next_counter(&self.websocket_connections_accepted_total)
    }

    fn increment_websocket_closed(&self) -> u64 {
        Self::next_counter(&self.websocket_connections_closed_total)
    }

    fn increment_mutations_accepted(&self) -> u64 {
        Self::next_counter(&self.mutations_accepted_total)
    }

    fn increment_external_changes_applied(&self) -> u64 {
        Self::next_counter(&self.external_changes_applied_total)
    }

    fn increment_replication_apply_success(&self) -> u64 {
        Self::next_counter(&self.replication_apply_success_total)
    }

    fn increment_replication_apply_failure(&self) -> u64 {
        Self::next_counter(&self.replication_apply_failure_total)
    }

    fn record_status_request(&self, path: &str, status_code: u16) {
        let mut status_requests = self
            .status_requests
            .lock()
            .expect("status requests mutex poisoned");
        *status_requests
            .entry((path.to_string(), status_code))
            .or_insert(0) += 1;
    }

    fn metrics_snapshot(&self) -> MetricsSnapshot {
        let status_requests = self
            .status_requests
            .lock()
            .expect("status requests mutex poisoned")
            .iter()
            .map(|((path, status_code), count)| StatusRequestCount {
                path: path.clone(),
                status_code: *status_code,
                count: *count,
            })
            .collect();

        MetricsSnapshot {
            websocket_connections_accepted_total: self
                .websocket_connections_accepted_total
                .load(Ordering::SeqCst),
            websocket_connections_closed_total: self
                .websocket_connections_closed_total
                .load(Ordering::SeqCst),
            mutations_accepted_total: self.mutations_accepted_total.load(Ordering::SeqCst),
            external_changes_applied_total: self
                .external_changes_applied_total
                .load(Ordering::SeqCst),
            replication_apply_success_total: self
                .replication_apply_success_total
                .load(Ordering::SeqCst),
            replication_apply_failure_total: self
                .replication_apply_failure_total
                .load(Ordering::SeqCst),
            status_requests,
        }
    }

    fn record_replication_apply_success(&self, lsn: String, checkpoint: Option<Checkpoint>) {
        let success_total = self.increment_replication_apply_success();
        let mut fields = vec![
            ("lsn".to_string(), lsn),
            ("success_total".to_string(), success_total.to_string()),
        ];
        if let Some(checkpoint) = checkpoint {
            fields.push(("checkpoint".to_string(), checkpoint.0.to_string()));
        }
        self.record_trace("replication.apply.succeeded", fields);
    }

    fn record_replication_apply_failure(&self, lsn: Option<String>, error: impl ToString) {
        let failure_total = self.increment_replication_apply_failure();
        let mut fields = vec![
            ("error".to_string(), error.to_string()),
            ("failure_total".to_string(), failure_total.to_string()),
        ];
        if let Some(lsn) = lsn {
            fields.push(("lsn".to_string(), lsn));
        }
        self.record_trace("replication.apply.failed", fields);
    }
}

pub async fn spawn_server(config: SyncServerConfig) -> Result<RunningServer, SyncServerError> {
    let mut replication = config.replication.clone();
    if let Some(replication_config) = &mut replication
        && replication_config.progress_store_path.is_none()
    {
        replication_config.progress_store_path = Some(replication::default_progress_store_path(
            &config.event_log_path,
        ));
    }
    let mut event_log = DurableEventLog::open(&config.event_log_path)?;
    let existing_events = event_log.load_all()?;
    let mut engine = if existing_events.is_empty() {
        let mut engine = SyncEngine::new();
        if config.seed_demo_data {
            seed_demo_data(&mut engine);
            append_all_changes(&mut event_log, &engine)?;
        }
        engine
    } else {
        SyncEngine::from_changes(existing_events)?
    };

    if config.seed_demo_data && engine.checkpoint() == Checkpoint::ZERO {
        seed_demo_data(&mut engine);
        append_all_changes(&mut event_log, &engine)?;
    }

    let listener = TcpListener::bind(&config.listen_addr).await?;
    let local_addr = listener.local_addr()?;
    let access_control = if let Some(path) = &config.access_control_path {
        let access_config = auth::AccessControlConfig::load(path)?;
        let access_registry = access_config.clone().into_registry()?;
        AccessControlRuntime {
            path: Some(path.clone()),
            config: Some(access_config),
            registry: Some(access_registry),
        }
    } else {
        AccessControlRuntime::default()
    };
    let status_listener = if let Some(status_listen_addr) = &config.status_listen_addr {
        Some(TcpListener::bind(status_listen_addr).await?)
    } else {
        None
    };
    let status_addr = status_listener
        .as_ref()
        .map(|listener| listener.local_addr())
        .transpose()?;
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
    let (notifications, _) = broadcast::channel(256);
    let connection_tasks = std::sync::Arc::new(AsyncMutex::new(Vec::new()));
    let replication_status = replication
        .as_ref()
        .map(|_| replication::new_replication_status_handle());
    let state = std::sync::Arc::new(AppState {
        engine: RwLock::new(engine),
        event_log: AsyncMutex::new(event_log),
        checkpoints: SessionCheckpointStore::new(&config.checkpoint_store_path)?,
        notifications,
        replication_status: replication_status.clone(),
        access_control: RwLock::new(access_control),
        control_api_enabled: config.control_api_enabled,
        control_api_token: config.control_api_token.clone(),
        active_connections: AtomicUsize::new(0),
        websocket_connections_accepted_total: AtomicU64::new(0),
        websocket_connections_closed_total: AtomicU64::new(0),
        mutations_accepted_total: AtomicU64::new(0),
        external_changes_applied_total: AtomicU64::new(0),
        replication_apply_success_total: AtomicU64::new(0),
        replication_apply_failure_total: AtomicU64::new(0),
        status_requests: Mutex::new(BTreeMap::new()),
        trace_events: Mutex::new(VecDeque::new()),
    });
    let replication_task = if let Some(replication) = replication {
        Some(replication::spawn_replication_worker(state.clone(), replication).await?)
    } else {
        None
    };
    let status_task = if let Some(status_listener) = status_listener {
        let status_state = state.clone();
        Some(tokio::spawn(async move {
            loop {
                match status_listener.accept().await {
                    Ok((stream, _)) => {
                        if let Err(error) =
                            handle_status_connection(status_state.clone(), stream).await
                        {
                            tracing::debug!(%error, "status endpoint request ended with error");
                        }
                    }
                    Err(error) => {
                        tracing::debug!(%error, "status listener stopped after accept error");
                        break;
                    }
                }
            }
        }))
    } else {
        None
    };

    let task_state = state.clone();
    let task_handles = connection_tasks.clone();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                accept = listener.accept() => {
                    let (stream, _) = accept?;
                    let state = task_state.clone();
                    let handle = tokio::spawn(async move {
                        if let Err(error) = handle_connection(state, stream).await {
                            tracing::warn!(%error, "ShapeFlux server connection ended with error");
                        }
                    });
                    task_handles.lock().await.push(handle);
                }
                _ = &mut shutdown_rx => break,
            }
        }

        Ok(())
    });

    Ok(RunningServer {
        local_addr,
        status_addr,
        connection_tasks,
        replication_task,
        status_task,
        replication_status,
        shutdown_tx: Some(shutdown_tx),
        task,
    })
}

async fn handle_connection(
    state: std::sync::Arc<AppState>,
    stream: TcpStream,
) -> Result<(), SyncServerError> {
    let active_connections = state.active_connections.fetch_add(1, Ordering::SeqCst) + 1;
    let accepted_total = state.increment_websocket_accepted();
    state.record_trace(
        "connection.accepted",
        vec![
            (
                "active_connections".to_string(),
                active_connections.to_string(),
            ),
            ("accepted_total".to_string(), accepted_total.to_string()),
        ],
    );
    let _active_connection = ActiveConnectionGuard {
        state: state.clone(),
    };
    let websocket = tokio_tungstenite::accept_async(stream).await?;
    let (mut writer, mut reader) = websocket.split();
    let mut notifications = state.notifications.subscribe();
    let mut client_id: Option<String> = None;
    let mut subscription: Option<SubscriptionState> = None;

    loop {
        tokio::select! {
            inbound = reader.next() => {
                match inbound {
                    Some(Ok(message)) => {
                        match decode_client_message(message)? {
                            DecodedClientFrame::Message(ClientMessage::Hello { client_id: new_client_id }) => {
                                if let Err(error) = authorize_hello(&state, &new_client_id).await {
                                    state.record_trace(
                                        "auth.rejected",
                                        vec![
                                            ("stage".to_string(), "hello".to_string()),
                                            ("client_id".to_string(), new_client_id.clone()),
                                            ("reason".to_string(), error.to_string()),
                                        ],
                                    );
                                    send_server_message(&mut writer, &ServerMessage::Rejected { reason: error.to_string() }).await?;
                                    continue;
                                }

                                client_id = Some(new_client_id);
                                send_server_message(&mut writer, &ServerMessage::HelloAck { protocol_version: 1 }).await?;
                            }
                            DecodedClientFrame::Message(ClientMessage::Subscribe { shape, resume_from }) => {
                                let Some(active_client_id) = client_id.clone() else {
                                    send_server_message(&mut writer, &ServerMessage::Rejected { reason: "hello required before subscribe".to_string() }).await?;
                                    continue;
                                };

                                let shape = match authorize_shape_subscription(&state, &active_client_id, &shape).await {
                                    Ok(shape) => shape,
                                    Err(error) => {
                                        state.record_trace(
                                            "auth.rejected",
                                            vec![
                                                ("stage".to_string(), "subscribe".to_string()),
                                                ("client_id".to_string(), active_client_id.clone()),
                                                ("shape_id".to_string(), shape.id.clone()),
                                                ("reason".to_string(), error.to_string()),
                                            ],
                                        );
                                        send_server_message(&mut writer, &ServerMessage::Rejected { reason: error.to_string() }).await?;
                                        continue;
                                    }
                                };

                                let stored_checkpoint = state.checkpoints.last_acked(&active_client_id, &shape.id);
                                let resume_checkpoint = resume_from.or(stored_checkpoint);
                                let engine = state.engine.read().await;

                                if let Some(resume_checkpoint) = resume_checkpoint {
                                    if resume_checkpoint > engine.checkpoint() {
                                        send_server_message(&mut writer, &ServerMessage::ResyncRequired { reason: "resume checkpoint is ahead of server head".to_string() }).await?;
                                        subscription = Some(SubscriptionState {
                                            shape,
                                            sent_checkpoint: engine.checkpoint(),
                                        });
                                        continue;
                                    }

                                    let delta = engine.delta_since(&shape, resume_checkpoint)?;
                                    send_server_message(&mut writer, &ServerMessage::Delta(delta.clone())).await?;
                                    subscription = Some(SubscriptionState {
                                        shape,
                                        sent_checkpoint: delta.to,
                                    });
                                } else {
                                    let snapshot = engine.subscribe(shape.clone())?;
                                    send_server_message(&mut writer, &ServerMessage::Snapshot(snapshot.clone())).await?;
                                    subscription = Some(SubscriptionState {
                                        shape,
                                        sent_checkpoint: snapshot.checkpoint,
                                    });
                                }
                            }
                            DecodedClientFrame::Message(ClientMessage::Ack { checkpoint }) => {
                                if let (Some(active_client_id), Some(subscription)) = (&client_id, &subscription) {
                                    if checkpoint > subscription.sent_checkpoint {
                                        send_server_message(&mut writer, &ServerMessage::Rejected { reason: "ack checkpoint is ahead of the last delivered checkpoint".to_string() }).await?;
                                        continue;
                                    }

                                    state.checkpoints.ack(active_client_id, &subscription.shape.id, checkpoint)?;
                                }
                            }
                            DecodedClientFrame::Message(ClientMessage::Mutate(mutation)) => {
                                let Some(active_client_id) = client_id.clone() else {
                                    send_server_message(&mut writer, &ServerMessage::Rejected { reason: "hello required before mutate".to_string() }).await?;
                                    continue;
                                };

                                if let Err(error) = authorize_mutation_request(&state, &active_client_id, &mutation).await {
                                    state.record_trace(
                                        "auth.rejected",
                                        vec![
                                            ("stage".to_string(), "mutate".to_string()),
                                            ("client_id".to_string(), active_client_id),
                                            ("table".to_string(), mutation.table().to_string()),
                                            ("record_id".to_string(), mutation.record_id().to_string()),
                                            ("reason".to_string(), error.to_string()),
                                        ],
                                    );
                                    send_server_message(&mut writer, &ServerMessage::Rejected { reason: error.to_string() }).await?;
                                    continue;
                                }

                                let checkpoint = apply_mutation_and_persist(&state, mutation).await?;
                                send_server_message(&mut writer, &ServerMessage::MutationAccepted { checkpoint }).await?;
                                maybe_send_subscription_delta(
                                    &state,
                                    client_id.as_deref(),
                                    &mut writer,
                                    &mut subscription,
                                )
                                .await?;
                            }
                            DecodedClientFrame::Ignore => {}
                            DecodedClientFrame::Close => break,
                        }
                    }
                    Some(Err(error)) => return Err(error.into()),
                    None => break,
                }
            }
            notification = notifications.recv(), if subscription.is_some() => {
                match notification {
                    Ok(ServerNotification::Checkpoint)
                    | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        maybe_send_subscription_delta(
                            &state,
                            client_id.as_deref(),
                            &mut writer,
                            &mut subscription,
                        )
                        .await?;
                    }
                    Ok(ServerNotification::AccessControlUpdated) => {
                        if let (Some(active_client_id), Some(subscription_state)) =
                            (client_id.as_deref(), subscription.as_mut())
                            && let Err(error) = revalidate_subscription_after_access_control_update(
                                &state,
                                active_client_id,
                                subscription_state,
                            )
                            .await
                        {
                            state.record_trace(
                                "subscription.revoked",
                                vec![
                                    ("client_id".to_string(), active_client_id.to_string()),
                                    ("shape_id".to_string(), subscription_state.shape.id.clone()),
                                    ("reason".to_string(), error.to_string()),
                                ],
                            );
                            send_server_message(
                                &mut writer,
                                &ServerMessage::Rejected {
                                    reason: format!(
                                        "subscription revoked after access-control update: {error}"
                                    ),
                                },
                            )
                            .await?;
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    Ok(())
}

async fn authorize_hello(
    state: &std::sync::Arc<AppState>,
    client_id: &str,
) -> Result<(), auth::AuthorizationError> {
    let access_registry = {
        let access_control = state.access_control.read().await;
        access_control.registry.clone()
    };
    let Some(access_registry) = access_registry else {
        return Ok(());
    };

    access_registry.validate_hello(client_id)
}

async fn revalidate_subscription_after_access_control_update(
    state: &std::sync::Arc<AppState>,
    client_id: &str,
    subscription: &mut SubscriptionState,
) -> Result<(), auth::AuthorizationError> {
    let shape = authorize_shape_subscription(state, client_id, &subscription.shape).await?;
    subscription.shape = shape;
    Ok(())
}

async fn authorize_shape_subscription(
    state: &std::sync::Arc<AppState>,
    client_id: &str,
    shape: &ShapeSpec,
) -> Result<ShapeSpec, auth::AuthorizationError> {
    let access_registry = {
        let access_control = state.access_control.read().await;
        access_control.registry.clone()
    };
    let Some(access_registry) = access_registry else {
        return Ok(shape.clone());
    };

    access_registry.resolve_shape(client_id, shape)
}

async fn authorize_mutation_request(
    state: &std::sync::Arc<AppState>,
    client_id: &str,
    mutation: &Mutation,
) -> Result<(), auth::AuthorizationError> {
    let access_registry = {
        let access_control = state.access_control.read().await;
        access_control.registry.clone()
    };
    let Some(access_registry) = access_registry else {
        return Ok(());
    };

    let engine = state.engine.read().await;
    access_registry.authorize_mutation(client_id, mutation, &engine)
}

struct ActiveConnectionGuard {
    state: std::sync::Arc<AppState>,
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        let remaining = self
            .state
            .active_connections
            .fetch_sub(1, Ordering::SeqCst)
            .saturating_sub(1);
        let closed_total = self.state.increment_websocket_closed();
        self.state.record_trace(
            "connection.closed",
            vec![
                ("active_connections".to_string(), remaining.to_string()),
                ("closed_total".to_string(), closed_total.to_string()),
            ],
        );
    }
}

fn parse_request_target(target: &str) -> ParsedRequestTarget {
    let (path, query) = target
        .split_once('?')
        .map_or((target, ""), |(path, query)| (path, query));
    let mut parsed_query = BTreeMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair
            .split_once('=')
            .map_or((pair, ""), |(key, value)| (key, value));
        parsed_query.insert(key.to_string(), value.to_string());
    }

    ParsedRequestTarget {
        path: path.to_string(),
        query: parsed_query,
    }
}

fn parse_control_events_from(query: &BTreeMap<String, String>) -> Result<Checkpoint, String> {
    query.get("from").map_or(Ok(Checkpoint::ZERO), |value| {
        value
            .parse::<u64>()
            .map(Checkpoint)
            .map_err(|_| "query parameter `from` must be an unsigned integer".to_string())
    })
}

fn parse_control_events_limit(query: &BTreeMap<String, String>) -> Result<usize, String> {
    let limit = query
        .get("limit")
        .map_or(Ok(DEFAULT_CONTROL_EVENTS_LIMIT), |value| {
            value
                .parse::<usize>()
                .map_err(|_| "query parameter `limit` must be a positive integer".to_string())
        })?;

    if !(1..=MAX_CONTROL_EVENTS_LIMIT).contains(&limit) {
        return Err(format!(
            "query parameter `limit` must be between 1 and {MAX_CONTROL_EVENTS_LIMIT}"
        ));
    }

    Ok(limit)
}

fn find_http_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn read_http_request(stream: &mut TcpStream) -> Result<HttpRequest, SyncServerError> {
    let mut buffer = Vec::new();
    let header_end = loop {
        if buffer.len() > MAX_CONTROL_BODY_BYTES {
            return Err(HttpRequestParseError::HeadersTooLarge {
                limit: MAX_CONTROL_BODY_BYTES,
            }
            .into());
        }

        let mut chunk = [0u8; 1024];
        let read_len =
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut chunk))
                .await
                .map_err(|_| SyncServerError::StatusTimeout)??;
        if read_len == 0 {
            return Err(HttpRequestParseError::InvalidRequestLine.into());
        }

        buffer.extend_from_slice(&chunk[..read_len]);
        if let Some(header_end) = find_http_header_end(&buffer) {
            break header_end;
        }
    };

    let header_bytes = &buffer[..header_end];
    let header_text =
        std::str::from_utf8(header_bytes).map_err(|_| HttpRequestParseError::InvalidHeader)?;
    let mut lines = header_text.split("\r\n");
    let request_line = lines
        .next()
        .ok_or(HttpRequestParseError::InvalidRequestLine)?;
    let mut request_line_parts = request_line.split_whitespace();
    let method = request_line_parts
        .next()
        .ok_or(HttpRequestParseError::InvalidRequestLine)?;
    let target = request_line_parts
        .next()
        .ok_or(HttpRequestParseError::InvalidRequestLine)?;
    let _version = request_line_parts
        .next()
        .ok_or(HttpRequestParseError::InvalidRequestLine)?;
    if request_line_parts.next().is_some() {
        return Err(HttpRequestParseError::InvalidRequestLine.into());
    }

    let mut content_length = 0usize;
    let mut headers = BTreeMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (key, value) = line
            .split_once(':')
            .ok_or(HttpRequestParseError::InvalidHeader)?;
        let key = key.trim().to_ascii_lowercase();
        let value = value.trim().to_string();
        if key == "transfer-encoding" {
            return Err(HttpRequestParseError::UnsupportedTransferEncoding.into());
        }
        if key == "content-length" {
            content_length = value
                .parse::<usize>()
                .map_err(|_| HttpRequestParseError::InvalidContentLength)?;
        }
        headers.insert(key, value);
    }

    if content_length > MAX_CONTROL_BODY_BYTES {
        return Err(HttpRequestParseError::BodyTooLarge {
            limit: MAX_CONTROL_BODY_BYTES,
        }
        .into());
    }

    let mut body = buffer[(header_end + 4)..].to_vec();
    while body.len() < content_length {
        let mut chunk = vec![0u8; (content_length - body.len()).min(1024)];
        let read_len =
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut chunk))
                .await
                .map_err(|_| SyncServerError::StatusTimeout)??;
        if read_len == 0 {
            return Err(HttpRequestParseError::TruncatedBody.into());
        }
        body.extend_from_slice(&chunk[..read_len]);
    }
    body.truncate(content_length);

    Ok(HttpRequest {
        method: method.to_string(),
        target: parse_request_target(target),
        headers,
        body,
    })
}

fn extract_control_api_token(request: &HttpRequest) -> Option<&str> {
    if let Some(value) = request.headers.get("authorization")
        && value.len() >= 7
        && value[..7].eq_ignore_ascii_case("bearer ")
    {
        let token = value[7..].trim();
        if !token.is_empty() {
            return Some(token);
        }
    }
    request
        .headers
        .get("x-shapeflux-control-token")
        .map(String::as_str)
}

fn require_control_api_authorization(
    state: &std::sync::Arc<AppState>,
    request: &HttpRequest,
) -> Result<(), ControlApiAuthError> {
    let Some(expected_token) = state.control_api_token.as_deref() else {
        return Ok(());
    };

    let Some(provided_token) = extract_control_api_token(request) else {
        return Err(ControlApiAuthError::MissingControlApiToken);
    };

    if provided_token == expected_token {
        Ok(())
    } else {
        Err(ControlApiAuthError::InvalidControlApiToken)
    }
}

fn serialize_control_api_auth_error(
    error: ControlApiAuthError,
) -> Result<(u16, &'static str, Vec<u8>), SyncServerError> {
    Ok((
        error.status_code(),
        "application/json",
        serde_json::to_vec(&error.into_response())?,
    ))
}
fn serialize_control_api_error(
    error: ControlApiError,
) -> Result<(u16, &'static str, Vec<u8>), SyncServerError> {
    Ok((
        error.status_code(),
        "application/json",
        serde_json::to_vec(&error.into_response())?,
    ))
}

fn parse_access_control_payload(body: &[u8]) -> Result<AccessControlConfig, ControlApiError> {
    if body.is_empty() {
        return Err(ControlApiError::MissingAccessControlBody);
    }

    serde_json::from_slice(body)
        .map_err(|error| ControlApiError::InvalidAccessControlPayload(error.to_string()))
}

async fn apply_access_control_config(
    state: &std::sync::Arc<AppState>,
    config: AccessControlConfig,
) -> Result<ControlAccessControlResponse, ControlApiError> {
    let registry = config
        .clone()
        .into_registry()
        .map_err(|error| ControlApiError::InvalidAccessControlPayload(error.to_string()))?;
    let path = {
        let access_control = state.access_control.read().await;
        access_control
            .path
            .clone()
            .ok_or(ControlApiError::AccessControlPathNotConfigured)?
    };

    persist_json_file(&path, &config)
        .map_err(|error| ControlApiError::AccessControlPersistFailed(error.to_string()))?;

    {
        let mut access_control = state.access_control.write().await;
        access_control.config = Some(config);
        access_control.registry = Some(registry);
    }

    let _ = state
        .notifications
        .send(ServerNotification::AccessControlUpdated);

    state.record_trace(
        "control.access_control.updated",
        vec![("path".to_string(), path.to_string_lossy().into_owned())],
    );

    Ok(build_control_access_control_response(state).await)
}

async fn handle_status_connection(
    state: std::sync::Arc<AppState>,
    mut stream: TcpStream,
) -> Result<(), SyncServerError> {
    let request = match read_http_request(&mut stream).await {
        Ok(request) => request,
        Err(SyncServerError::HttpRequest(error)) => {
            let payload = serde_json::to_vec(&ControlApiErrorResponse {
                code: "invalid_http_request".to_string(),
                error: error.to_string(),
            })?;
            send_http_response(
                &mut stream,
                error.status_code(),
                "application/json",
                &payload,
            )
            .await?;
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let method = request.method.as_str();
    let path = request.target.path.as_str();

    if path.starts_with("/control/")
        && state.control_api_enabled
        && let Err(error) = require_control_api_authorization(&state, &request)
    {
        let (status_code, content_type, payload) = serialize_control_api_auth_error(error)?;
        state.record_status_request(path, status_code);
        state.record_trace(
            "control.auth.rejected",
            vec![
                ("path".to_string(), path.to_string()),
                ("method".to_string(), method.to_string()),
                ("status_code".to_string(), status_code.to_string()),
            ],
        );
        send_http_response(&mut stream, status_code, content_type, &payload).await?;
        return Ok(());
    }
    let (status_code, content_type, payload) = match (method, path) {
        ("GET", "/healthz") => {
            let payload = serde_json::to_vec(&build_health_response(&state).await)?;
            (200, "application/json", payload)
        }
        ("GET", "/readyz") => {
            let response = build_health_response(&state).await;
            let status_code = if response.ready { 200 } else { 503 };
            (
                status_code,
                "application/json",
                serde_json::to_vec(&response)?,
            )
        }
        ("GET", "/replication/status") => {
            let response = build_replication_status_response(&state);
            let status_code = if response.enabled { 200 } else { 404 };
            (
                status_code,
                "application/json",
                serde_json::to_vec(&response)?,
            )
        }
        ("GET", "/metrics") => {
            let payload = build_metrics_payload(&state).await.into_bytes();
            (200, "text/plain; version=0.0.4; charset=utf-8", payload)
        }
        ("GET", "/control/summary" | "/control/summary/") if state.control_api_enabled => {
            let payload = serde_json::to_vec(&build_control_summary_response(&state).await)?;
            (200, "application/json", payload)
        }
        ("GET", "/control/access-control" | "/control/access-control/")
            if state.control_api_enabled =>
        {
            let payload = serde_json::to_vec(&build_control_access_control_response(&state).await)?;
            (200, "application/json", payload)
        }
        ("GET", "/control/principals" | "/control/principals/") if state.control_api_enabled => {
            let payload = serde_json::to_vec(&build_control_principals_response(&state).await)?;
            (200, "application/json", payload)
        }
        ("GET", "/control/shapes" | "/control/shapes/") if state.control_api_enabled => {
            let payload = serde_json::to_vec(&build_control_shapes_response(&state).await)?;
            (200, "application/json", payload)
        }
        ("GET", "/control/checkpoints" | "/control/checkpoints/") if state.control_api_enabled => {
            let payload = serde_json::to_vec(&build_control_checkpoints_response(&state))?;
            (200, "application/json", payload)
        }
        ("GET", "/control/events" | "/control/events/") if state.control_api_enabled => {
            match build_control_events_response(&state, &request.target.query).await {
                Ok(response) => (200, "application/json", serde_json::to_vec(&response)?),
                Err(error) => (
                    400,
                    "application/json",
                    serde_json::to_vec(&serde_json::json!({ "error": error }))?,
                ),
            }
        }
        ("PUT", "/control/access-control" | "/control/access-control/")
            if state.control_api_enabled =>
        {
            match parse_access_control_payload(&request.body) {
                Ok(config) => match apply_access_control_config(&state, config).await {
                    Ok(response) => (200, "application/json", serde_json::to_vec(&response)?),
                    Err(error) => serialize_control_api_error(error)?,
                },
                Err(error) => serialize_control_api_error(error)?,
            }
        }
        ("GET", "/traces") => (
            200,
            "application/json",
            serde_json::to_vec(&state.trace_snapshot())?,
        ),
        ("GET", "/traces/") => (
            200,
            "application/json",
            serde_json::to_vec(&state.trace_snapshot())?,
        ),
        ("GET", "/metrics/") => {
            let payload = build_metrics_payload(&state).await.into_bytes();
            (200, "text/plain; version=0.0.4; charset=utf-8", payload)
        }
        ("GET", control_path) if control_path.starts_with("/control/") => (
            404,
            "application/json",
            serde_json::to_vec(&serde_json::json!({
                "error": "not found",
                "path": control_path,
            }))?,
        ),
        _ if method != "GET" => (
            405,
            "application/json",
            serde_json::to_vec(&serde_json::json!({
                "error": "method not allowed",
                "method": method,
            }))?,
        ),
        _ => (
            404,
            "application/json",
            serde_json::to_vec(&serde_json::json!({
                "error": "not found",
                "path": path,
            }))?,
        ),
    };

    state.record_status_request(path, status_code);
    state.record_trace(
        "status.request",
        vec![
            ("path".to_string(), path.to_string()),
            ("method".to_string(), method.to_string()),
            ("status_code".to_string(), status_code.to_string()),
        ],
    );

    send_http_response(&mut stream, status_code, content_type, &payload).await
}

async fn build_health_response(state: &std::sync::Arc<AppState>) -> HealthResponse {
    let server_checkpoint = state.engine.read().await.checkpoint();
    let replication = current_replication_status(state);
    let ready = replication_ready(replication.as_ref());

    HealthResponse {
        status: if ready {
            "ok".to_string()
        } else {
            "degraded".to_string()
        },
        ready,
        active_connections: state.active_connections.load(Ordering::SeqCst),
        server_checkpoint,
        replication,
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

async fn build_control_summary_response(
    state: &std::sync::Arc<AppState>,
) -> ControlSummaryResponse {
    let server_checkpoint = state.engine.read().await.checkpoint();
    let (event_log_path, event_log_backend) = {
        let log = state.event_log.lock().await;
        (
            log.path().to_string_lossy().into_owned(),
            log.backend_name().to_string(),
        )
    };
    let access_control = state.access_control.read().await;
    let (registered_principal_count, registered_shape_count) =
        access_control.registry.as_ref().map_or((0, 0), |registry| {
            (registry.principal_count(), registry.shape_count())
        });
    let replication = current_replication_status(state);

    ControlSummaryResponse {
        enabled: state.control_api_enabled,
        control_api_auth_enabled: state.control_api_token.is_some(),
        server_checkpoint,
        active_connections: state.active_connections.load(Ordering::SeqCst),
        event_log_path,
        event_log_backend,
        checkpoint_store_path: state.checkpoints.path().to_string_lossy().into_owned(),
        access_control_enabled: access_control.registry.is_some(),
        registered_principal_count,
        registered_shape_count,
        stored_checkpoint_count: state.checkpoints.len(),
        replication_enabled: state.replication_status.is_some(),
        replication_ready: replication_ready(replication.as_ref()),
        replication,
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

async fn build_control_principals_response(
    state: &std::sync::Arc<AppState>,
) -> ControlPrincipalsResponse {
    let access_control = state.access_control.read().await;
    let principals = access_control
        .registry
        .as_ref()
        .map_or_else(Vec::new, auth::AccessRegistry::principals);

    ControlPrincipalsResponse {
        enabled: state.control_api_enabled,
        access_control_enabled: access_control.registry.is_some(),
        principals,
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

async fn build_control_shapes_response(state: &std::sync::Arc<AppState>) -> ControlShapesResponse {
    let access_control = state.access_control.read().await;
    let shapes = access_control
        .registry
        .as_ref()
        .map_or_else(Vec::new, auth::AccessRegistry::registered_shapes);

    ControlShapesResponse {
        enabled: state.control_api_enabled,
        access_control_enabled: access_control.registry.is_some(),
        shapes,
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

async fn build_control_access_control_response(
    state: &std::sync::Arc<AppState>,
) -> ControlAccessControlResponse {
    let access_control = state.access_control.read().await;
    let config = access_control.config.clone();
    let (principal_count, shape_count) =
        access_control.registry.as_ref().map_or((0, 0), |registry| {
            (registry.principal_count(), registry.shape_count())
        });

    ControlAccessControlResponse {
        enabled: state.control_api_enabled,
        configured: config.is_some(),
        path: access_control
            .path
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned()),
        principal_count,
        shape_count,
        config,
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

fn build_control_checkpoints_response(
    state: &std::sync::Arc<AppState>,
) -> ControlCheckpointsResponse {
    ControlCheckpointsResponse {
        enabled: state.control_api_enabled,
        checkpoints: state.checkpoints.list(),
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

async fn build_control_events_response(
    state: &std::sync::Arc<AppState>,
    query: &BTreeMap<String, String>,
) -> Result<ControlEventsResponse, String> {
    let from_exclusive = parse_control_events_from(query)?;
    let limit = parse_control_events_limit(query)?;
    let engine = state.engine.read().await;
    let head_checkpoint = engine.checkpoint();
    let mut events = engine.changes_since(from_exclusive);
    let has_more = events.len() > limit;
    if has_more {
        events.truncate(limit);
    }

    Ok(ControlEventsResponse {
        enabled: state.control_api_enabled,
        from_exclusive,
        head_checkpoint,
        limit,
        returned: events.len(),
        has_more,
        events,
        updated_at_epoch_ms: now_epoch_ms(),
    })
}

fn build_replication_status_response(
    state: &std::sync::Arc<AppState>,
) -> ReplicationStatusResponse {
    let status = current_replication_status(state);
    ReplicationStatusResponse {
        enabled: state.replication_status.is_some(),
        ready: replication_ready(status.as_ref()),
        status,
        updated_at_epoch_ms: now_epoch_ms(),
    }
}

fn current_replication_status(state: &std::sync::Arc<AppState>) -> Option<ReplicationStatus> {
    state.replication_status.as_ref().map(|status| {
        status
            .lock()
            .expect("replication status mutex poisoned")
            .clone()
    })
}

fn replication_ready(status: Option<&ReplicationStatus>) -> bool {
    match status.map(|status| &status.phase) {
        None => true,
        Some(ReplicationPhase::Streaming) | Some(ReplicationPhase::Stopped) => true,
        Some(
            ReplicationPhase::Starting
            | ReplicationPhase::EnsuringControlPlane
            | ReplicationPhase::Connecting
            | ReplicationPhase::Retrying
            | ReplicationPhase::Failed,
        ) => false,
    }
}

fn replication_phase_label(phase: &ReplicationPhase) -> &'static str {
    match phase {
        ReplicationPhase::Starting => "starting",
        ReplicationPhase::EnsuringControlPlane => "ensuring_control_plane",
        ReplicationPhase::Connecting => "connecting",
        ReplicationPhase::Streaming => "streaming",
        ReplicationPhase::Retrying => "retrying",
        ReplicationPhase::Stopped => "stopped",
        ReplicationPhase::Failed => "failed",
    }
}

fn escape_prometheus_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

async fn build_metrics_payload(state: &std::sync::Arc<AppState>) -> String {
    let checkpoint = state.engine.read().await.checkpoint().0;
    let active_connections = state.active_connections.load(Ordering::SeqCst);
    let replication = current_replication_status(state);
    let replication_phase = replication
        .as_ref()
        .map(|status| replication_phase_label(&status.phase))
        .unwrap_or("disabled");
    let replication_ready_gauge = if replication_ready(replication.as_ref()) {
        1
    } else {
        0
    };
    let metrics = state.metrics_snapshot();

    let mut output = String::new();
    output
        .push_str("# HELP sync_server_active_connections Current active websocket connections.\n");
    output.push_str("# TYPE sync_server_active_connections gauge\n");
    output.push_str(&format!(
        "sync_server_active_connections {active_connections}\n"
    ));
    output.push_str("# HELP sync_server_checkpoint Current server checkpoint.\n");
    output.push_str("# TYPE sync_server_checkpoint gauge\n");
    output.push_str(&format!("sync_server_checkpoint {checkpoint}\n"));
    output.push_str(
        "# HELP sync_server_websocket_connections_accepted_total Total websocket connections accepted.\n",
    );
    output.push_str("# TYPE sync_server_websocket_connections_accepted_total counter\n");
    output.push_str(&format!(
        "sync_server_websocket_connections_accepted_total {}\n",
        metrics.websocket_connections_accepted_total
    ));
    output.push_str(
        "# HELP sync_server_websocket_connections_closed_total Total websocket connections closed.\n",
    );
    output.push_str("# TYPE sync_server_websocket_connections_closed_total counter\n");
    output.push_str(&format!(
        "sync_server_websocket_connections_closed_total {}\n",
        metrics.websocket_connections_closed_total
    ));
    output.push_str(
        "# HELP sync_server_mutations_accepted_total Total mutations accepted by server.\n",
    );
    output.push_str("# TYPE sync_server_mutations_accepted_total counter\n");
    output.push_str(&format!(
        "sync_server_mutations_accepted_total {}\n",
        metrics.mutations_accepted_total
    ));
    output.push_str(
        "# HELP sync_server_external_changes_applied_total Total external CDC/replication changes applied.\n",
    );
    output.push_str("# TYPE sync_server_external_changes_applied_total counter\n");
    output.push_str(&format!(
        "sync_server_external_changes_applied_total {}\n",
        metrics.external_changes_applied_total
    ));
    output.push_str(
        "# HELP sync_server_replication_apply_success_total Total successful replication apply operations.\n",
    );
    output.push_str("# TYPE sync_server_replication_apply_success_total counter\n");
    output.push_str(&format!(
        "sync_server_replication_apply_success_total {}\n",
        metrics.replication_apply_success_total
    ));
    output.push_str(
        "# HELP sync_server_replication_apply_failure_total Total failed replication apply operations.\n",
    );
    output.push_str("# TYPE sync_server_replication_apply_failure_total counter\n");
    output.push_str(&format!(
        "sync_server_replication_apply_failure_total {}\n",
        metrics.replication_apply_failure_total
    ));
    output.push_str(
        "# HELP sync_server_status_requests_total Total status endpoint requests by path and status.\n",
    );
    output.push_str("# TYPE sync_server_status_requests_total counter\n");
    for request in metrics.status_requests {
        output.push_str(&format!(
            "sync_server_status_requests_total{{path=\"{}\",status_code=\"{}\"}} {}\n",
            escape_prometheus_label_value(&request.path),
            request.status_code,
            request.count
        ));
    }
    output.push_str(
        "# HELP sync_server_replication_enabled Whether replication worker is enabled.\n",
    );
    output.push_str("# TYPE sync_server_replication_enabled gauge\n");
    output.push_str(&format!(
        "sync_server_replication_enabled {}\n",
        if state.replication_status.is_some() {
            1
        } else {
            0
        }
    ));
    output.push_str("# HELP sync_server_replication_ready Replication readiness indicator.\n");
    output.push_str("# TYPE sync_server_replication_ready gauge\n");
    output.push_str(&format!(
        "sync_server_replication_ready {replication_ready_gauge}\n"
    ));
    output.push_str("# HELP sync_server_replication_phase Current replication phase.\n");
    output.push_str("# TYPE sync_server_replication_phase gauge\n");
    for phase in [
        "starting",
        "ensuring_control_plane",
        "connecting",
        "streaming",
        "retrying",
        "stopped",
        "failed",
        "disabled",
    ] {
        output.push_str(&format!(
            "sync_server_replication_phase{{phase=\"{phase}\"}} {}\n",
            if phase == replication_phase { 1 } else { 0 }
        ));
    }

    output
}

async fn send_http_response(
    stream: &mut TcpStream,
    status_code: u16,
    content_type: &str,
    body: &[u8],
) -> Result<(), SyncServerError> {
    let reason = match status_code {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    };
    let headers = format!(
        "HTTP/1.1 {status_code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn apply_mutation_and_persist(
    state: &std::sync::Arc<AppState>,
    mutation: Mutation,
) -> Result<Checkpoint, SyncServerError> {
    let (checkpoint, already_applied) = {
        let mut engine = state.engine.write().await;
        let prepared = engine.prepare_mutation(mutation)?;
        if prepared.outcome.already_applied {
            (prepared.outcome.checkpoint, true)
        } else {
            let envelope = ChangeEnvelope {
                checkpoint: prepared.outcome.checkpoint,
                change: prepared.outcome.change.clone(),
            };
            persist_envelope(state, &envelope).await?;
            let outcome = engine.commit_prepared_mutation(prepared)?;
            (outcome.checkpoint, false)
        }
    };

    if !already_applied {
        let _ = state.notifications.send(ServerNotification::Checkpoint);
    }

    let mutations_total = state.increment_mutations_accepted();
    state.record_trace(
        "mutation.accepted",
        vec![
            ("checkpoint".to_string(), checkpoint.0.to_string()),
            ("mutations_total".to_string(), mutations_total.to_string()),
            ("already_applied".to_string(), already_applied.to_string()),
        ],
    );
    Ok(checkpoint)
}

async fn apply_record_change_and_persist(
    state: &std::sync::Arc<AppState>,
    change: RecordChange,
) -> Result<Checkpoint, SyncServerError> {
    let checkpoint = {
        let mut engine = state.engine.write().await;
        let envelope = engine.prepare_change(change);
        persist_envelope(state, &envelope).await?;
        let checkpoint = envelope.checkpoint;
        engine.replay_change(envelope)?;
        checkpoint
    };

    let _ = state.notifications.send(ServerNotification::Checkpoint);
    let applied_total = state.increment_external_changes_applied();
    state.record_trace(
        "external.change.applied",
        vec![
            ("checkpoint".to_string(), checkpoint.0.to_string()),
            (
                "external_changes_total".to_string(),
                applied_total.to_string(),
            ),
        ],
    );
    Ok(checkpoint)
}

async fn persist_envelope(
    state: &std::sync::Arc<AppState>,
    envelope: &ChangeEnvelope,
) -> Result<(), SyncServerError> {
    let mut log = state.event_log.lock().await;
    log.append(envelope)?;
    Ok(())
}

async fn maybe_send_subscription_delta(
    state: &std::sync::Arc<AppState>,
    _client_id: Option<&str>,
    writer: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<TcpStream>,
        Message,
    >,
    subscription: &mut Option<SubscriptionState>,
) -> Result<(), SyncServerError> {
    let Some(subscription) = subscription.as_mut() else {
        return Ok(());
    };

    let engine = state.engine.read().await;
    let delta = engine.delta_since(&subscription.shape, subscription.sent_checkpoint)?;
    if delta.to == subscription.sent_checkpoint {
        return Ok(());
    }

    subscription.sent_checkpoint = delta.to;
    if delta.operations.is_empty() {
        return Ok(());
    }

    let _ = _client_id;
    let operation_count = delta.operations.len();
    let delta_checkpoint = delta.to;
    send_server_message(writer, &ServerMessage::Delta(delta)).await?;
    state.record_trace(
        "subscription.delta.sent",
        vec![
            ("checkpoint".to_string(), delta_checkpoint.0.to_string()),
            ("operations".to_string(), operation_count.to_string()),
        ],
    );
    Ok(())
}

async fn send_server_message(
    writer: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<TcpStream>,
        Message,
    >,
    message: &ServerMessage,
) -> Result<(), SyncServerError> {
    let payload = serde_json::to_string(message)?;
    writer.send(Message::Text(payload.into())).await?;
    Ok(())
}

enum DecodedClientFrame {
    Message(ClientMessage),
    Ignore,
    Close,
}

fn decode_client_message(message: Message) -> Result<DecodedClientFrame, SyncServerError> {
    match message {
        Message::Text(text) => Ok(DecodedClientFrame::Message(serde_json::from_str(&text)?)),
        Message::Binary(bytes) => Ok(DecodedClientFrame::Message(serde_json::from_slice(&bytes)?)),
        Message::Close(_) => Ok(DecodedClientFrame::Close),
        Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => Ok(DecodedClientFrame::Ignore),
    }
}

fn append_all_changes(
    log: &mut DurableEventLog,
    engine: &SyncEngine,
) -> Result<(), SyncServerError> {
    for envelope in engine.changes_since(Checkpoint::ZERO) {
        log.append(&envelope)?;
    }
    Ok(())
}

fn seed_demo_data(engine: &mut SyncEngine) {
    engine.seed_record(
        "issues",
        Record::new(
            "issue-1",
            "tenant-a",
            1,
            serde_json::json!({"title": "First", "status": "open", "priority": "high"}),
        ),
    );
    engine.seed_record(
        "issues",
        Record::new(
            "issue-2",
            "tenant-a",
            1,
            serde_json::json!({"title": "Second", "status": "closed", "priority": "low"}),
        ),
    );
}

fn session_key(client_id: &str, shape_id: &str) -> String {
    format!("{client_id}::{shape_id}")
}

fn persist_checkpoint_map(
    path: &Path,
    records: &BTreeMap<String, StoredCheckpoint>,
) -> Result<(), SyncServerError> {
    persist_json_file(path, records)
}

fn persist_json_file<T: Serialize>(path: &Path, value: &T) -> Result<(), SyncServerError> {
    let temp_path = path.with_extension("json.tmp");
    std::fs::write(&temp_path, serde_json::to_vec_pretty(value)?)?;
    if path.exists() {
        std::fs::remove_file(path)?;
    }
    std::fs::rename(temp_path, path)?;
    Ok(())
}

fn now_epoch_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time should be after unix epoch")
        .as_millis()
}

#[derive(Debug, Error)]
pub enum SyncServerError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    HttpRequest(#[from] HttpRequestParseError),
    #[error(transparent)]
    Sync(#[from] SyncError),
    #[error(transparent)]
    EventLog(#[from] EventLogError),
    #[error(transparent)]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("status endpoint request timed out")]
    StatusTimeout,
    #[error(transparent)]
    AccessControl(#[from] auth::AccessControlError),
    #[error(transparent)]
    Replication(#[from] pg_replication::PgReplicationError),
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::OnceLock;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    use super::*;

    fn unique_path(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("sync-server-{name}-{nonce}"))
    }

    fn write_access_control_file() -> PathBuf {
        let path = unique_path("access-control.json");
        let config = auth::AccessControlConfig {
            principals: vec![auth::PrincipalPolicy {
                client_id: "client-a".to_string(),
                tenant_id: Some("tenant-a".to_string()),
                allow_all_registered_shapes: false,
                allowed_shapes: vec!["tenant-a-open-issues".to_string()],
                allowed_mutation_tables: vec!["issues".to_string()],
            }],
            shapes: vec![auth::RegisteredShape {
                shape: ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("open")),
                allowed_client_ids: vec![],
            }],
        };
        std::fs::write(&path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
        path
    }

    async fn test_guard() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await
    }
    async fn send_client(
        socket: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        message: &ClientMessage,
    ) {
        socket
            .send(Message::Text(
                serde_json::to_string(message).unwrap().into(),
            ))
            .await
            .unwrap();
    }

    async fn recv_server(
        socket: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    ) -> ServerMessage {
        let message = socket.next().await.unwrap().unwrap();
        match message {
            Message::Text(text) => serde_json::from_str(&text).unwrap(),
            _ => panic!("unexpected websocket frame"),
        }
    }

    async fn http_request_raw(
        addr: SocketAddr,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        body: Option<&[u8]>,
        headers: &[(&str, &str)],
    ) -> (u16, String, String) {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let body = body.unwrap_or_default();
        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Length: {}\r\n",
            addr,
            body.len()
        );
        if let Some(content_type) = content_type {
            request.push_str(&format!("Content-Type: {content_type}\r\n"));
        }
        for (name, value) in headers {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        if !body.is_empty() {
            stream.write_all(body).await.unwrap();
        }

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8(response).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let status_code = headers
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let content_type = headers
            .lines()
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                if key.eq_ignore_ascii_case("content-type") {
                    Some(value.trim().to_string())
                } else {
                    None
                }
            })
            .unwrap_or_default();
        (status_code, content_type, body.to_string())
    }

    async fn http_get_raw(addr: SocketAddr, path: &str) -> (u16, String, String) {
        http_request_raw(addr, "GET", path, None, None, &[]).await
    }

    async fn http_get(addr: SocketAddr, path: &str) -> (u16, serde_json::Value) {
        let (status_code, _, body) = http_get_raw(addr, path).await;
        (status_code, serde_json::from_str(&body).unwrap())
    }

    async fn http_get_with_headers(
        addr: SocketAddr,
        path: &str,
        headers: &[(&str, &str)],
    ) -> (u16, serde_json::Value) {
        let (status_code, _, body) = http_request_raw(addr, "GET", path, None, None, headers).await;
        (status_code, serde_json::from_str(&body).unwrap())
    }

    async fn http_put_json(
        addr: SocketAddr,
        path: &str,
        payload: &serde_json::Value,
    ) -> (u16, serde_json::Value) {
        let body = serde_json::to_vec(payload).unwrap();
        let (status_code, _, body) = http_request_raw(
            addr,
            "PUT",
            path,
            Some("application/json"),
            Some(&body),
            &[],
        )
        .await;
        (status_code, serde_json::from_str(&body).unwrap())
    }

    async fn http_put_json_with_headers(
        addr: SocketAddr,
        path: &str,
        payload: &serde_json::Value,
        headers: &[(&str, &str)],
    ) -> (u16, serde_json::Value) {
        let body = serde_json::to_vec(payload).unwrap();
        let (status_code, _, body) = http_request_raw(
            addr,
            "PUT",
            path,
            Some("application/json"),
            Some(&body),
            headers,
        )
        .await;
        (status_code, serde_json::from_str(&body).unwrap())
    }

    #[tokio::test]
    async fn websocket_server_handles_subscribe_mutate_and_ack() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path: event_log_path.clone(),
            checkpoint_store_path: checkpoint_path.clone(),
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();

        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));

        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;

        let snapshot = recv_server(&mut socket).await;
        let snapshot_checkpoint = match snapshot {
            ServerMessage::Snapshot(snapshot) => {
                assert_eq!(snapshot.records.len(), 1);
                snapshot.checkpoint
            }
            other => panic!("unexpected response: {other:?}"),
        };

        send_client(
            &mut socket,
            &ClientMessage::Mutate(
                Mutation::put(
                    "issues",
                    "issue-2",
                    "tenant-a",
                    serde_json::json!({"title": "Second", "status": "open", "priority": "medium"}),
                )
                .with_expected_version(1),
            ),
        )
        .await;

        let accepted_checkpoint = match recv_server(&mut socket).await {
            ServerMessage::MutationAccepted { checkpoint } => checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };
        let delta_checkpoint = match recv_server(&mut socket).await {
            ServerMessage::Delta(delta) => {
                assert_eq!(delta.from, snapshot_checkpoint);
                assert_eq!(delta.operations.len(), 1);
                delta.to
            }
            other => panic!("unexpected response: {other:?}"),
        };
        assert_eq!(accepted_checkpoint, delta_checkpoint);

        send_client(
            &mut socket,
            &ClientMessage::Ack {
                checkpoint: delta_checkpoint,
            },
        )
        .await;

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();

        let store = SessionCheckpointStore::new(&checkpoint_path).unwrap();
        assert_eq!(
            store.last_acked("client-a", &shape.id),
            Some(delta_checkpoint)
        );
    }

    #[tokio::test]
    async fn multiple_clients_receive_fanout_and_track_independent_acks() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("fanout-events.jsonl");
        let checkpoint_path = unique_path("fanout-checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path.clone(),
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));

        let url = format!("ws://{}", server.local_addr());
        let (mut socket_a, _) = connect_async(&url).await.unwrap();
        let (mut socket_b, _) = connect_async(url).await.unwrap();

        send_client(
            &mut socket_a,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        send_client(
            &mut socket_b,
            &ClientMessage::Hello {
                client_id: "client-b".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket_a).await,
            ServerMessage::HelloAck { .. }
        ));
        assert!(matches!(
            recv_server(&mut socket_b).await,
            ServerMessage::HelloAck { .. }
        ));

        send_client(
            &mut socket_a,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;
        send_client(
            &mut socket_b,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;

        let snapshot_a = match recv_server(&mut socket_a).await {
            ServerMessage::Snapshot(snapshot) => snapshot,
            other => panic!("unexpected response: {other:?}"),
        };
        let snapshot_b = match recv_server(&mut socket_b).await {
            ServerMessage::Snapshot(snapshot) => snapshot,
            other => panic!("unexpected response: {other:?}"),
        };
        assert_eq!(snapshot_a.checkpoint, snapshot_b.checkpoint);

        send_client(
            &mut socket_a,
            &ClientMessage::Mutate(
                Mutation::put(
                    "issues",
                    "issue-2",
                    "tenant-a",
                    serde_json::json!({"title": "Second", "status": "open", "priority": "medium"}),
                )
                .with_expected_version(1),
            ),
        )
        .await;

        let accepted_checkpoint = match recv_server(&mut socket_a).await {
            ServerMessage::MutationAccepted { checkpoint } => checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };
        let delta_a = match recv_server(&mut socket_a).await {
            ServerMessage::Delta(delta) => delta,
            other => panic!("unexpected response: {other:?}"),
        };
        let delta_b = match recv_server(&mut socket_b).await {
            ServerMessage::Delta(delta) => delta,
            other => panic!("unexpected response: {other:?}"),
        };
        assert_eq!(accepted_checkpoint, delta_a.to);
        assert_eq!(delta_a.to, delta_b.to);
        assert_eq!(delta_a.operations.len(), 1);
        assert_eq!(delta_b.operations.len(), 1);

        send_client(
            &mut socket_a,
            &ClientMessage::Ack {
                checkpoint: delta_a.to,
            },
        )
        .await;

        let _ = socket_a.close(None).await;
        let _ = socket_b.close(None).await;
        server.shutdown().await.unwrap();

        let store = SessionCheckpointStore::new(&checkpoint_path).unwrap();
        assert_eq!(store.last_acked("client-a", &shape.id), Some(delta_a.to));
        assert_eq!(store.last_acked("client-b", &shape.id), None);
    }

    #[tokio::test]
    async fn sqlite_restart_cycles_preserve_acked_resume_position() {
        let _guard = test_guard().await;
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let event_log_path = std::env::temp_dir().join(format!("shapeflux-soak-{nonce}.db"));
        let checkpoint_path = unique_path("sqlite-restart-checkpoints.json");
        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));

        let mut expected_version = 1u64;
        let mut last_acked = Checkpoint::ZERO;

        for cycle in 0..3 {
            let server = spawn_server(SyncServerConfig {
                listen_addr: "127.0.0.1:0".to_string(),
                status_listen_addr: None,
                control_api_enabled: false,
                control_api_token: None,
                event_log_path: event_log_path.clone(),
                checkpoint_store_path: checkpoint_path.clone(),
                access_control_path: None,
                seed_demo_data: cycle == 0,
                replication: None,
            })
            .await
            .unwrap();

            let url = format!("ws://{}", server.local_addr());
            let (mut socket, _) = connect_async(url).await.unwrap();
            send_client(
                &mut socket,
                &ClientMessage::Hello {
                    client_id: "client-a".to_string(),
                },
            )
            .await;
            let _ = recv_server(&mut socket).await;
            send_client(
                &mut socket,
                &ClientMessage::Subscribe {
                    shape: shape.clone(),
                    resume_from: None,
                },
            )
            .await;

            match recv_server(&mut socket).await {
                ServerMessage::Snapshot(snapshot) => {
                    assert_eq!(cycle, 0);
                    let _ = snapshot.checkpoint;
                }
                ServerMessage::Delta(delta) => {
                    assert!(delta.operations.is_empty());
                    assert_eq!(delta.to, last_acked);
                }
                other => panic!("unexpected response: {other:?}"),
            }

            send_client(
                &mut socket,
                &ClientMessage::Mutate(
                    Mutation::put(
                        "issues",
                        "issue-2",
                        "tenant-a",
                        serde_json::json!({
                            "title": format!("Second cycle {cycle}"),
                            "status": "open",
                            "priority": "medium"
                        }),
                    )
                    .with_expected_version(expected_version),
                ),
            )
            .await;

            let accepted_checkpoint = match recv_server(&mut socket).await {
                ServerMessage::MutationAccepted { checkpoint } => checkpoint,
                other => panic!("unexpected response: {other:?}"),
            };
            let delta = match recv_server(&mut socket).await {
                ServerMessage::Delta(delta) => delta,
                other => panic!("unexpected response: {other:?}"),
            };
            assert_eq!(delta.to, accepted_checkpoint);

            send_client(
                &mut socket,
                &ClientMessage::Ack {
                    checkpoint: delta.to,
                },
            )
            .await;
            last_acked = delta.to;
            expected_version += 1;

            let _ = socket.close(None).await;
            server.shutdown().await.unwrap();
        }

        let store = SessionCheckpointStore::new(&checkpoint_path).unwrap();
        assert_eq!(store.last_acked("client-a", &shape.id), Some(last_acked));
    }
    #[tokio::test]
    async fn checkpoint_store_only_persists_after_ack() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path.clone(),
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;

        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;
        let snapshot_checkpoint = match recv_server(&mut socket).await {
            ServerMessage::Snapshot(snapshot) => snapshot.checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };

        let store = SessionCheckpointStore::new(&checkpoint_path).unwrap();
        assert_eq!(store.last_acked("client-a", &shape.id), None);

        send_client(
            &mut socket,
            &ClientMessage::Ack {
                checkpoint: snapshot_checkpoint,
            },
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let store = SessionCheckpointStore::new(&checkpoint_path).unwrap();
        assert_eq!(
            store.last_acked("client-a", &shape.id),
            Some(snapshot_checkpoint)
        );

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reject_ack_ahead_of_last_delivered_checkpoint() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path.clone(),
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;

        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;
        let snapshot_checkpoint = match recv_server(&mut socket).await {
            ServerMessage::Snapshot(snapshot) => snapshot.checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };

        send_client(
            &mut socket,
            &ClientMessage::Ack {
                checkpoint: snapshot_checkpoint.next(),
            },
        )
        .await;

        match recv_server(&mut socket).await {
            ServerMessage::Rejected { reason } => {
                assert!(reason.contains("ahead of the last delivered checkpoint"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let store = SessionCheckpointStore::new(&checkpoint_path).unwrap();
        assert_eq!(store.last_acked("client-a", &shape.id), None);

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn status_endpoint_reports_health() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let (status_code, body) = http_get(server.status_addr().unwrap(), "/healthz").await;
        assert_eq!(status_code, 200);
        assert_eq!(body["status"], serde_json::json!("ok"));
        assert_eq!(body["ready"], serde_json::json!(true));
        assert_eq!(body["replication"], serde_json::Value::Null);

        let (ready_code, ready_body) = http_get(server.status_addr().unwrap(), "/readyz").await;
        assert_eq!(ready_code, 200);
        assert_eq!(ready_body["ready"], serde_json::json!(true));

        let (replication_code, replication_body) =
            http_get(server.status_addr().unwrap(), "/replication/status").await;
        assert_eq!(replication_code, 404);
        assert_eq!(replication_body["enabled"], serde_json::json!(false));

        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn status_endpoint_exports_metrics_and_traces() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();
        let status_addr = server.status_addr().unwrap();

        let _ = http_get(status_addr, "/healthz").await;
        let _ = http_get(status_addr, "/readyz").await;

        let (metrics_code, metrics_content_type, metrics_body) =
            http_get_raw(status_addr, "/metrics").await;
        assert_eq!(metrics_code, 200);
        assert!(metrics_content_type.starts_with("text/plain"));
        assert!(metrics_body.contains("sync_server_active_connections"));
        assert!(metrics_body.contains("sync_server_checkpoint"));
        assert!(metrics_body.contains("sync_server_status_requests_total"));
        assert!(metrics_body.contains(
            "sync_server_status_requests_total{path=\"/healthz\",status_code=\"200\"} 1"
        ));

        let (traces_code, traces_body) = http_get(status_addr, "/traces").await;
        assert_eq!(traces_code, 200);
        let trace_events = traces_body
            .as_array()
            .expect("trace endpoint returns array");
        assert!(!trace_events.is_empty());
        assert!(trace_events.iter().any(|event| {
            event["event"] == serde_json::json!("status.request")
                || event["event"] == serde_json::json!("connection.accepted")
        }));

        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn control_plane_endpoints_are_opt_in() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let (status_code, body) = http_get(server.status_addr().unwrap(), "/control/summary").await;
        assert_eq!(status_code, 404);
        assert_eq!(body["error"], serde_json::json!("not found"));

        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn control_plane_requires_token_when_configured() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: Some("shapeflux-secret".to_string()),
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let status_addr = server.status_addr().unwrap();
        let (health_code, _) = http_get(status_addr, "/healthz").await;
        assert_eq!(health_code, 200);

        let (missing_code, missing_body) = http_get(status_addr, "/control/summary").await;
        assert_eq!(missing_code, 401);
        assert_eq!(
            missing_body["code"],
            serde_json::json!("missing_control_api_token")
        );

        let (invalid_code, invalid_body) = http_get_with_headers(
            status_addr,
            "/control/summary",
            &[("Authorization", "Bearer wrong-token")],
        )
        .await;
        assert_eq!(invalid_code, 401);
        assert_eq!(
            invalid_body["code"],
            serde_json::json!("invalid_control_api_token")
        );

        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn control_plane_accepts_bearer_and_header_tokens() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: Some("shapeflux-secret".to_string()),
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let status_addr = server.status_addr().unwrap();
        let (summary_code, summary) = http_get_with_headers(
            status_addr,
            "/control/summary",
            &[("Authorization", "Bearer shapeflux-secret")],
        )
        .await;
        assert_eq!(summary_code, 200);
        assert_eq!(summary["control_api_auth_enabled"], serde_json::json!(true));

        let updated_config = json!({
            "principals": [],
            "shapes": []
        });
        let (put_code, put_body) = http_put_json_with_headers(
            status_addr,
            "/control/access-control",
            &updated_config,
            &[("X-ShapeFlux-Control-Token", "shapeflux-secret")],
        )
        .await;
        assert_eq!(put_code, 200);
        assert_eq!(put_body["configured"], serde_json::json!(true));
        assert_eq!(put_body["principal_count"], serde_json::json!(0));
        assert_eq!(put_body["shape_count"], serde_json::json!(0));

        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn active_subscription_is_revoked_after_access_control_update() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));

        let subscribed_shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", json!("open"));
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: subscribed_shape,
                resume_from: None,
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::Snapshot(_)
        ));

        let updated_config = json!({
            "principals": [
                {
                    "client_id": "client-a",
                    "tenant_id": "tenant-a",
                    "allow_all_registered_shapes": false,
                    "allowed_shapes": ["tenant-a-closed-issues"],
                    "allowed_mutation_tables": ["issues"]
                }
            ],
            "shapes": [
                {
                    "shape": {
                        "id": "tenant-a-closed-issues",
                        "table": "issues",
                        "tenant_id": "tenant-a",
                        "equals": {
                            "status": "closed"
                        }
                    },
                    "allowed_client_ids": []
                }
            ]
        });
        let (put_code, _) = http_put_json(
            server.status_addr().unwrap(),
            "/control/access-control",
            &updated_config,
        )
        .await;
        assert_eq!(put_code, 200);

        match recv_server(&mut socket).await {
            ServerMessage::Rejected { reason } => {
                assert!(reason.contains("subscription revoked after access-control update"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn control_plane_lists_runtime_state_and_events() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));

        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("open")),
                resume_from: None,
            },
        )
        .await;
        let snapshot_checkpoint = match recv_server(&mut socket).await {
            ServerMessage::Snapshot(snapshot) => snapshot.checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };
        send_client(
            &mut socket,
            &ClientMessage::Ack {
                checkpoint: snapshot_checkpoint,
            },
        )
        .await;
        let status_addr = server.status_addr().unwrap();
        let (summary_code, summary) = http_get(status_addr, "/control/summary").await;
        assert_eq!(summary_code, 200);
        assert_eq!(summary["enabled"], serde_json::json!(true));
        assert_eq!(summary["access_control_enabled"], serde_json::json!(true));
        assert_eq!(summary["registered_principal_count"], serde_json::json!(1));
        assert_eq!(summary["registered_shape_count"], serde_json::json!(1));
        assert_eq!(summary["stored_checkpoint_count"], serde_json::json!(1));
        assert_eq!(summary["server_checkpoint"], serde_json::json!(2));

        let (access_control_code, access_control) =
            http_get(status_addr, "/control/access-control").await;
        assert_eq!(access_control_code, 200);
        assert_eq!(access_control["configured"], serde_json::json!(true));
        assert_eq!(access_control["principal_count"], serde_json::json!(1));
        assert_eq!(access_control["shape_count"], serde_json::json!(1));
        assert_eq!(
            access_control["config"]["shapes"][0]["shape"]["id"],
            serde_json::json!("tenant-a-open-issues")
        );

        let (principals_code, principals) = http_get(status_addr, "/control/principals").await;
        assert_eq!(principals_code, 200);
        assert_eq!(principals["principals"].as_array().unwrap().len(), 1);
        assert_eq!(
            principals["principals"][0]["client_id"],
            serde_json::json!("client-a")
        );

        let (shapes_code, shapes) = http_get(status_addr, "/control/shapes").await;
        assert_eq!(shapes_code, 200);
        assert_eq!(shapes["shapes"].as_array().unwrap().len(), 1);
        assert_eq!(
            shapes["shapes"][0]["shape"]["id"],
            serde_json::json!("tenant-a-open-issues")
        );

        let (checkpoints_code, checkpoints) = http_get(status_addr, "/control/checkpoints").await;
        assert_eq!(checkpoints_code, 200);
        assert_eq!(checkpoints["checkpoints"].as_array().unwrap().len(), 1);
        assert_eq!(
            checkpoints["checkpoints"][0]["client_id"],
            serde_json::json!("client-a")
        );

        let (events_code, events) = http_get(status_addr, "/control/events?from=0&limit=1").await;
        assert_eq!(events_code, 200);
        assert_eq!(events["from_exclusive"], serde_json::json!(0));
        assert_eq!(events["head_checkpoint"], serde_json::json!(2));
        assert_eq!(events["limit"], serde_json::json!(1));
        assert_eq!(events["returned"], serde_json::json!(1));
        assert_eq!(events["has_more"], serde_json::json!(true));
        assert_eq!(events["events"][0]["checkpoint"], serde_json::json!(1));

        let (invalid_code, invalid) = http_get(status_addr, "/control/events?limit=0").await;
        assert_eq!(invalid_code, 400);
        assert!(invalid["error"].as_str().unwrap().contains("between 1 and"));

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn control_plane_updates_access_control_and_hot_reloads() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path.clone()),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let status_addr = server.status_addr().unwrap();
        let updated_config = json!({
            "principals": [
                {
                    "client_id": "client-a",
                    "tenant_id": "tenant-a",
                    "allow_all_registered_shapes": false,
                    "allowed_shapes": ["tenant-a-closed-issues"],
                    "allowed_mutation_tables": ["issues"]
                }
            ],
            "shapes": [
                {
                    "shape": {
                        "id": "tenant-a-closed-issues",
                        "table": "issues",
                        "tenant_id": "tenant-a",
                        "equals": {
                            "status": "closed"
                        }
                    },
                    "allowed_client_ids": []
                }
            ]
        });
        let (put_code, put_body) =
            http_put_json(status_addr, "/control/access-control", &updated_config).await;
        assert_eq!(put_code, 200);
        assert_eq!(put_body["configured"], serde_json::json!(true));
        assert_eq!(put_body["principal_count"], serde_json::json!(1));
        assert_eq!(put_body["shape_count"], serde_json::json!(1));
        assert_eq!(
            put_body["config"]["shapes"][0]["shape"]["id"],
            serde_json::json!("tenant-a-closed-issues")
        );

        let persisted: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&access_control_path).unwrap()).unwrap();
        assert_eq!(
            persisted["shapes"][0]["shape"]["id"],
            serde_json::json!("tenant-a-closed-issues")
        );

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));

        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("open")),
                resume_from: None,
            },
        )
        .await;
        match recv_server(&mut socket).await {
            ServerMessage::Rejected { reason } => {
                assert!(reason.contains("shape `tenant-a-open-issues` is not registered"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: ShapeSpec::new("tenant-a-closed-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("closed")),
                resume_from: None,
            },
        )
        .await;
        match recv_server(&mut socket).await {
            ServerMessage::Snapshot(snapshot) => {
                assert_eq!(snapshot.records.len(), 1);
                assert_eq!(snapshot.records[0].id, "issue-2");
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn control_plane_rejects_invalid_access_control_updates_without_mutating_state() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();
        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let status_addr = server.status_addr().unwrap();
        let invalid_config = json!({
            "principals": [
                {
                    "client_id": "client-a",
                    "tenant_id": "tenant-a",
                    "allow_all_registered_shapes": false,
                    "allowed_shapes": ["tenant-a-open-issues"],
                    "allowed_mutation_tables": ["issues"]
                },
                {
                    "client_id": "client-a",
                    "tenant_id": "tenant-a",
                    "allow_all_registered_shapes": false,
                    "allowed_shapes": ["tenant-a-open-issues"],
                    "allowed_mutation_tables": ["issues"]
                }
            ],
            "shapes": [
                {
                    "shape": {
                        "id": "tenant-a-open-issues",
                        "table": "issues",
                        "tenant_id": "tenant-a",
                        "equals": {
                            "status": "open"
                        }
                    },
                    "allowed_client_ids": []
                }
            ]
        });
        let (put_code, put_body) =
            http_put_json(status_addr, "/control/access-control", &invalid_config).await;
        assert_eq!(put_code, 400);
        assert_eq!(
            put_body["code"],
            serde_json::json!("invalid_access_control_payload")
        );

        let (access_control_code, access_control) =
            http_get(status_addr, "/control/access-control").await;
        assert_eq!(access_control_code, 200);
        assert_eq!(
            access_control["config"]["shapes"][0]["shape"]["id"],
            serde_json::json!("tenant-a-open-issues")
        );

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("open")),
                resume_from: None,
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::Snapshot(_)
        ));

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn readiness_logic_reports_retrying_replication_as_not_ready() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let status = replication::new_replication_status_handle();
        {
            let mut guard = status.lock().unwrap();
            guard.phase = ReplicationPhase::Retrying;
            guard.retry_count = 3;
            guard.last_error = Some("connect failed".to_string());
        }
        let state = std::sync::Arc::new(AppState {
            engine: RwLock::new(SyncEngine::new()),
            event_log: AsyncMutex::new(DurableEventLog::open(&event_log_path).unwrap()),
            checkpoints: SessionCheckpointStore::new(&checkpoint_path).unwrap(),
            notifications: broadcast::channel(8).0,
            replication_status: Some(status),
            access_control: RwLock::new(AccessControlRuntime::default()),
            control_api_enabled: false,
            control_api_token: None,
            active_connections: AtomicUsize::new(0),
            websocket_connections_accepted_total: AtomicU64::new(0),
            websocket_connections_closed_total: AtomicU64::new(0),
            mutations_accepted_total: AtomicU64::new(0),
            external_changes_applied_total: AtomicU64::new(0),
            replication_apply_success_total: AtomicU64::new(0),
            replication_apply_failure_total: AtomicU64::new(0),
            status_requests: Mutex::new(BTreeMap::new()),
            trace_events: Mutex::new(VecDeque::new()),
        });

        let health = build_health_response(&state).await;
        let replication = build_replication_status_response(&state);

        assert!(!health.ready);
        assert_eq!(health.status, "degraded");
        assert!(replication.enabled);
        assert!(!replication.ready);
        assert!(matches!(
            replication.status.as_ref().map(|status| &status.phase),
            Some(ReplicationPhase::Retrying)
        ));
    }

    #[tokio::test]
    async fn server_resumes_from_persisted_checkpoint() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));

        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path: event_log_path.clone(),
            checkpoint_store_path: checkpoint_path.clone(),
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();

        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;
        send_client(
            &mut socket,
            &ClientMessage::Mutate(
                Mutation::put(
                    "issues",
                    "issue-2",
                    "tenant-a",
                    serde_json::json!({"title": "Second", "status": "open", "priority": "medium"}),
                )
                .with_expected_version(1),
            ),
        )
        .await;
        let checkpoint = match recv_server(&mut socket).await {
            ServerMessage::MutationAccepted { checkpoint } => checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };
        let _ = recv_server(&mut socket).await;
        send_client(&mut socket, &ClientMessage::Ack { checkpoint }).await;
        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();

        let resumed = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: None,
            seed_demo_data: false,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", resumed.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape,
                resume_from: None,
            },
        )
        .await;

        match recv_server(&mut socket).await {
            ServerMessage::Delta(delta) => {
                assert!(delta.operations.is_empty());
                assert_eq!(delta.to, checkpoint);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = socket.close(None).await;
        resumed.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn server_replays_from_sqlite_event_log() {
        let _guard = test_guard().await;
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let event_log_path = std::env::temp_dir().join(format!("sync-server-events-{nonce}.db"));
        let checkpoint_path = unique_path("checkpoints.json");
        let shape = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", serde_json::json!("open"));

        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: Some("127.0.0.1:0".to_string()),
            control_api_enabled: true,
            control_api_token: None,
            event_log_path: event_log_path.clone(),
            checkpoint_store_path: checkpoint_path.clone(),
            access_control_path: None,
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let (summary_code, summary) =
            http_get(server.status_addr().unwrap(), "/control/summary").await;
        assert_eq!(summary_code, 200);
        assert_eq!(summary["event_log_backend"], serde_json::json!("sqlite"));

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: shape.clone(),
                resume_from: None,
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;
        send_client(
            &mut socket,
            &ClientMessage::Mutate(
                Mutation::put(
                    "issues",
                    "issue-2",
                    "tenant-a",
                    serde_json::json!({"title": "Second", "status": "open", "priority": "medium"}),
                )
                .with_expected_version(1),
            ),
        )
        .await;
        let checkpoint = match recv_server(&mut socket).await {
            ServerMessage::MutationAccepted { checkpoint } => checkpoint,
            other => panic!("unexpected response: {other:?}"),
        };
        let _ = recv_server(&mut socket).await;
        send_client(&mut socket, &ClientMessage::Ack { checkpoint }).await;
        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();

        let resumed = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: None,
            seed_demo_data: false,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", resumed.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();
        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        let _ = recv_server(&mut socket).await;
        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape,
                resume_from: None,
            },
        )
        .await;

        match recv_server(&mut socket).await {
            ServerMessage::Delta(delta) => {
                assert!(delta.operations.is_empty());
                assert_eq!(delta.to, checkpoint);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = socket.close(None).await;
        resumed.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn access_control_rejects_unregistered_shape_definition() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();

        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();

        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));

        send_client(
            &mut socket,
            &ClientMessage::Subscribe {
                shape: ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("closed")),
                resume_from: None,
            },
        )
        .await;

        match recv_server(&mut socket).await {
            ServerMessage::Rejected { reason } => {
                assert!(reason.contains("does not match the registered definition"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn access_control_rejects_cross_tenant_mutation() {
        let _guard = test_guard().await;
        let event_log_path = unique_path("events.jsonl");
        let checkpoint_path = unique_path("checkpoints.json");
        let access_control_path = write_access_control_file();

        let server = spawn_server(SyncServerConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            status_listen_addr: None,
            control_api_enabled: false,
            control_api_token: None,
            event_log_path,
            checkpoint_store_path: checkpoint_path,
            access_control_path: Some(access_control_path),
            seed_demo_data: true,
            replication: None,
        })
        .await
        .unwrap();

        let url = format!("ws://{}", server.local_addr());
        let (mut socket, _) = connect_async(url).await.unwrap();

        send_client(
            &mut socket,
            &ClientMessage::Hello {
                client_id: "client-a".to_string(),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut socket).await,
            ServerMessage::HelloAck { .. }
        ));

        send_client(
            &mut socket,
            &ClientMessage::Mutate(Mutation::put(
                "issues",
                "issue-x",
                "tenant-b",
                json!({"title": "Blocked", "status": "open"}),
            )),
        )
        .await;

        match recv_server(&mut socket).await {
            ServerMessage::Rejected { reason } => {
                assert!(reason.contains("cannot mutate tenant `tenant-b`"));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = socket.close(None).await;
        server.shutdown().await.unwrap();
    }
}
