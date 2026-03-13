use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pg_cdc::PgCdcIngestor;
use pg_replication::{
    DecodedReplicationEvent, Lsn, PgControlPlaneConfig, PgOutputChange, PgReplicationConfig,
    PgReplicationStream, PgTableMapping, PgTableMappings, ensure_control_plane,
};
use serde::{Deserialize, Serialize};
use sync_core::Checkpoint;
use tokio::task::JoinHandle;

use crate::{AppState, SyncServerError};

pub(crate) type ReplicationStatusHandle = Arc<Mutex<ReplicationStatus>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicationPhase {
    Starting,
    EnsuringControlPlane,
    Connecting,
    Streaming,
    Retrying,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationStatus {
    pub phase: ReplicationPhase,
    pub retry_count: u32,
    pub last_applied_lsn: Option<String>,
    pub last_applied_checkpoint: Option<Checkpoint>,
    pub last_error: Option<String>,
    pub updated_at_epoch_ms: u128,
}

impl Default for ReplicationStatus {
    fn default() -> Self {
        Self {
            phase: ReplicationPhase::Starting,
            retry_count: 0,
            last_applied_lsn: None,
            last_applied_checkpoint: None,
            last_error: None,
            updated_at_epoch_ms: crate::now_epoch_ms(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredReplicationProgress {
    last_lsn: String,
    last_checkpoint: Option<Checkpoint>,
    updated_at_epoch_ms: u128,
}

#[derive(Debug)]
struct ReplicationProgressStore {
    path: PathBuf,
    record: Mutex<Option<StoredReplicationProgress>>,
}

#[derive(Debug, Clone)]
pub struct SyncServerReplicationConfig {
    pub control_plane: Option<PgControlPlaneConfig>,
    pub stream: PgReplicationConfig,
    pub tables: PgTableMappings,
    pub progress_store_path: Option<PathBuf>,
    pub reconnect_base_delay_ms: u64,
    pub reconnect_max_delay_ms: u64,
}

impl SyncServerReplicationConfig {
    pub fn new(
        stream: PgReplicationConfig,
        tables: impl IntoIterator<Item = PgTableMapping>,
    ) -> Self {
        Self {
            control_plane: None,
            stream,
            tables: PgTableMappings::new(tables),
            progress_store_path: None,
            reconnect_base_delay_ms: 250,
            reconnect_max_delay_ms: 5_000,
        }
    }

    pub fn with_control_plane(mut self, control_plane: PgControlPlaneConfig) -> Self {
        self.control_plane = Some(control_plane);
        self
    }

    pub fn with_progress_store_path(mut self, progress_store_path: impl Into<PathBuf>) -> Self {
        self.progress_store_path = Some(progress_store_path.into());
        self
    }

    pub fn with_reconnect_backoff(mut self, base_delay_ms: u64, max_delay_ms: u64) -> Self {
        self.reconnect_base_delay_ms = base_delay_ms;
        self.reconnect_max_delay_ms = max_delay_ms.max(base_delay_ms);
        self
    }
}

pub(crate) fn new_replication_status_handle() -> ReplicationStatusHandle {
    Arc::new(Mutex::new(ReplicationStatus::default()))
}

pub(crate) fn default_progress_store_path(event_log_path: &Path) -> PathBuf {
    let file_stem = event_log_path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("sync-server-events");
    let file_name = format!("{file_stem}-replication-progress.json");
    event_log_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(file_name)
}

impl ReplicationProgressStore {
    fn new(path: impl Into<PathBuf>) -> Result<Self, SyncServerError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let record = if path.exists() {
            let content = std::fs::read_to_string(&path)?;
            if content.trim().is_empty() {
                None
            } else {
                Some(serde_json::from_str(&content)?)
            }
        } else {
            None
        };

        Ok(Self {
            path,
            record: Mutex::new(record),
        })
    }

    fn last_lsn(&self) -> Result<Option<Lsn>, SyncServerError> {
        self.record
            .lock()
            .expect("replication progress mutex poisoned")
            .as_ref()
            .map(|record| {
                Lsn::parse(&record.last_lsn).map_err(|error| {
                    SyncServerError::Replication(pg_replication::PgReplicationError::Lsn(error))
                })
            })
            .transpose()
    }

    fn put(&self, lsn: Lsn, checkpoint: Option<Checkpoint>) -> Result<(), SyncServerError> {
        let record = StoredReplicationProgress {
            last_lsn: lsn.to_string(),
            last_checkpoint: checkpoint,
            updated_at_epoch_ms: crate::now_epoch_ms(),
        };
        let mut guard = self
            .record
            .lock()
            .expect("replication progress mutex poisoned");
        *guard = Some(record.clone());
        persist_json_file(&self.path, &record)
    }

    fn snapshot(&self) -> Option<StoredReplicationProgress> {
        self.record
            .lock()
            .expect("replication progress mutex poisoned")
            .clone()
    }
}

fn set_status(
    status: Option<&ReplicationStatusHandle>,
    mutate: impl FnOnce(&mut ReplicationStatus),
) {
    let Some(status) = status else {
        return;
    };

    let mut status = status.lock().expect("replication status mutex poisoned");
    mutate(&mut status);
    status.updated_at_epoch_ms = crate::now_epoch_ms();
}

fn mark_phase(
    status: Option<&ReplicationStatusHandle>,
    phase: ReplicationPhase,
    retry_count: u32,
    last_error: Option<String>,
) {
    set_status(status, |status| {
        status.phase = phase;
        status.retry_count = retry_count;
        status.last_error = last_error;
    });
}

fn mark_progress(
    status: Option<&ReplicationStatusHandle>,
    lsn: Lsn,
    checkpoint: Option<Checkpoint>,
) {
    set_status(status, |status| {
        status.phase = ReplicationPhase::Streaming;
        status.retry_count = 0;
        status.last_error = None;
        status.last_applied_lsn = Some(lsn.to_string());
        if checkpoint.is_some() {
            status.last_applied_checkpoint = checkpoint;
        }
    });
}

fn effective_start_lsn(
    configured_start_lsn: &str,
    progress_store: &ReplicationProgressStore,
) -> Result<Lsn, SyncServerError> {
    let configured = Lsn::parse(configured_start_lsn).map_err(|error| {
        SyncServerError::Replication(pg_replication::PgReplicationError::Lsn(error))
    })?;
    Ok(progress_store
        .last_lsn()?
        .map_or(configured, |stored| stored.max(configured)))
}

fn next_backoff_delay(base_delay_ms: u64, max_delay_ms: u64, retry_count: u32) -> Duration {
    let exponent = retry_count.saturating_sub(1).min(10);
    let multiplier = 1u64 << exponent;
    Duration::from_millis((base_delay_ms.saturating_mul(multiplier)).min(max_delay_ms))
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

pub async fn spawn_replication_worker(
    state: Arc<AppState>,
    config: SyncServerReplicationConfig,
) -> Result<JoinHandle<()>, SyncServerError> {
    let progress_store = ReplicationProgressStore::new(
        config
            .progress_store_path
            .clone()
            .expect("replication progress path must be resolved before worker spawn"),
    )?;
    let tables = config.tables.clone();
    let status = state.replication_status.clone();

    if let Some(snapshot) = progress_store.snapshot() {
        set_status(status.as_ref(), |status| {
            status.last_applied_lsn = Some(snapshot.last_lsn);
            status.last_applied_checkpoint = snapshot.last_checkpoint;
        });
    }

    Ok(tokio::spawn(async move {
        let ingestor = PgCdcIngestor;
        let mut retry_count = 0u32;

        loop {
            if let Some(control_plane) = &config.control_plane {
                mark_phase(
                    status.as_ref(),
                    ReplicationPhase::EnsuringControlPlane,
                    retry_count,
                    None,
                );
                if let Err(error) = ensure_control_plane(control_plane).await {
                    retry_count += 1;
                    let delay = next_backoff_delay(
                        config.reconnect_base_delay_ms,
                        config.reconnect_max_delay_ms,
                        retry_count,
                    );
                    mark_phase(
                        status.as_ref(),
                        ReplicationPhase::Retrying,
                        retry_count,
                        Some(error.to_string()),
                    );
                    tracing::warn!(%error, retry_count, delay_ms = delay.as_millis(), "replication control-plane check failed");
                    tokio::time::sleep(delay).await;
                    continue;
                }
            }

            mark_phase(
                status.as_ref(),
                ReplicationPhase::Connecting,
                retry_count,
                None,
            );
            let start_lsn = match effective_start_lsn(&config.stream.start_lsn, &progress_store) {
                Ok(start_lsn) => start_lsn,
                Err(error) => {
                    mark_phase(
                        status.as_ref(),
                        ReplicationPhase::Failed,
                        retry_count,
                        Some(error.to_string()),
                    );
                    tracing::warn!(%error, "replication worker failed to resolve start lsn");
                    break;
                }
            };
            let mut stream_config = config.stream.clone();
            stream_config.start_lsn = start_lsn.to_string();

            let mut stream = match PgReplicationStream::connect(&stream_config).await {
                Ok(stream) => {
                    retry_count = 0;
                    mark_phase(status.as_ref(), ReplicationPhase::Streaming, 0, None);
                    stream
                }
                Err(error) => {
                    retry_count += 1;
                    let delay = next_backoff_delay(
                        config.reconnect_base_delay_ms,
                        config.reconnect_max_delay_ms,
                        retry_count,
                    );
                    mark_phase(
                        status.as_ref(),
                        ReplicationPhase::Retrying,
                        retry_count,
                        Some(error.to_string()),
                    );
                    tracing::warn!(%error, retry_count, delay_ms = delay.as_millis(), start_lsn = %stream_config.start_lsn, "replication stream connect failed");
                    tokio::time::sleep(delay).await;
                    continue;
                }
            };

            let mut last_applied_lsn = match progress_store.last_lsn() {
                Ok(last_applied_lsn) => last_applied_lsn,
                Err(error) => {
                    mark_phase(
                        status.as_ref(),
                        ReplicationPhase::Failed,
                        retry_count,
                        Some(error.to_string()),
                    );
                    tracing::warn!(%error, "replication worker failed to load stored lsn");
                    break;
                }
            };

            let outcome = loop {
                match stream.recv().await {
                    Ok(Some(DecodedReplicationEvent::Cdc { lsn, event })) => {
                        if last_applied_lsn.is_some_and(|seen| lsn <= seen) {
                            stream.acknowledge(lsn);
                            continue;
                        }

                        let change = ingestor.map_event(&event);
                        match crate::apply_record_change_and_persist(&state, change).await {
                            Ok(checkpoint) => {
                                if let Err(error) = progress_store.put(lsn, Some(checkpoint)) {
                                    state.record_replication_apply_failure(
                                        Some(lsn.to_string()),
                                        error.to_string(),
                                    );
                                    break Err(error);
                                }
                                mark_progress(status.as_ref(), lsn, Some(checkpoint));
                                state.record_replication_apply_success(
                                    lsn.to_string(),
                                    Some(checkpoint),
                                );
                                last_applied_lsn = Some(lsn);
                                stream.acknowledge(lsn);
                            }
                            Err(error) => {
                                state.record_replication_apply_failure(
                                    Some(lsn.to_string()),
                                    error.to_string(),
                                );
                                tracing::warn!(%error, lsn = %lsn, table = %event.table, "replication worker failed to apply logical message");
                                break Err(error);
                            }
                        }
                    }
                    Ok(Some(DecodedReplicationEvent::PgOutputChange {
                        wal_end, change, ..
                    })) => {
                        if last_applied_lsn.is_some_and(|seen| wal_end <= seen) {
                            stream.acknowledge(wal_end);
                            continue;
                        }

                        match apply_pgoutput_change_and_persist(&state, &tables, change).await {
                            Ok(checkpoint) => {
                                if let Err(error) = progress_store.put(wal_end, checkpoint) {
                                    state.record_replication_apply_failure(
                                        Some(wal_end.to_string()),
                                        error.to_string(),
                                    );
                                    break Err(error);
                                }
                                mark_progress(status.as_ref(), wal_end, checkpoint);
                                state.record_replication_apply_success(
                                    wal_end.to_string(),
                                    checkpoint,
                                );
                                last_applied_lsn = Some(wal_end);
                                stream.acknowledge(wal_end);
                            }
                            Err(error) => {
                                state.record_replication_apply_failure(
                                    Some(wal_end.to_string()),
                                    error.to_string(),
                                );
                                tracing::warn!(%error, wal_end = %wal_end, "replication worker failed to apply pgoutput change");
                                break Err(error);
                            }
                        }
                    }
                    Ok(Some(DecodedReplicationEvent::KeepAlive { wal_end, .. })) => {
                        mark_phase(
                            status.as_ref(),
                            ReplicationPhase::Streaming,
                            retry_count,
                            None,
                        );
                        stream.acknowledge(wal_end);
                    }
                    Ok(Some(DecodedReplicationEvent::StoppedAt { lsn })) => {
                        let _ = progress_store.put(lsn, None);
                        set_status(status.as_ref(), |status| {
                            status.phase = ReplicationPhase::Stopped;
                            status.retry_count = 0;
                            status.last_error = None;
                            status.last_applied_lsn = Some(lsn.to_string());
                        });
                        stream.acknowledge(lsn);
                        break Ok(false);
                    }
                    Ok(Some(DecodedReplicationEvent::PgOutputRelation { relation, .. })) => {
                        tracing::debug!(relation = %relation.relation_key(), "registered pgoutput relation metadata");
                    }
                    Ok(Some(DecodedReplicationEvent::RawXLogData { tag, .. })) => {
                        tracing::debug!(tag = %char::from(tag), "ignored unsupported pgoutput message");
                    }
                    Ok(Some(DecodedReplicationEvent::SkippedMessage { prefix })) => {
                        tracing::debug!(%prefix, "ignored unrelated logical replication message");
                    }
                    Ok(None) => break Ok(true),
                    Err(error) => break Err(SyncServerError::Replication(error)),
                }
            };

            match outcome {
                Ok(false) => break,
                Ok(true) => {
                    retry_count += 1;
                    let delay = next_backoff_delay(
                        config.reconnect_base_delay_ms,
                        config.reconnect_max_delay_ms,
                        retry_count,
                    );
                    mark_phase(
                        status.as_ref(),
                        ReplicationPhase::Retrying,
                        retry_count,
                        Some("replication stream ended; reconnecting".to_string()),
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(error) => {
                    let should_retry = matches!(error, SyncServerError::Replication(_));
                    if should_retry {
                        retry_count += 1;
                        let delay = next_backoff_delay(
                            config.reconnect_base_delay_ms,
                            config.reconnect_max_delay_ms,
                            retry_count,
                        );
                        mark_phase(
                            status.as_ref(),
                            ReplicationPhase::Retrying,
                            retry_count,
                            Some(error.to_string()),
                        );
                        tracing::warn!(%error, retry_count, delay_ms = delay.as_millis(), "replication worker retrying after stream error");
                        tokio::time::sleep(delay).await;
                    } else {
                        mark_phase(
                            status.as_ref(),
                            ReplicationPhase::Failed,
                            retry_count,
                            Some(error.to_string()),
                        );
                        tracing::warn!(%error, "replication worker stopped after apply/persist error");
                        break;
                    }
                }
            }
        }
    }))
}

async fn apply_pgoutput_change_and_persist(
    state: &Arc<AppState>,
    tables: &PgTableMappings,
    change: PgOutputChange,
) -> Result<Option<Checkpoint>, SyncServerError> {
    let record_change = {
        let engine = state.engine.read().await;
        tables.map_change(&engine, &change)?
    };

    if let Some(record_change) = record_change {
        let checkpoint = crate::apply_record_change_and_persist(state, record_change).await?;
        return Ok(Some(checkpoint));
    }

    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use pg_replication::{
        PgOutputChangeKind, PgOutputColumn, PgOutputRelation, PgTupleData, PgTupleValue,
    };
    use serde_json::json;
    use sync_core::{Record, SyncEngine};
    use sync_log::{DurableEventLog, EventLog};
    use tokio::sync::{Mutex as AsyncMutex, RwLock, broadcast};

    use super::*;

    #[tokio::test]
    async fn pgoutput_changes_are_applied_and_persisted() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let event_log_path = std::env::temp_dir().join(format!("sync-server-repl-{nonce}.jsonl"));
        let checkpoint_path =
            std::env::temp_dir().join(format!("sync-server-repl-{nonce}-checkpoints.json"));

        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                1,
                json!({"status": "open", "description": "cached"}),
            ),
        );

        let (notifications, _) = broadcast::channel(8);
        let state = Arc::new(AppState {
            engine: RwLock::new(engine),
            event_log: AsyncMutex::new(DurableEventLog::open(&event_log_path).unwrap()),
            checkpoints: crate::SessionCheckpointStore::new(&checkpoint_path).unwrap(),
            notifications,
            replication_status: Some(new_replication_status_handle()),
            access_control: RwLock::new(crate::AccessControlRuntime::default()),
            control_api_enabled: false,
            control_api_token: None,
            active_connections: std::sync::atomic::AtomicUsize::new(0),
            websocket_connections_accepted_total: std::sync::atomic::AtomicU64::new(0),
            websocket_connections_closed_total: std::sync::atomic::AtomicU64::new(0),
            mutations_accepted_total: std::sync::atomic::AtomicU64::new(0),
            external_changes_applied_total: std::sync::atomic::AtomicU64::new(0),
            replication_apply_success_total: std::sync::atomic::AtomicU64::new(0),
            replication_apply_failure_total: std::sync::atomic::AtomicU64::new(0),
            status_requests: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            trace_events: std::sync::Mutex::new(std::collections::VecDeque::new()),
        });
        let tables = PgTableMappings::new([PgTableMapping::new("issues", "issues")]);
        let change = PgOutputChange {
            relation: relation_model(),
            kind: PgOutputChangeKind::Update {
                old_row: None,
                new_row: PgTupleData {
                    values: vec![
                        PgTupleValue::Text("issue-1".to_string()),
                        PgTupleValue::Text("tenant-a".to_string()),
                        PgTupleValue::Text("2".to_string()),
                        PgTupleValue::Text("closed".to_string()),
                        PgTupleValue::UnchangedToast,
                    ],
                },
            },
        };

        let checkpoint = apply_pgoutput_change_and_persist(&state, &tables, change)
            .await
            .unwrap();
        assert_eq!(checkpoint, Some(Checkpoint(2)));

        let engine = state.engine.read().await;
        let record = engine.record("issues", "issue-1").unwrap();
        assert_eq!(record.version, 2);
        assert_eq!(record.data["status"], json!("closed"));
        assert_eq!(record.data["description"], json!("cached"));
        drop(engine);

        let log = state.event_log.lock().await;
        let events = log.load_all().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].change.after.as_ref().unwrap().version, 2);
    }

    #[test]
    fn progress_store_round_trips_lsn_and_checkpoint() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let progress_path = std::env::temp_dir().join(format!("sync-server-progress-{nonce}.json"));
        let store = ReplicationProgressStore::new(&progress_path).unwrap();
        store.put(Lsn::from(42u64), Some(Checkpoint(7))).unwrap();

        let reloaded = ReplicationProgressStore::new(&progress_path).unwrap();
        let snapshot = reloaded.snapshot().unwrap();
        assert_eq!(snapshot.last_lsn, "0/2A");
        assert_eq!(snapshot.last_checkpoint, Some(Checkpoint(7)));
        assert_eq!(reloaded.last_lsn().unwrap(), Some(Lsn::from(42u64)));
    }

    #[test]
    fn effective_start_lsn_prefers_stored_progress() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let progress_path = std::env::temp_dir().join(format!("sync-server-progress-{nonce}.json"));
        let store = ReplicationProgressStore::new(&progress_path).unwrap();
        store.put(Lsn::from(99u64), Some(Checkpoint(3))).unwrap();

        let effective = effective_start_lsn("0/10", &store).unwrap();
        assert_eq!(effective, Lsn::from(99u64));
    }

    #[test]
    fn next_backoff_delay_grows_and_caps() {
        assert_eq!(
            next_backoff_delay(250, 5_000, 1),
            Duration::from_millis(250)
        );
        assert_eq!(
            next_backoff_delay(250, 5_000, 2),
            Duration::from_millis(500)
        );
        assert_eq!(
            next_backoff_delay(250, 5_000, 6),
            Duration::from_millis(5_000)
        );
    }

    fn relation_model() -> PgOutputRelation {
        PgOutputRelation {
            id: 42,
            namespace: "public".to_string(),
            name: "issues".to_string(),
            replica_identity: 'd',
            columns: vec![
                PgOutputColumn {
                    name: "id".to_string(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: true,
                },
                PgOutputColumn {
                    name: "tenant_id".to_string(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: false,
                },
                PgOutputColumn {
                    name: "version".to_string(),
                    type_oid: 20,
                    type_modifier: -1,
                    is_key: false,
                },
                PgOutputColumn {
                    name: "status".to_string(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: false,
                },
                PgOutputColumn {
                    name: "description".to_string(),
                    type_oid: 25,
                    type_modifier: -1,
                    is_key: false,
                },
            ],
        }
    }
}
