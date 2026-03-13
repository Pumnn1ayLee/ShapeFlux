use std::path::PathBuf;

use clap::Parser;
use pg_replication::{PgControlPlaneConfig, PgReplicationConfig, PgTableMapping};
use sync_server::{SyncServerConfig, SyncServerReplicationConfig, spawn_server};

#[derive(Debug, Parser)]
#[command(
    name = "sflux",
    author,
    version = env!("CARGO_PKG_VERSION"),
    about = "ShapeFlux server (sflux launcher)"
)]
struct Cli {
    #[arg(
        short = 'l',
        long = "sflux-listen",
        visible_aliases = ["listen", "addr"],
        default_value = "127.0.0.1:7000"
    )]
    listen: String,
    #[arg(
        short = 's',
        long = "sflux-status-listen",
        visible_aliases = ["status-listen", "status"]
    )]
    status_listen: Option<String>,
    #[arg(
        short = 'c',
        long = "sflux-control-api",
        visible_aliases = ["control-api", "control"]
    )]
    control_api: bool,
    #[arg(
        short = 't',
        long = "sflux-control-token",
        visible_aliases = ["control-token", "token"]
    )]
    control_token: Option<String>,
    #[arg(
        short = 'e',
        long = "sflux-event-log",
        visible_aliases = ["event-log", "log"],
        default_value = "./target/sync-server-events.jsonl"
    )]
    event_log: PathBuf,
    #[arg(
        short = 'k',
        long = "sflux-checkpoints",
        visible_aliases = ["checkpoints", "checkpoint-store"],
        default_value = "./target/sync-server-checkpoints.json"
    )]
    checkpoints: PathBuf,
    #[arg(
        short = 'a',
        long = "sflux-access-control",
        visible_aliases = ["access-control", "acl"]
    )]
    access_control: Option<PathBuf>,
    #[arg(
        short = 'd',
        long = "sflux-demo-data",
        visible_aliases = ["demo-data", "demo"]
    )]
    demo_data: bool,
    #[arg(
        short = 'r',
        long = "sflux-pg-replication",
        visible_aliases = ["pg-replication", "replication"]
    )]
    pg_replication: bool,
    #[arg(
        long = "sflux-pg-ensure-control-plane",
        visible_aliases = ["pg-ensure-control-plane", "ensure-control-plane"]
    )]
    pg_ensure_control_plane: bool,
    #[arg(
        long = "sflux-pg-host",
        visible_aliases = ["pg-host", "host"],
        default_value = "127.0.0.1"
    )]
    pg_host: String,
    #[arg(
        long = "sflux-pg-port",
        visible_aliases = ["pg-port", "port"],
        default_value_t = 5432
    )]
    pg_port: u16,
    #[arg(
        long = "sflux-pg-user",
        visible_aliases = ["pg-user", "user"],
        default_value = "postgres"
    )]
    pg_user: String,
    #[arg(
        long = "sflux-pg-password",
        visible_aliases = ["pg-password", "password"],
        default_value = "postgres"
    )]
    pg_password: String,
    #[arg(
        long = "sflux-pg-database",
        visible_aliases = ["pg-database", "database"],
        default_value = "postgres"
    )]
    pg_database: String,
    #[arg(
        long = "sflux-pg-slot",
        visible_aliases = ["pg-slot", "slot"],
        default_value = "sync_kernel_slot"
    )]
    pg_slot: String,
    #[arg(
        long = "sflux-pg-publication",
        visible_aliases = ["pg-publication", "publication"],
        default_value = "sync_kernel_pub"
    )]
    pg_publication: String,
    #[arg(
        long = "sflux-pg-start-lsn",
        visible_aliases = ["pg-start-lsn", "start-lsn"],
        default_value = "0/0"
    )]
    pg_start_lsn: String,
    #[arg(
        long = "sflux-pg-message-prefix",
        visible_aliases = ["pg-message-prefix", "message-prefix"],
        default_value = "sync_kernel"
    )]
    pg_message_prefix: String,
    #[arg(
        long = "sflux-pg-progress",
        visible_aliases = ["pg-progress", "progress"]
    )]
    pg_progress: Option<PathBuf>,
    #[arg(
        long = "sflux-pg-reconnect-base-ms",
        visible_aliases = ["pg-reconnect-base-ms", "reconnect-base-ms"],
        default_value_t = 250
    )]
    pg_reconnect_base_ms: u64,
    #[arg(
        long = "sflux-pg-reconnect-max-ms",
        visible_aliases = ["pg-reconnect-max-ms", "reconnect-max-ms"],
        default_value_t = 5_000
    )]
    pg_reconnect_max_ms: u64,
    #[arg(
        long = "sflux-replication-table",
        visible_aliases = ["replication-table", "table"],
        value_name = "schema.table[=target]"
    )]
    replication_tables: Vec<String>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .without_time()
        .init();

    let cli = Cli::parse();
    let replication = build_replication_config(&cli);
    let server = spawn_server(SyncServerConfig {
        listen_addr: cli.listen,
        status_listen_addr: cli.status_listen,
        control_api_enabled: cli.control_api,
        control_api_token: cli.control_token,
        event_log_path: cli.event_log,
        checkpoint_store_path: cli.checkpoints,
        access_control_path: cli.access_control,
        seed_demo_data: cli.demo_data,
        replication,
    })
    .await
    .expect("ShapeFlux server should start");

    tracing::info!(addr = %server.local_addr(), "ShapeFlux server started");
    tokio::signal::ctrl_c()
        .await
        .expect("ctrl-c handler should initialize");
    server
        .shutdown()
        .await
        .expect("ShapeFlux server should stop");
}

fn build_replication_config(cli: &Cli) -> Option<SyncServerReplicationConfig> {
    if !cli.pg_replication {
        return None;
    }

    assert!(
        !cli.replication_tables.is_empty(),
        "at least one --sflux-replication-table (or --replication-table) schema.table[=target] is required when --sflux-pg-replication is enabled"
    );

    let stream = PgReplicationConfig {
        host: cli.pg_host.clone(),
        port: cli.pg_port,
        user: cli.pg_user.clone(),
        password: cli.pg_password.clone(),
        database: cli.pg_database.clone(),
        slot: cli.pg_slot.clone(),
        publication: cli.pg_publication.clone(),
        start_lsn: cli.pg_start_lsn.clone(),
        logical_message_prefix: cli.pg_message_prefix.clone(),
    };
    let tables = cli
        .replication_tables
        .iter()
        .map(|value| parse_table_mapping(value))
        .collect::<Vec<_>>();
    let mut config = SyncServerReplicationConfig::new(stream, tables);
    config = config.with_reconnect_backoff(cli.pg_reconnect_base_ms, cli.pg_reconnect_max_ms);

    if let Some(progress_path) = &cli.pg_progress {
        config = config.with_progress_store_path(progress_path.clone());
    }

    if cli.pg_ensure_control_plane {
        config = config.with_control_plane(PgControlPlaneConfig {
            connection_string: format!(
                "host={} port={} user={} password={} dbname={}",
                cli.pg_host, cli.pg_port, cli.pg_user, cli.pg_password, cli.pg_database,
            ),
            publication: cli.pg_publication.clone(),
            slot: cli.pg_slot.clone(),
        });
    }

    Some(config)
}

fn parse_table_mapping(value: &str) -> PgTableMapping {
    let (source, target) = value
        .split_once('=')
        .map_or((value, value), |(source, target)| (source, target));
    let (schema, source_table) = source
        .split_once('.')
        .map_or(("public", source), |(schema, table)| (schema, table));

    PgTableMapping::new(source_table, target).with_schema(schema)
}
