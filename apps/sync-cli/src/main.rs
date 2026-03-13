use std::hint::black_box;
use std::time::Instant;

use clap::{Args, Parser, Subcommand};
use pg_cdc::{PgCdcEvent, PgCdcIngestor, PgCdcOperation};
use serde_json::json;
use sync_core::{Checkpoint, LocalReplica, Mutation, Record, ShapeSpec, SyncEngine};
use sync_log::{EventLog, JsonlFileEventLog, SqliteEventLog};
use sync_protocol::{ClientMessage, ServerMessage};
use tracing::info;

#[derive(Debug, Parser)]
#[command(author, version, about = "ShapeFlux demo CLI")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Demo,
    DemoLog,
    DemoCdc,
    Bench(BenchArgs),
}

#[derive(Debug, Args, Clone)]
struct BenchArgs {
    #[arg(long, default_value_t = 50_000)]
    records: usize,
    #[arg(long, default_value_t = 10_000)]
    changes: usize,
    #[arg(long, default_value_t = 5_000)]
    log_events: usize,
    #[arg(long, default_value_t = 5)]
    samples: usize,
    #[arg(long, default_value_t = 1)]
    warmup: usize,
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .without_time()
        .init();

    let cli = Cli::parse();

    match cli.command {
        Command::Demo => demo(),
        Command::DemoLog => demo_log(),
        Command::DemoCdc => demo_cdc(),
        Command::Bench(args) => bench(args),
    }
}

fn bench(args: BenchArgs) {
    assert!(args.records > 0, "--records must be greater than zero");
    assert!(args.changes > 0, "--changes must be greater than zero");
    assert!(
        args.log_events > 0,
        "--log-events must be greater than zero"
    );
    assert!(args.samples > 0, "--samples must be greater than zero");

    let snapshot = benchmark_snapshot_subscribe(&args);
    let mutation = benchmark_mutation_apply(&args);
    let delta = benchmark_delta_since(&args);
    let replica = benchmark_replica_apply(&args);
    let log_append = benchmark_jsonl_append(&args);
    let log_load = benchmark_jsonl_load(&args);
    let sqlite_append = benchmark_sqlite_append(&args);
    let sqlite_load = benchmark_sqlite_load(&args);

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "benchmark": "ShapeFlux sync-cli bench",
            "profile_hint": "run with --release for meaningful numbers",
            "parameters": {
                "records": args.records,
                "changes": args.changes,
                "log_events": args.log_events,
                "samples": args.samples,
                "warmup": args.warmup,
            },
            "results": {
                "snapshot_subscribe": snapshot,
                "mutation_apply": mutation,
                "delta_since": delta,
                "replica_apply": replica,
                "jsonl_append": log_append,
                "jsonl_load_from_midpoint": log_load,
                "sqlite_append": sqlite_append,
                "sqlite_load_from_midpoint": sqlite_load,
            }
        }))
        .expect("json serialization should succeed")
    );
}

fn demo() {
    let mut engine = seeded_engine();
    let shape = open_shape();

    let hello = ClientMessage::Hello {
        client_id: "demo-client".to_string(),
    };
    let hello_ack = ServerMessage::HelloAck {
        protocol_version: 1,
    };
    info!(?hello, ?hello_ack, "protocol handshake");

    let snapshot = engine
        .subscribe(shape.clone())
        .expect("snapshot should build");
    let subscribe = ClientMessage::Subscribe {
        shape: shape.clone(),
        resume_from: None,
    };
    let snapshot_msg = ServerMessage::Snapshot(snapshot.clone());
    info!(?subscribe, ?snapshot_msg, "snapshot delivered");

    let mut replica = LocalReplica::default();
    replica
        .apply_snapshot(&shape.table, snapshot.checkpoint, &snapshot.records)
        .expect("snapshot should apply");

    let mutation = Mutation::put(
        "issues",
        "issue-2",
        "tenant-a",
        json!({"title": "Second", "status": "open", "priority": "medium"}),
    )
    .with_expected_version(1);
    let outcome = engine
        .apply_mutation(mutation.clone())
        .expect("mutation should succeed");
    let mutation_msg = ClientMessage::Mutate(mutation);
    let accepted = ServerMessage::MutationAccepted {
        checkpoint: outcome.checkpoint,
    };
    info!(?mutation_msg, ?accepted, "mutation accepted");

    let delta = engine
        .delta_since(&shape, snapshot.checkpoint)
        .expect("delta should build");
    let delta_msg = ServerMessage::Delta(delta.clone());
    info!(?delta_msg, "delta delivered");
    replica.apply_delta(delta.to, &delta.operations);

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "shape": shape,
            "snapshot_checkpoint": snapshot.checkpoint,
            "final_checkpoint": delta.to,
            "replica_records": replica.table_records("issues"),
        }))
        .expect("json serialization should succeed")
    );
}

fn demo_log() {
    let mut engine = seeded_engine();
    engine
        .apply_mutation(
            Mutation::put(
                "issues",
                "issue-2",
                "tenant-a",
                json!({"title": "Second", "status": "open", "priority": "medium"}),
            )
            .with_expected_version(1),
        )
        .expect("mutation should succeed");

    let log_path = std::env::current_dir()
        .expect("cwd should exist")
        .join("target")
        .join("demo-events.jsonl");
    if log_path.exists() {
        std::fs::remove_file(&log_path).expect("existing demo log should be removable");
    }

    let mut log = JsonlFileEventLog::new(&log_path).expect("file log should initialize");
    for envelope in engine.changes_since(Checkpoint::ZERO) {
        log.append(&envelope).expect("append should succeed");
    }

    let rebuilt = SyncEngine::from_changes(log.load_all().expect("load log should succeed"))
        .expect("rebuild from log should succeed");
    let snapshot = rebuilt
        .subscribe(open_shape())
        .expect("rebuilt engine should serve snapshot");

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "log_path": log.path(),
            "checkpoint": rebuilt.checkpoint(),
            "records": snapshot.records,
        }))
        .expect("json serialization should succeed")
    );
}

fn demo_cdc() {
    let mut engine = SyncEngine::new();
    let ingestor = PgCdcIngestor;

    let events = vec![
        PgCdcEvent {
            lsn: 100,
            tx_id: 10,
            table: "issues".to_string(),
            operation: PgCdcOperation::Insert {
                new: Record::new(
                    "issue-1",
                    "tenant-a",
                    1,
                    json!({"title": "Imported", "status": "open", "priority": "high"}),
                ),
            },
        },
        PgCdcEvent {
            lsn: 101,
            tx_id: 10,
            table: "issues".to_string(),
            operation: PgCdcOperation::Insert {
                new: Record::new(
                    "issue-2",
                    "tenant-a",
                    1,
                    json!({"title": "Closed", "status": "closed", "priority": "low"}),
                ),
            },
        },
        PgCdcEvent {
            lsn: 102,
            tx_id: 11,
            table: "issues".to_string(),
            operation: PgCdcOperation::Update {
                old: Some(Record::new(
                    "issue-2",
                    "tenant-a",
                    1,
                    json!({"title": "Closed", "status": "closed", "priority": "low"}),
                )),
                new: Record::new(
                    "issue-2",
                    "tenant-a",
                    2,
                    json!({"title": "Opened by CDC", "status": "open", "priority": "medium"}),
                ),
            },
        },
    ];

    let envelopes = ingestor
        .ingest_batch(&mut engine, events)
        .expect("cdc batch should ingest");
    let snapshot = engine
        .subscribe(open_shape())
        .expect("cdc snapshot should build");

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "checkpoint": engine.checkpoint(),
            "applied_events": envelopes,
            "records": snapshot.records,
        }))
        .expect("json serialization should succeed")
    );
}

fn benchmark_snapshot_subscribe(args: &BenchArgs) -> serde_json::Value {
    let shape = open_shape();
    let mut samples_ms = Vec::with_capacity(args.samples);
    let mut matched_records = 0usize;

    for iteration in 0..(args.samples + args.warmup) {
        let engine = generated_engine(args.records);
        let start = Instant::now();
        let snapshot = engine
            .subscribe(shape.clone())
            .expect("snapshot benchmark should succeed");
        let elapsed_ms = duration_ms(start.elapsed());
        black_box(snapshot.records.len());
        matched_records = snapshot.records.len();

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((args.records, "records_scanned_per_sec")),
        json!({
            "matched_records": matched_records,
        }),
    )
}

fn benchmark_mutation_apply(args: &BenchArgs) -> serde_json::Value {
    let mut samples_ms = Vec::with_capacity(args.samples);

    for iteration in 0..(args.samples + args.warmup) {
        let mut engine = SyncEngine::new();
        let start = Instant::now();

        for record_index in 0..args.changes {
            let mutation = Mutation::put(
                "issues",
                issue_id(record_index),
                "tenant-a",
                issue_payload(record_index, "open"),
            );
            let outcome = engine
                .apply_mutation(mutation)
                .expect("mutation benchmark should succeed");
            black_box(outcome.checkpoint);
        }

        let elapsed_ms = duration_ms(start.elapsed());
        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((args.changes, "mutations_per_sec")),
        json!({
            "final_checkpoint": args.changes,
        }),
    )
}

fn benchmark_delta_since(args: &BenchArgs) -> serde_json::Value {
    let shape = open_shape();
    let mut samples_ms = Vec::with_capacity(args.samples);
    let mut operation_count = 0usize;

    for iteration in 0..(args.samples + args.warmup) {
        let mut engine = generated_engine(args.records);
        let checkpoint = engine.checkpoint();
        apply_updates_for_delta(&mut engine, args.records, args.changes);

        let start = Instant::now();
        let delta = engine
            .delta_since(&shape, checkpoint)
            .expect("delta benchmark should succeed");
        let elapsed_ms = duration_ms(start.elapsed());
        black_box(delta.operations.len());
        operation_count = delta.operations.len();

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((operation_count.max(1), "delta_operations_per_sec")),
        json!({
            "operations": operation_count,
        }),
    )
}

fn benchmark_replica_apply(args: &BenchArgs) -> serde_json::Value {
    let shape = open_shape();
    let mut samples_ms = Vec::with_capacity(args.samples);
    let mut operation_count = 0usize;

    for iteration in 0..(args.samples + args.warmup) {
        let mut engine = generated_engine(args.records);
        let snapshot = engine
            .subscribe(shape.clone())
            .expect("replica benchmark snapshot should succeed");
        apply_updates_for_delta(&mut engine, args.records, args.changes);
        let delta = engine
            .delta_since(&shape, snapshot.checkpoint)
            .expect("replica benchmark delta should succeed");
        let mut replica = LocalReplica::default();
        replica
            .apply_snapshot(&shape.table, snapshot.checkpoint, &snapshot.records)
            .expect("replica snapshot should apply");

        let start = Instant::now();
        replica.apply_delta(delta.to, &delta.operations);
        let elapsed_ms = duration_ms(start.elapsed());
        operation_count = delta.operations.len();
        black_box(replica.applied_checkpoint());

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((operation_count.max(1), "replica_operations_per_sec")),
        json!({
            "operations": operation_count,
        }),
    )
}

fn benchmark_jsonl_append(args: &BenchArgs) -> serde_json::Value {
    let envelopes = generated_envelopes(args.log_events);
    let mut samples_ms = Vec::with_capacity(args.samples);

    for iteration in 0..(args.samples + args.warmup) {
        let log_path = bench_log_path(&format!("append-{iteration}"));
        if log_path.exists() {
            std::fs::remove_file(&log_path).expect("stale log file should be removable");
        }

        let mut log = JsonlFileEventLog::new(&log_path).expect("file log should initialize");
        let start = Instant::now();
        for envelope in &envelopes {
            log.append(envelope)
                .expect("append benchmark should succeed");
        }
        let elapsed_ms = duration_ms(start.elapsed());
        black_box(log.head().expect("head should load"));

        if log_path.exists() {
            std::fs::remove_file(&log_path).expect("benchmark log should be removable");
        }

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((args.log_events, "jsonl_appends_per_sec")),
        json!({
            "events": args.log_events,
        }),
    )
}

fn benchmark_jsonl_load(args: &BenchArgs) -> serde_json::Value {
    let envelopes = generated_envelopes(args.log_events);
    let mut samples_ms = Vec::with_capacity(args.samples);
    let mut returned_events = 0usize;
    let from_checkpoint = Checkpoint((args.log_events / 2) as u64);

    for iteration in 0..(args.samples + args.warmup) {
        let log_path = bench_log_path(&format!("load-{iteration}"));
        if log_path.exists() {
            std::fs::remove_file(&log_path).expect("stale log file should be removable");
        }

        let mut log = JsonlFileEventLog::new(&log_path).expect("file log should initialize");
        for envelope in &envelopes {
            log.append(envelope).expect("setup append should succeed");
        }

        let start = Instant::now();
        let events = log
            .load_from(from_checkpoint)
            .expect("load benchmark should succeed");
        let elapsed_ms = duration_ms(start.elapsed());
        returned_events = events.len();
        black_box(events.len());

        if log_path.exists() {
            std::fs::remove_file(&log_path).expect("benchmark log should be removable");
        }

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((args.log_events, "jsonl_events_scanned_per_sec")),
        json!({
            "from_checkpoint": from_checkpoint.0,
            "returned_events": returned_events,
        }),
    )
}

fn benchmark_sqlite_append(args: &BenchArgs) -> serde_json::Value {
    let envelopes = generated_envelopes(args.log_events);
    let mut samples_ms = Vec::with_capacity(args.samples);

    for iteration in 0..(args.samples + args.warmup) {
        let log_path = bench_sqlite_path(&format!("append-{iteration}"));
        cleanup_sqlite_bench_files(&log_path);

        let mut log = SqliteEventLog::new(&log_path).expect("sqlite log should initialize");
        let start = Instant::now();
        for envelope in &envelopes {
            log.append(envelope)
                .expect("sqlite append benchmark should succeed");
        }
        let elapsed_ms = duration_ms(start.elapsed());
        black_box(log.head().expect("sqlite head should load"));
        drop(log);

        cleanup_sqlite_bench_files(&log_path);

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((args.log_events, "sqlite_appends_per_sec")),
        json!({
            "events": args.log_events,
        }),
    )
}

fn benchmark_sqlite_load(args: &BenchArgs) -> serde_json::Value {
    let envelopes = generated_envelopes(args.log_events);
    let mut samples_ms = Vec::with_capacity(args.samples);
    let mut returned_events = 0usize;
    let from_checkpoint = Checkpoint((args.log_events / 2) as u64);

    for iteration in 0..(args.samples + args.warmup) {
        let log_path = bench_sqlite_path(&format!("load-{iteration}"));
        cleanup_sqlite_bench_files(&log_path);

        let mut log = SqliteEventLog::new(&log_path).expect("sqlite log should initialize");
        for envelope in &envelopes {
            log.append(envelope)
                .expect("sqlite setup append should succeed");
        }

        let start = Instant::now();
        let events = log
            .load_from(from_checkpoint)
            .expect("sqlite load benchmark should succeed");
        let elapsed_ms = duration_ms(start.elapsed());
        returned_events = events.len();
        black_box(events.len());
        drop(log);

        cleanup_sqlite_bench_files(&log_path);

        if iteration >= args.warmup {
            samples_ms.push(elapsed_ms);
        }
    }

    summarize_benchmark(
        &samples_ms,
        args.samples,
        Some((args.log_events, "sqlite_events_scanned_per_sec")),
        json!({
            "from_checkpoint": from_checkpoint.0,
            "returned_events": returned_events,
        }),
    )
}
fn summarize_benchmark(
    samples_ms: &[f64],
    sample_count: usize,
    throughput: Option<(usize, &str)>,
    extra: serde_json::Value,
) -> serde_json::Value {
    let total_ms: f64 = samples_ms.iter().sum();
    let avg_ms = total_ms / sample_count as f64;
    let min_ms = samples_ms.iter().copied().fold(f64::INFINITY, f64::min);
    let max_ms = samples_ms.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let mut object = serde_json::Map::new();
    object.insert("samples_ms".to_string(), json!(samples_ms));
    object.insert("avg_ms".to_string(), json!(avg_ms));
    object.insert("min_ms".to_string(), json!(min_ms));
    object.insert("max_ms".to_string(), json!(max_ms));
    if let Some((units, label)) = throughput {
        let ops_per_sec = units as f64 / (avg_ms / 1_000.0);
        object.insert(label.to_string(), json!(ops_per_sec));
    }
    if let Some(extra_object) = extra.as_object() {
        for (key, value) in extra_object {
            object.insert(key.clone(), value.clone());
        }
    }
    serde_json::Value::Object(object)
}

fn seeded_engine() -> SyncEngine {
    let mut engine = SyncEngine::new();

    engine.seed_record(
        "issues",
        Record::new(
            "issue-1",
            "tenant-a",
            1,
            json!({"title": "First", "status": "open", "priority": "high"}),
        ),
    );
    engine.seed_record(
        "issues",
        Record::new(
            "issue-2",
            "tenant-a",
            1,
            json!({"title": "Second", "status": "closed", "priority": "low"}),
        ),
    );
    engine.seed_record(
        "issues",
        Record::new(
            "issue-3",
            "tenant-b",
            1,
            json!({"title": "Foreign", "status": "open", "priority": "low"}),
        ),
    );

    engine
}

fn generated_engine(records: usize) -> SyncEngine {
    let mut engine = SyncEngine::new();

    for record_index in 0..records {
        let tenant_id = if record_index % 2 == 0 {
            "tenant-a"
        } else {
            "tenant-b"
        };
        let status = if record_index % 4 < 2 {
            "open"
        } else {
            "closed"
        };
        engine.seed_record(
            "issues",
            Record::new(
                issue_id(record_index),
                tenant_id,
                1,
                issue_payload(record_index, status),
            ),
        );
    }

    engine
}

fn apply_updates_for_delta(engine: &mut SyncEngine, records: usize, changes: usize) {
    for change_index in 0..changes {
        let record_index = ((change_index % records.max(1)) / 2) * 2;
        let record_id = issue_id(record_index);
        let current = engine
            .record("issues", &record_id)
            .expect("seeded record should exist");
        let next_status = if change_index % 2 == 0 {
            "open"
        } else {
            "closed"
        };
        let mutation = Mutation::put(
            "issues",
            record_id,
            "tenant-a",
            issue_payload(change_index, next_status),
        )
        .with_expected_version(current.version);
        let outcome = engine
            .apply_mutation(mutation)
            .expect("delta setup mutation should succeed");
        black_box(outcome.checkpoint);
    }
}

fn generated_envelopes(event_count: usize) -> Vec<sync_core::ChangeEnvelope> {
    let mut engine = SyncEngine::new();
    for record_index in 0..event_count {
        let mutation = Mutation::put(
            "issues",
            issue_id(record_index),
            "tenant-a",
            issue_payload(
                record_index,
                if record_index % 2 == 0 {
                    "open"
                } else {
                    "closed"
                },
            ),
        );
        engine
            .apply_mutation(mutation)
            .expect("log setup mutation should succeed");
    }
    engine.changes_since(Checkpoint::ZERO)
}

fn open_shape() -> ShapeSpec {
    ShapeSpec::new("tenant-a-open-issues", "issues")
        .with_tenant("tenant-a")
        .with_equals("status", json!("open"))
}

fn issue_id(record_index: usize) -> String {
    format!("issue-{record_index:08}")
}

fn issue_payload(record_index: usize, status: &str) -> serde_json::Value {
    json!({
        "title": format!("Issue {record_index}"),
        "status": status,
        "priority": if record_index.is_multiple_of(3) { "high" } else { "medium" },
    })
}

fn cleanup_sqlite_bench_files(path: &std::path::Path) {
    let candidates = [
        path.to_path_buf(),
        std::path::PathBuf::from(format!("{}-wal", path.display())),
        std::path::PathBuf::from(format!("{}-shm", path.display())),
    ];

    for candidate in candidates {
        if candidate.exists() {
            std::fs::remove_file(candidate).expect("sqlite benchmark artifact should be removable");
        }
    }
}
fn bench_sqlite_path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("shapeflux-bench-{name}.db"))
}
fn bench_log_path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("shapeflux-bench-{name}.jsonl"))
}

fn duration_ms(duration: std::time::Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}
