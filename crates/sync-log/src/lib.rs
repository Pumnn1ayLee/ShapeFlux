use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};
use sync_core::{ChangeEnvelope, Checkpoint};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum EventLogError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Serde(#[from] serde_json::Error),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("checkpoint order must be strictly increasing: last {last}, next {next}")]
    NonMonotonicCheckpoint { last: u64, next: u64 },
    #[error("checkpoint `{checkpoint}` exceeds sqlite integer range")]
    CheckpointOutOfRange { checkpoint: u64 },
}

pub trait EventLog {
    fn append(&mut self, envelope: &ChangeEnvelope) -> Result<(), EventLogError>;
    fn load_from(&self, from: Checkpoint) -> Result<Vec<ChangeEnvelope>, EventLogError>;

    fn load_all(&self) -> Result<Vec<ChangeEnvelope>, EventLogError> {
        self.load_from(Checkpoint::ZERO)
    }

    fn head(&self) -> Result<Checkpoint, EventLogError> {
        Ok(self
            .load_all()?
            .last()
            .map(|event| event.checkpoint)
            .unwrap_or(Checkpoint::ZERO))
    }
}

#[derive(Debug, Default, Clone)]
pub struct InMemoryEventLog {
    events: Vec<ChangeEnvelope>,
}

impl InMemoryEventLog {
    pub fn events(&self) -> &[ChangeEnvelope] {
        &self.events
    }
}

impl EventLog for InMemoryEventLog {
    fn append(&mut self, envelope: &ChangeEnvelope) -> Result<(), EventLogError> {
        let last = self
            .events
            .last()
            .map(|event| event.checkpoint)
            .unwrap_or(Checkpoint::ZERO);
        if envelope.checkpoint <= last {
            return Err(EventLogError::NonMonotonicCheckpoint {
                last: last.0,
                next: envelope.checkpoint.0,
            });
        }

        self.events.push(envelope.clone());
        Ok(())
    }

    fn load_from(&self, from: Checkpoint) -> Result<Vec<ChangeEnvelope>, EventLogError> {
        Ok(self
            .events
            .iter()
            .filter(|event| event.checkpoint > from)
            .cloned()
            .collect())
    }
}

#[derive(Debug)]
pub struct JsonlFileEventLog {
    path: PathBuf,
    last_checkpoint: Checkpoint,
    append_file: File,
}

impl JsonlFileEventLog {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, EventLogError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if !path.exists() {
            File::create(&path)?;
        }

        let last_checkpoint = Self::read_last_checkpoint(&path)?;
        let append_file = OpenOptions::new().append(true).create(true).open(&path)?;

        Ok(Self {
            path,
            last_checkpoint,
            append_file,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn read_last_checkpoint(path: &Path) -> Result<Checkpoint, EventLogError> {
        let file = File::open(path)?;
        let reader = BufReader::new(file);
        let mut last_checkpoint = Checkpoint::ZERO;

        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }

            let event: ChangeEnvelope = serde_json::from_str(&line)?;
            last_checkpoint = event.checkpoint;
        }

        Ok(last_checkpoint)
    }
}

impl EventLog for JsonlFileEventLog {
    fn append(&mut self, envelope: &ChangeEnvelope) -> Result<(), EventLogError> {
        if envelope.checkpoint <= self.last_checkpoint {
            return Err(EventLogError::NonMonotonicCheckpoint {
                last: self.last_checkpoint.0,
                next: envelope.checkpoint.0,
            });
        }

        serde_json::to_writer(&mut self.append_file, envelope)?;
        self.append_file.write_all(b"\n")?;
        self.append_file.flush()?;
        self.last_checkpoint = envelope.checkpoint;
        Ok(())
    }

    fn load_from(&self, from: Checkpoint) -> Result<Vec<ChangeEnvelope>, EventLogError> {
        let file = File::open(&self.path)?;
        let reader = BufReader::new(file);
        let mut events = Vec::new();

        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }

            let event: ChangeEnvelope = serde_json::from_str(&line)?;
            if event.checkpoint > from {
                events.push(event);
            }
        }

        Ok(events)
    }

    fn head(&self) -> Result<Checkpoint, EventLogError> {
        Ok(self.last_checkpoint)
    }
}

#[derive(Debug)]
pub struct SqliteEventLog {
    path: PathBuf,
    last_checkpoint: Checkpoint,
    connection: Connection,
}

impl SqliteEventLog {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, EventLogError> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let connection = Connection::open(&path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA temp_store = MEMORY;
            CREATE TABLE IF NOT EXISTS change_events (
                checkpoint INTEGER PRIMARY KEY,
                payload TEXT NOT NULL
            ) WITHOUT ROWID;
            ",
        )?;

        let last_checkpoint = connection
            .query_row(
                "SELECT checkpoint FROM change_events ORDER BY checkpoint DESC LIMIT 1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .map(checkpoint_from_i64)
            .transpose()?
            .unwrap_or(Checkpoint::ZERO);

        Ok(Self {
            path,
            last_checkpoint,
            connection,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl EventLog for SqliteEventLog {
    fn append(&mut self, envelope: &ChangeEnvelope) -> Result<(), EventLogError> {
        if envelope.checkpoint <= self.last_checkpoint {
            return Err(EventLogError::NonMonotonicCheckpoint {
                last: self.last_checkpoint.0,
                next: envelope.checkpoint.0,
            });
        }

        let payload = serde_json::to_string(envelope)?;
        self.connection.execute(
            "INSERT INTO change_events (checkpoint, payload) VALUES (?1, ?2)",
            params![checkpoint_to_i64(envelope.checkpoint)?, payload],
        )?;
        self.last_checkpoint = envelope.checkpoint;
        Ok(())
    }

    fn load_from(&self, from: Checkpoint) -> Result<Vec<ChangeEnvelope>, EventLogError> {
        let mut statement = self.connection.prepare(
            "SELECT payload FROM change_events WHERE checkpoint > ?1 ORDER BY checkpoint ASC",
        )?;
        let mut rows = statement.query(params![checkpoint_to_i64(from)?])?;
        let mut events = Vec::new();

        while let Some(row) = rows.next()? {
            let payload: String = row.get(0)?;
            events.push(serde_json::from_str(&payload)?);
        }

        Ok(events)
    }

    fn head(&self) -> Result<Checkpoint, EventLogError> {
        Ok(self.last_checkpoint)
    }
}

#[derive(Debug)]
pub enum DurableEventLog {
    Jsonl(JsonlFileEventLog),
    Sqlite(SqliteEventLog),
}

impl DurableEventLog {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, EventLogError> {
        let path = path.into();
        if sqlite_extension(&path) {
            Ok(Self::Sqlite(SqliteEventLog::new(path)?))
        } else {
            Ok(Self::Jsonl(JsonlFileEventLog::new(path)?))
        }
    }

    pub fn path(&self) -> &Path {
        match self {
            Self::Jsonl(log) => log.path(),
            Self::Sqlite(log) => log.path(),
        }
    }

    pub fn backend_name(&self) -> &'static str {
        match self {
            Self::Jsonl(_) => "jsonl",
            Self::Sqlite(_) => "sqlite",
        }
    }
}

impl EventLog for DurableEventLog {
    fn append(&mut self, envelope: &ChangeEnvelope) -> Result<(), EventLogError> {
        match self {
            Self::Jsonl(log) => log.append(envelope),
            Self::Sqlite(log) => log.append(envelope),
        }
    }

    fn load_from(&self, from: Checkpoint) -> Result<Vec<ChangeEnvelope>, EventLogError> {
        match self {
            Self::Jsonl(log) => log.load_from(from),
            Self::Sqlite(log) => log.load_from(from),
        }
    }

    fn head(&self) -> Result<Checkpoint, EventLogError> {
        match self {
            Self::Jsonl(log) => log.head(),
            Self::Sqlite(log) => log.head(),
        }
    }
}

fn sqlite_extension(path: &Path) -> bool {
    matches!(
        path.extension().and_then(|extension| extension.to_str()),
        Some("db" | "sqlite" | "sqlite3")
    )
}

fn checkpoint_to_i64(checkpoint: Checkpoint) -> Result<i64, EventLogError> {
    i64::try_from(checkpoint.0).map_err(|_| EventLogError::CheckpointOutOfRange {
        checkpoint: checkpoint.0,
    })
}

fn checkpoint_from_i64(value: i64) -> Result<Checkpoint, EventLogError> {
    u64::try_from(value)
        .map(Checkpoint)
        .map_err(|_| EventLogError::CheckpointOutOfRange {
            checkpoint: value.unsigned_abs(),
        })
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use serde_json::json;
    use sync_core::{Record, RecordChange};

    use super::*;

    fn cleanup_sqlite_files(path: &Path) {
        let candidates = [
            path.to_path_buf(),
            PathBuf::from(format!("{}-wal", path.display())),
            PathBuf::from(format!("{}-shm", path.display())),
        ];

        for candidate in candidates {
            if candidate.exists() {
                std::fs::remove_file(candidate).unwrap();
            }
        }
    }

    fn sample_event(checkpoint: u64) -> ChangeEnvelope {
        ChangeEnvelope {
            checkpoint: Checkpoint(checkpoint),
            change: RecordChange {
                table: "issues".to_string(),
                before: None,
                after: Some(Record::new(
                    format!("issue-{checkpoint}"),
                    "tenant-a",
                    checkpoint,
                    json!({"status": "open"}),
                )),
            },
        }
    }

    #[test]
    fn in_memory_log_enforces_monotonic_checkpoints() {
        let mut log = InMemoryEventLog::default();
        log.append(&sample_event(1)).unwrap();

        let error = log.append(&sample_event(1)).unwrap_err();
        assert!(matches!(
            error,
            EventLogError::NonMonotonicCheckpoint { last: 1, next: 1 }
        ));
    }

    #[test]
    fn jsonl_log_round_trips_events() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("shapeflux-log-{nonce}.jsonl"));

        let mut log = JsonlFileEventLog::new(&path).unwrap();
        log.append(&sample_event(1)).unwrap();
        log.append(&sample_event(2)).unwrap();

        let loaded = log.load_all().unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[1].checkpoint, Checkpoint(2));
        assert_eq!(log.head().unwrap(), Checkpoint(2));

        drop(log);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn jsonl_log_reopens_with_cached_head() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("shapeflux-log-reopen-{nonce}.jsonl"));

        {
            let mut log = JsonlFileEventLog::new(&path).unwrap();
            log.append(&sample_event(1)).unwrap();
            log.append(&sample_event(2)).unwrap();
        }

        let mut reopened = JsonlFileEventLog::new(&path).unwrap();
        assert_eq!(reopened.head().unwrap(), Checkpoint(2));
        reopened.append(&sample_event(3)).unwrap();
        assert_eq!(reopened.head().unwrap(), Checkpoint(3));

        let loaded = reopened.load_all().unwrap();
        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded[2].checkpoint, Checkpoint(3));

        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn sqlite_log_round_trips_events() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("shapeflux-log-{nonce}.db"));

        let mut log = SqliteEventLog::new(&path).unwrap();
        log.append(&sample_event(1)).unwrap();
        log.append(&sample_event(2)).unwrap();

        let loaded = log.load_all().unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[1].checkpoint, Checkpoint(2));
        assert_eq!(log.head().unwrap(), Checkpoint(2));

        drop(log);
        cleanup_sqlite_files(&path);
    }

    #[test]
    fn durable_event_log_selects_backend_by_extension() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let jsonl_path = std::env::temp_dir().join(format!("shapeflux-log-{nonce}.jsonl"));
        let sqlite_path = std::env::temp_dir().join(format!("shapeflux-log-{nonce}.db"));

        let jsonl = DurableEventLog::open(&jsonl_path).unwrap();
        let sqlite = DurableEventLog::open(&sqlite_path).unwrap();

        assert_eq!(jsonl.backend_name(), "jsonl");
        assert_eq!(sqlite.backend_name(), "sqlite");

        drop(jsonl);
        drop(sqlite);
        std::fs::remove_file(jsonl_path).unwrap();
        cleanup_sqlite_files(&sqlite_path);
    }
}
