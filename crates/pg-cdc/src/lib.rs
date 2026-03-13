use std::io::{BufRead, BufReader, Read};

use serde::{Deserialize, Serialize};
use sync_core::{ChangeEnvelope, Record, RecordChange, SyncEngine, SyncError};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgCdcEvent {
    pub lsn: u64,
    pub tx_id: u64,
    pub table: String,
    pub operation: PgCdcOperation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgCdcOperation {
    Insert { new: Record },
    Update { old: Option<Record>, new: Record },
    Delete { old: Record },
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PgCdcIngestor;

impl PgCdcIngestor {
    pub fn map_event(&self, event: &PgCdcEvent) -> RecordChange {
        match &event.operation {
            PgCdcOperation::Insert { new } => RecordChange {
                table: event.table.clone(),
                before: None,
                after: Some(new.clone()),
            },
            PgCdcOperation::Update { old, new } => RecordChange {
                table: event.table.clone(),
                before: old.clone(),
                after: Some(new.clone()),
            },
            PgCdcOperation::Delete { old } => RecordChange {
                table: event.table.clone(),
                before: Some(old.clone()),
                after: None,
            },
        }
    }

    pub fn ingest(
        &self,
        engine: &mut SyncEngine,
        event: PgCdcEvent,
    ) -> Result<ChangeEnvelope, SyncError> {
        let change = self.map_event(&event);
        let checkpoint = engine.import_change(change.clone());
        Ok(ChangeEnvelope { checkpoint, change })
    }

    pub fn ingest_batch(
        &self,
        engine: &mut SyncEngine,
        events: impl IntoIterator<Item = PgCdcEvent>,
    ) -> Result<Vec<ChangeEnvelope>, SyncError> {
        let mut applied = Vec::new();
        for event in events {
            applied.push(self.ingest(engine, event)?);
        }
        Ok(applied)
    }
}

#[derive(Debug, Error)]
pub enum PgCdcError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Serde(#[from] serde_json::Error),
}

pub fn parse_jsonl(reader: impl Read) -> Result<Vec<PgCdcEvent>, PgCdcError> {
    let reader = BufReader::new(reader);
    let mut events = Vec::new();

    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        events.push(serde_json::from_str(&line)?);
    }

    Ok(events)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sync_core::{ShapeSpec, SyncEngine};

    use super::*;

    #[test]
    fn update_event_maps_to_record_change() {
        let event = PgCdcEvent {
            lsn: 10,
            tx_id: 7,
            table: "issues".to_string(),
            operation: PgCdcOperation::Update {
                old: Some(Record::new(
                    "issue-1",
                    "tenant-a",
                    1,
                    json!({"status": "closed"}),
                )),
                new: Record::new("issue-1", "tenant-a", 2, json!({"status": "open"})),
            },
        };

        let change = PgCdcIngestor.map_event(&event);
        assert_eq!(change.table, "issues");
        assert_eq!(change.before.unwrap().version, 1);
        assert_eq!(change.after.unwrap().version, 2);
    }

    #[test]
    fn ingested_events_become_visible_to_subscriptions() {
        let mut engine = SyncEngine::new();
        let events = vec![PgCdcEvent {
            lsn: 1,
            tx_id: 1,
            table: "issues".to_string(),
            operation: PgCdcOperation::Insert {
                new: Record::new(
                    "issue-1",
                    "tenant-a",
                    1,
                    json!({"status": "open", "title": "Imported"}),
                ),
            },
        }];

        PgCdcIngestor
            .ingest_batch(&mut engine, events)
            .expect("cdc ingest should succeed");

        let snapshot = engine
            .subscribe(
                ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("open")),
            )
            .unwrap();
        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(snapshot.records[0].id, "issue-1");
    }

    #[test]
    fn jsonl_parser_reads_multiple_events() {
        let payload = [
            serde_json::to_string(&PgCdcEvent {
                lsn: 1,
                tx_id: 1,
                table: "issues".to_string(),
                operation: PgCdcOperation::Insert {
                    new: Record::new("issue-1", "tenant-a", 1, json!({"status": "open"})),
                },
            })
            .unwrap(),
            serde_json::to_string(&PgCdcEvent {
                lsn: 2,
                tx_id: 1,
                table: "issues".to_string(),
                operation: PgCdcOperation::Delete {
                    old: Record::new("issue-1", "tenant-a", 1, json!({"status": "open"})),
                },
            })
            .unwrap(),
        ]
        .join("\n");

        let parsed = parse_jsonl(payload.as_bytes()).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[1].lsn, 2);
    }
}
