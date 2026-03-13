use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    ChangeEnvelope, Checkpoint, MaterializedOperation, Record, RecordChange, ShapeSpec, SyncError,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MutationKind {
    Put {
        table: String,
        record_id: String,
        tenant_id: String,
        data: Value,
    },
    Delete {
        table: String,
        record_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mutation {
    pub mutation_id: Uuid,
    pub expected_version: Option<u64>,
    pub kind: MutationKind,
}

impl Mutation {
    pub fn put(
        table: impl Into<String>,
        record_id: impl Into<String>,
        tenant_id: impl Into<String>,
        data: Value,
    ) -> Self {
        Self {
            mutation_id: Uuid::now_v7(),
            expected_version: None,
            kind: MutationKind::Put {
                table: table.into(),
                record_id: record_id.into(),
                tenant_id: tenant_id.into(),
                data,
            },
        }
    }

    pub fn delete(table: impl Into<String>, record_id: impl Into<String>) -> Self {
        Self {
            mutation_id: Uuid::now_v7(),
            expected_version: None,
            kind: MutationKind::Delete {
                table: table.into(),
                record_id: record_id.into(),
            },
        }
    }

    pub fn with_expected_version(mut self, expected_version: u64) -> Self {
        self.expected_version = Some(expected_version);
        self
    }

    pub fn table(&self) -> &str {
        match &self.kind {
            MutationKind::Put { table, .. } | MutationKind::Delete { table, .. } => table,
        }
    }

    pub fn record_id(&self) -> &str {
        match &self.kind {
            MutationKind::Put { record_id, .. } | MutationKind::Delete { record_id, .. } => {
                record_id
            }
        }
    }

    pub fn tenant_id(&self) -> Option<&str> {
        match &self.kind {
            MutationKind::Put { tenant_id, .. } => Some(tenant_id),
            MutationKind::Delete { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionSnapshot {
    pub shape: ShapeSpec,
    pub checkpoint: Checkpoint,
    pub records: Vec<Record>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaBatch {
    pub from: Checkpoint,
    pub to: Checkpoint,
    pub operations: Vec<MaterializedOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationOutcome {
    pub mutation_id: Uuid,
    pub checkpoint: Checkpoint,
    pub change: RecordChange,
    pub already_applied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedMutation {
    pub outcome: MutationOutcome,
}

#[derive(Debug, Default)]
pub struct SyncEngine {
    store: BTreeMap<String, BTreeMap<String, Record>>,
    change_log: Vec<ChangeEnvelope>,
    applied_mutations: BTreeMap<Uuid, MutationOutcome>,
    head: Checkpoint,
}

impl SyncEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn checkpoint(&self) -> Checkpoint {
        self.head
    }

    pub fn next_checkpoint(&self) -> Checkpoint {
        self.head.next()
    }

    pub fn changes_since(&self, from: Checkpoint) -> Vec<ChangeEnvelope> {
        self.change_log
            .iter()
            .filter(|entry| entry.checkpoint > from)
            .cloned()
            .collect()
    }

    pub fn last_change(&self) -> Option<ChangeEnvelope> {
        self.change_log.last().cloned()
    }

    pub fn record(&self, table: &str, record_id: &str) -> Option<Record> {
        self.store
            .get(table)
            .and_then(|records| records.get(record_id))
            .cloned()
    }

    pub fn seed_record(&mut self, table: impl Into<String>, record: Record) -> Checkpoint {
        let table = table.into();
        let change = RecordChange {
            before: self
                .store
                .get(&table)
                .and_then(|records| records.get(&record.id).cloned()),
            after: Some(record),
            table,
        };

        self.append_change(change)
    }

    pub fn import_change(&mut self, change: RecordChange) -> Checkpoint {
        self.append_change(change)
    }

    pub fn prepare_change(&self, change: RecordChange) -> ChangeEnvelope {
        ChangeEnvelope {
            checkpoint: self.next_checkpoint(),
            change,
        }
    }

    pub fn replay_change(&mut self, envelope: ChangeEnvelope) -> Result<(), SyncError> {
        if envelope.checkpoint <= self.head {
            return Err(SyncError::InvalidCheckpointOrder {
                last: self.head.0,
                next: envelope.checkpoint.0,
            });
        }

        self.materialize_change(&envelope.change);
        self.head = envelope.checkpoint;
        self.change_log.push(envelope);
        Ok(())
    }

    pub fn from_changes(
        changes: impl IntoIterator<Item = ChangeEnvelope>,
    ) -> Result<Self, SyncError> {
        let mut engine = Self::new();
        for change in changes {
            engine.replay_change(change)?;
        }
        Ok(engine)
    }

    pub fn subscribe(&self, shape: ShapeSpec) -> Result<SubscriptionSnapshot, SyncError> {
        let records = self
            .store
            .get(&shape.table)
            .into_iter()
            .flat_map(|table_records| table_records.values())
            .filter(|record| shape.matches(record))
            .cloned()
            .collect();

        Ok(SubscriptionSnapshot {
            shape,
            checkpoint: self.head,
            records,
        })
    }

    pub fn delta_since(
        &self,
        shape: &ShapeSpec,
        from: Checkpoint,
    ) -> Result<DeltaBatch, SyncError> {
        let operations = self
            .change_log
            .iter()
            .filter(|entry| entry.checkpoint > from)
            .filter_map(|entry| shape.materialize_change(&entry.change))
            .collect();

        Ok(DeltaBatch {
            from,
            to: self.head,
            operations,
        })
    }

    pub fn prepare_mutation(&self, mutation: Mutation) -> Result<PreparedMutation, SyncError> {
        if let Some(outcome) = self.applied_mutations.get(&mutation.mutation_id) {
            return Ok(PreparedMutation {
                outcome: MutationOutcome {
                    already_applied: true,
                    ..outcome.clone()
                },
            });
        }

        let Mutation {
            mutation_id,
            expected_version,
            kind,
        } = mutation;

        let outcome = match kind {
            MutationKind::Put {
                table,
                record_id,
                tenant_id,
                data,
            } => {
                let before = self
                    .store
                    .get(&table)
                    .and_then(|records| records.get(&record_id).cloned());

                if let Some(expected_version) = expected_version {
                    let actual_version = before.as_ref().map_or(0, |existing| existing.version);
                    if expected_version != actual_version {
                        return Err(SyncError::VersionConflict {
                            table,
                            record_id,
                            expected: expected_version,
                            actual: actual_version,
                        });
                    }
                }

                let next_version = before.as_ref().map_or(1, |existing| existing.version + 1);
                let after = Record::new(record_id, tenant_id, next_version, data);
                let change = RecordChange {
                    table,
                    before,
                    after: Some(after),
                };

                MutationOutcome {
                    mutation_id,
                    checkpoint: self.next_checkpoint(),
                    change,
                    already_applied: false,
                }
            }
            MutationKind::Delete { table, record_id } => {
                let before = self
                    .store
                    .get(&table)
                    .and_then(|records| records.get(&record_id).cloned())
                    .ok_or(SyncError::RecordNotFound {
                        table: table.clone(),
                        record_id,
                    })?;

                if let Some(expected_version) = expected_version
                    && expected_version != before.version
                {
                    return Err(SyncError::VersionConflict {
                        table,
                        record_id: before.id.clone(),
                        expected: expected_version,
                        actual: before.version,
                    });
                }

                let change = RecordChange {
                    table,
                    before: Some(before),
                    after: None,
                };

                MutationOutcome {
                    mutation_id,
                    checkpoint: self.next_checkpoint(),
                    change,
                    already_applied: false,
                }
            }
        };

        Ok(PreparedMutation { outcome })
    }

    pub fn commit_prepared_mutation(
        &mut self,
        prepared: PreparedMutation,
    ) -> Result<MutationOutcome, SyncError> {
        if prepared.outcome.already_applied {
            return Ok(prepared.outcome);
        }

        if let Some(outcome) = self.applied_mutations.get(&prepared.outcome.mutation_id) {
            return Ok(MutationOutcome {
                already_applied: true,
                ..outcome.clone()
            });
        }

        let envelope = ChangeEnvelope {
            checkpoint: prepared.outcome.checkpoint,
            change: prepared.outcome.change.clone(),
        };
        self.replay_change(envelope)?;
        self.applied_mutations
            .insert(prepared.outcome.mutation_id, prepared.outcome.clone());
        Ok(prepared.outcome)
    }

    pub fn apply_mutation(&mut self, mutation: Mutation) -> Result<MutationOutcome, SyncError> {
        let prepared = self.prepare_mutation(mutation)?;
        self.commit_prepared_mutation(prepared)
    }

    fn append_change(&mut self, change: RecordChange) -> Checkpoint {
        self.head = self.head.next();
        self.materialize_change(&change);
        self.change_log.push(ChangeEnvelope {
            checkpoint: self.head,
            change,
        });
        self.head
    }

    fn materialize_change(&mut self, change: &RecordChange) {
        match (&change.before, &change.after) {
            (_, Some(after)) => {
                self.store
                    .entry(change.table.clone())
                    .or_default()
                    .insert(after.id.clone(), after.clone());
            }
            (Some(before), None) => {
                if let Some(records) = self.store.get_mut(&change.table) {
                    records.remove(&before.id);
                }
            }
            (None, None) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::{LocalReplica, MaterializedOperation};

    use super::*;

    fn open_shape() -> ShapeSpec {
        ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", json!("open"))
    }

    #[test]
    fn snapshot_and_delta_respect_shape_filters() {
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                1,
                json!({"title": "First", "status": "open"}),
            ),
        );
        engine.seed_record(
            "issues",
            Record::new(
                "issue-2",
                "tenant-a",
                1,
                json!({"title": "Second", "status": "closed"}),
            ),
        );
        engine.seed_record(
            "issues",
            Record::new(
                "issue-3",
                "tenant-b",
                1,
                json!({"title": "Foreign", "status": "open"}),
            ),
        );

        let shape = open_shape();
        let snapshot = engine.subscribe(shape.clone()).unwrap();
        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(snapshot.records[0].id, "issue-1");

        let outcome = engine
            .apply_mutation(
                Mutation::put(
                    "issues",
                    "issue-2",
                    "tenant-a",
                    json!({"title": "Second", "status": "open"}),
                )
                .with_expected_version(1),
            )
            .unwrap();
        assert_eq!(outcome.checkpoint, Checkpoint(4));

        let delta = engine.delta_since(&shape, snapshot.checkpoint).unwrap();
        assert_eq!(delta.operations.len(), 1);
        assert!(matches!(
            &delta.operations[0],
            MaterializedOperation::Upsert { record, .. } if record.id == "issue-2"
        ));
    }

    #[test]
    fn filter_exit_becomes_delete_operation() {
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                1,
                json!({"title": "First", "status": "open"}),
            ),
        );

        let shape = open_shape();
        let snapshot = engine.subscribe(shape.clone()).unwrap();

        engine
            .apply_mutation(
                Mutation::put(
                    "issues",
                    "issue-1",
                    "tenant-a",
                    json!({"title": "First", "status": "closed"}),
                )
                .with_expected_version(1),
            )
            .unwrap();

        let delta = engine.delta_since(&shape, snapshot.checkpoint).unwrap();
        assert_eq!(delta.operations.len(), 1);
        assert!(matches!(
            &delta.operations[0],
            MaterializedOperation::Delete { record_id, .. } if record_id == "issue-1"
        ));
    }

    #[test]
    fn local_replica_converges_after_snapshot_and_delta() {
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                1,
                json!({"title": "First", "status": "open"}),
            ),
        );

        let shape = open_shape();
        let snapshot = engine.subscribe(shape.clone()).unwrap();
        let mut replica = LocalReplica::default();
        replica
            .apply_snapshot(&shape.table, snapshot.checkpoint, &snapshot.records)
            .unwrap();
        assert_eq!(replica.table_records("issues").len(), 1);

        engine
            .apply_mutation(Mutation::put(
                "issues",
                "issue-2",
                "tenant-a",
                json!({"title": "Second", "status": "open"}),
            ))
            .unwrap();

        let delta = engine.delta_since(&shape, snapshot.checkpoint).unwrap();
        replica.apply_delta(delta.to, &delta.operations);

        let records = replica.table_records("issues");
        assert_eq!(records.len(), 2);
        assert_eq!(replica.applied_checkpoint(), delta.to);
    }

    #[test]
    fn idempotent_mutations_return_cached_outcome() {
        let mut engine = SyncEngine::new();
        let mutation = Mutation::put(
            "issues",
            "issue-1",
            "tenant-a",
            json!({"title": "First", "status": "open"}),
        );

        let first = engine.apply_mutation(mutation.clone()).unwrap();
        let second = engine.apply_mutation(mutation).unwrap();

        assert!(!first.already_applied);
        assert!(second.already_applied);
        assert_eq!(first.checkpoint, second.checkpoint);
    }

    #[test]
    fn engine_can_be_rebuilt_from_change_log() {
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                1,
                json!({"title": "First", "status": "open"}),
            ),
        );
        engine
            .apply_mutation(Mutation::put(
                "issues",
                "issue-2",
                "tenant-a",
                json!({"title": "Second", "status": "open"}),
            ))
            .unwrap();

        let rebuilt = SyncEngine::from_changes(engine.changes_since(Checkpoint::ZERO)).unwrap();
        let snapshot = rebuilt
            .subscribe(ShapeSpec::new("tenant-a-issues", "issues").with_tenant("tenant-a"))
            .unwrap();

        assert_eq!(rebuilt.checkpoint(), engine.checkpoint());
        assert_eq!(snapshot.records.len(), 2);
    }

    #[test]
    fn prepared_mutation_does_not_change_state_until_commit() {
        let mut engine = SyncEngine::new();
        let prepared = engine
            .prepare_mutation(Mutation::put(
                "issues",
                "issue-1",
                "tenant-a",
                json!({"title": "First", "status": "open"}),
            ))
            .unwrap();

        assert_eq!(engine.checkpoint(), Checkpoint::ZERO);
        assert!(engine.record("issues", "issue-1").is_none());
        assert!(engine.changes_since(Checkpoint::ZERO).is_empty());
        assert_eq!(prepared.outcome.checkpoint, Checkpoint(1));

        let outcome = engine.commit_prepared_mutation(prepared).unwrap();
        assert_eq!(outcome.checkpoint, Checkpoint(1));
        assert_eq!(engine.checkpoint(), Checkpoint(1));
        assert!(engine.record("issues", "issue-1").is_some());
        assert_eq!(engine.changes_since(Checkpoint::ZERO).len(), 1);
    }
    #[test]
    fn delete_version_conflict_preserves_store_state() {
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                2,
                json!({"title": "First", "status": "open"}),
            ),
        );

        let error = engine
            .apply_mutation(Mutation::delete("issues", "issue-1").with_expected_version(1))
            .unwrap_err();

        assert_eq!(
            error,
            SyncError::VersionConflict {
                table: "issues".to_string(),
                record_id: "issue-1".to_string(),
                expected: 1,
                actual: 2,
            }
        );

        let snapshot = engine
            .subscribe(ShapeSpec::new("all-tenant-a-issues", "issues").with_tenant("tenant-a"))
            .unwrap();
        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(snapshot.records[0].id, "issue-1");
    }
}
