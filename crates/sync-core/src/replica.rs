use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Checkpoint, MaterializedOperation, Record, SyncError, TableName};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalReplica {
    tables: BTreeMap<TableName, BTreeMap<String, Record>>,
    applied_checkpoint: Checkpoint,
}

impl LocalReplica {
    pub fn applied_checkpoint(&self) -> Checkpoint {
        self.applied_checkpoint
    }

    pub fn apply_snapshot(
        &mut self,
        table: &str,
        checkpoint: Checkpoint,
        records: &[Record],
    ) -> Result<(), SyncError> {
        let table_records = self.tables.entry(table.to_string()).or_default();
        table_records.clear();

        for record in records {
            table_records.insert(record.id.clone(), record.clone());
        }

        self.applied_checkpoint = checkpoint;
        Ok(())
    }

    pub fn apply_delta(&mut self, checkpoint: Checkpoint, operations: &[MaterializedOperation]) {
        for operation in operations {
            match operation {
                MaterializedOperation::Upsert { table, record } => {
                    self.tables
                        .entry(table.clone())
                        .or_default()
                        .insert(record.id.clone(), record.clone());
                }
                MaterializedOperation::Delete {
                    table, record_id, ..
                } => {
                    if let Some(records) = self.tables.get_mut(table) {
                        records.remove(record_id);
                    }
                }
            }
        }

        self.applied_checkpoint = checkpoint;
    }

    pub fn table_records(&self, table: &str) -> Vec<Record> {
        self.tables
            .get(table)
            .map(|records| records.values().cloned().collect())
            .unwrap_or_default()
    }
}
