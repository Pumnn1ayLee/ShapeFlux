use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type TableName = String;
pub type RecordData = Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub id: String,
    pub tenant_id: String,
    pub version: u64,
    pub data: RecordData,
}

impl Record {
    pub fn new(
        id: impl Into<String>,
        tenant_id: impl Into<String>,
        version: u64,
        data: RecordData,
    ) -> Self {
        Self {
            id: id.into(),
            tenant_id: tenant_id.into(),
            version,
            data,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordChange {
    pub table: TableName,
    pub before: Option<Record>,
    pub after: Option<Record>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeEnvelope {
    pub checkpoint: crate::Checkpoint,
    pub change: RecordChange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaterializedOperation {
    Upsert {
        table: TableName,
        record: Record,
    },
    Delete {
        table: TableName,
        record_id: String,
        tenant_id: String,
        version: u64,
    },
}
