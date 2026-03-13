use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::model::{MaterializedOperation, Record, RecordChange, TableName};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShapeSpec {
    pub id: String,
    pub table: TableName,
    pub tenant_id: Option<String>,
    pub equals: BTreeMap<String, Value>,
}

impl ShapeSpec {
    pub fn new(id: impl Into<String>, table: impl Into<TableName>) -> Self {
        Self {
            id: id.into(),
            table: table.into(),
            tenant_id: None,
            equals: BTreeMap::new(),
        }
    }

    pub fn with_tenant(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    pub fn with_equals(mut self, field: impl Into<String>, value: Value) -> Self {
        self.equals.insert(field.into(), value);
        self
    }

    pub fn matches(&self, record: &Record) -> bool {
        if let Some(tenant_id) = &self.tenant_id
            && record.tenant_id != *tenant_id
        {
            return false;
        }
        self.equals.iter().all(|(field, expected)| {
            record
                .data
                .as_object()
                .and_then(|map| map.get(field))
                .is_some_and(|actual| actual == expected)
        })
    }

    pub fn materialize_change(&self, change: &RecordChange) -> Option<MaterializedOperation> {
        if change.table != self.table {
            return None;
        }

        let before_matches = change
            .before
            .as_ref()
            .is_some_and(|record| self.matches(record));
        let after_matches = change
            .after
            .as_ref()
            .is_some_and(|record| self.matches(record));

        match (
            before_matches,
            after_matches,
            change.after.as_ref(),
            change.before.as_ref(),
        ) {
            (false, false, _, _) => None,
            (_, true, Some(record), _) => Some(MaterializedOperation::Upsert {
                table: change.table.clone(),
                record: record.clone(),
            }),
            (true, false, _, Some(record)) => Some(MaterializedOperation::Delete {
                table: change.table.clone(),
                record_id: record.id.clone(),
                tenant_id: record.tenant_id.clone(),
                version: record.version,
            }),
            _ => None,
        }
    }
}
