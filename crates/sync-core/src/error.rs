use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SyncError {
    #[error("record `{record_id}` was not found in table `{table}`")]
    RecordNotFound { table: String, record_id: String },
    #[error(
        "mutation version conflict for record `{record_id}` in table `{table}`: expected {expected}, got {actual}"
    )]
    VersionConflict {
        table: String,
        record_id: String,
        expected: u64,
        actual: u64,
    },
    #[error("shape `{shape_id}` only supports table `{expected_table}`, got `{actual_table}`")]
    InvalidShapeTable {
        shape_id: String,
        expected_table: String,
        actual_table: String,
    },
    #[error("checkpoint order must be strictly increasing: last {last}, next {next}")]
    InvalidCheckpointOrder { last: u64, next: u64 },
}
