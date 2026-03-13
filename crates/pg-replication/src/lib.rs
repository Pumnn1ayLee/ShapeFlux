use std::collections::BTreeMap;

use pg_cdc::PgCdcEvent;
use pgwire_replication::{
    PgWireError, ReplicationClient, ReplicationConfig, ReplicationEvent, TlsConfig,
    lsn::ParseLsnError,
};
use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};
use sync_core::{Record, RecordChange, SyncEngine};
use thiserror::Error;
use tokio_postgres::NoTls;

pub use pgwire_replication::Lsn;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgReplicationConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub slot: String,
    pub publication: String,
    pub start_lsn: String,
    pub logical_message_prefix: String,
}

impl Default for PgReplicationConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 5432,
            user: "postgres".to_string(),
            password: "postgres".to_string(),
            database: "postgres".to_string(),
            slot: "sync_kernel_slot".to_string(),
            publication: "sync_kernel_pub".to_string(),
            start_lsn: "0/0".to_string(),
            logical_message_prefix: "sync_kernel".to_string(),
        }
    }
}

impl PgReplicationConfig {
    pub fn to_wire_config(&self) -> Result<ReplicationConfig, PgReplicationError> {
        Ok(ReplicationConfig {
            host: self.host.clone(),
            port: self.port,
            user: self.user.clone(),
            password: self.password.clone(),
            database: self.database.clone(),
            tls: TlsConfig::disabled(),
            slot: self.slot.clone(),
            publication: self.publication.clone(),
            start_lsn: Lsn::parse(&self.start_lsn)?,
            ..Default::default()
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgControlPlaneConfig {
    pub connection_string: String,
    pub publication: String,
    pub slot: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgTableMapping {
    pub schema: String,
    pub source_table: String,
    pub target_table: String,
    pub id_column: String,
    pub tenant_column: String,
    pub version_column: Option<String>,
}

impl PgTableMapping {
    pub fn new(source_table: impl Into<String>, target_table: impl Into<String>) -> Self {
        Self {
            schema: "public".to_string(),
            source_table: source_table.into(),
            target_table: target_table.into(),
            id_column: "id".to_string(),
            tenant_column: "tenant_id".to_string(),
            version_column: Some("version".to_string()),
        }
    }

    pub fn with_schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = schema.into();
        self
    }

    pub fn with_id_column(mut self, id_column: impl Into<String>) -> Self {
        self.id_column = id_column.into();
        self
    }

    pub fn with_tenant_column(mut self, tenant_column: impl Into<String>) -> Self {
        self.tenant_column = tenant_column.into();
        self
    }

    pub fn with_version_column(mut self, version_column: impl Into<String>) -> Self {
        self.version_column = Some(version_column.into());
        self
    }

    pub fn without_version_column(mut self) -> Self {
        self.version_column = None;
        self
    }

    pub fn relation_key(&self) -> String {
        format!("{}.{}", self.schema, self.source_table)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgTableMappings {
    pub tables: Vec<PgTableMapping>,
}

impl PgTableMappings {
    pub fn new(tables: impl IntoIterator<Item = PgTableMapping>) -> Self {
        Self {
            tables: tables.into_iter().collect(),
        }
    }

    pub fn resolve(&self, relation: &PgOutputRelation) -> Option<&PgTableMapping> {
        let relation_key = relation.relation_key();
        self.tables
            .iter()
            .find(|mapping| mapping.relation_key() == relation_key)
    }

    pub fn map_change(
        &self,
        engine: &SyncEngine,
        change: &PgOutputChange,
    ) -> Result<Option<RecordChange>, PgReplicationError> {
        let Some(mapping) = self.resolve(&change.relation) else {
            return Ok(None);
        };

        let existing = self.existing_record(engine, mapping, change)?;
        let table = mapping.target_table.clone();

        let record_change = match &change.kind {
            PgOutputChangeKind::Insert { new_row } => {
                let fallback_version = existing
                    .as_ref()
                    .map(|record| record.version + 1)
                    .unwrap_or(1);
                let after = self.build_record(
                    mapping,
                    &change.relation,
                    new_row,
                    existing.as_ref(),
                    Some(fallback_version),
                )?;
                RecordChange {
                    table,
                    before: existing,
                    after: Some(after),
                }
            }
            PgOutputChangeKind::Update { old_row, new_row } => {
                let before = if let Some(old_row) = old_row {
                    Some(self.build_record(
                        mapping,
                        &change.relation,
                        old_row,
                        existing.as_ref(),
                        existing.as_ref().map(|record| record.version),
                    )?)
                } else {
                    existing.clone()
                };

                let fallback_version = existing
                    .as_ref()
                    .map(|record| record.version + 1)
                    .or_else(|| before.as_ref().map(|record| record.version + 1))
                    .or(Some(1));
                let after = self.build_record(
                    mapping,
                    &change.relation,
                    new_row,
                    existing.as_ref().or(before.as_ref()),
                    fallback_version,
                )?;

                RecordChange {
                    table,
                    before,
                    after: Some(after),
                }
            }
            PgOutputChangeKind::Delete { old_row } => {
                let before = self.build_record(
                    mapping,
                    &change.relation,
                    old_row,
                    existing.as_ref(),
                    existing.as_ref().map(|record| record.version).or(Some(1)),
                )?;
                RecordChange {
                    table,
                    before: Some(before),
                    after: None,
                }
            }
        };

        Ok(Some(record_change))
    }

    fn existing_record(
        &self,
        engine: &SyncEngine,
        mapping: &PgTableMapping,
        change: &PgOutputChange,
    ) -> Result<Option<Record>, PgReplicationError> {
        let record_id = match &change.kind {
            PgOutputChangeKind::Insert { new_row } => {
                extract_string_column(new_row, &change.relation, &mapping.id_column)?
            }
            PgOutputChangeKind::Update { old_row, new_row } => {
                extract_string_column(new_row, &change.relation, &mapping.id_column)?.or_else(
                    || {
                        old_row.as_ref().and_then(|row| {
                            extract_string_column(row, &change.relation, &mapping.id_column)
                                .ok()
                                .flatten()
                        })
                    },
                )
            }
            PgOutputChangeKind::Delete { old_row } => {
                extract_string_column(old_row, &change.relation, &mapping.id_column)?
            }
        };

        Ok(record_id.and_then(|record_id| engine.record(&mapping.target_table, &record_id)))
    }

    fn build_record(
        &self,
        mapping: &PgTableMapping,
        relation: &PgOutputRelation,
        tuple: &PgTupleData,
        baseline: Option<&Record>,
        fallback_version: Option<u64>,
    ) -> Result<Record, PgReplicationError> {
        tuple.ensure_width(relation)?;

        let mut data = baseline
            .and_then(|record| record.data.as_object().cloned())
            .unwrap_or_default();
        let mut record_id = baseline.map(|record| record.id.clone());
        let mut tenant_id = baseline.map(|record| record.tenant_id.clone());
        let mut version = baseline.map(|record| record.version);

        for (index, column) in relation.columns.iter().enumerate() {
            let value = &tuple.values[index];
            match value {
                PgTupleValue::Null => {
                    if column.name == mapping.id_column {
                        record_id = None;
                    } else if column.name == mapping.tenant_column {
                        tenant_id = None;
                    } else if mapping.version_column.as_deref() == Some(column.name.as_str()) {
                        version = None;
                    } else {
                        data.insert(column.name.clone(), Value::Null);
                    }
                }
                PgTupleValue::UnchangedToast => {}
                PgTupleValue::Text(text) => {
                    if column.name == mapping.id_column {
                        record_id = Some(text.clone());
                    } else if column.name == mapping.tenant_column {
                        tenant_id = Some(text.clone());
                    } else if mapping.version_column.as_deref() == Some(column.name.as_str()) {
                        version = Some(parse_u64(text, relation, &column.name)?);
                    } else {
                        data.insert(
                            column.name.clone(),
                            decode_text_value(column.type_oid, text)?,
                        );
                    }
                }
                PgTupleValue::Binary(bytes) => {
                    if column.name == mapping.id_column {
                        record_id = Some(encode_hex(bytes));
                    } else if column.name == mapping.tenant_column {
                        tenant_id = Some(encode_hex(bytes));
                    } else if mapping.version_column.as_deref() == Some(column.name.as_str()) {
                        return Err(PgReplicationError::UnsupportedBinaryColumn {
                            relation: relation.relation_key(),
                            column: column.name.clone(),
                        });
                    } else {
                        data.insert(column.name.clone(), Value::String(encode_hex(bytes)));
                    }
                }
            }
        }

        data.remove(&mapping.id_column);
        data.remove(&mapping.tenant_column);
        if let Some(version_column) = &mapping.version_column {
            data.remove(version_column);
        }

        let relation_name = relation.relation_key();
        let record_id = record_id.ok_or_else(|| PgReplicationError::MissingRequiredColumn {
            relation: relation_name.clone(),
            column: mapping.id_column.clone(),
        })?;
        let tenant_id = tenant_id.ok_or_else(|| PgReplicationError::MissingRequiredColumn {
            relation: relation_name.clone(),
            column: mapping.tenant_column.clone(),
        })?;
        let version = version.or(fallback_version).ok_or_else(|| {
            PgReplicationError::MissingRequiredColumn {
                relation: relation_name,
                column: mapping
                    .version_column
                    .clone()
                    .unwrap_or_else(|| "derived-version".to_string()),
            }
        })?;

        Ok(Record::new(
            record_id,
            tenant_id,
            version,
            Value::Object(data),
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedReplicationEvent {
    Cdc {
        lsn: Lsn,
        event: PgCdcEvent,
    },
    PgOutputRelation {
        wal_start: Lsn,
        wal_end: Lsn,
        relation: PgOutputRelation,
    },
    PgOutputChange {
        wal_start: Lsn,
        wal_end: Lsn,
        change: PgOutputChange,
    },
    KeepAlive {
        wal_end: Lsn,
        reply_requested: bool,
    },
    RawXLogData {
        wal_start: Lsn,
        wal_end: Lsn,
        tag: u8,
    },
    SkippedMessage {
        prefix: String,
    },
    StoppedAt {
        lsn: Lsn,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgOutputRelation {
    pub id: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: char,
    pub columns: Vec<PgOutputColumn>,
}

impl PgOutputRelation {
    pub fn relation_key(&self) -> String {
        format!("{}.{}", self.effective_namespace(), self.name)
    }

    fn effective_namespace(&self) -> &str {
        if self.namespace.is_empty() {
            "pg_catalog"
        } else {
            &self.namespace
        }
    }

    fn column_index(&self, column_name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.name == column_name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgOutputColumn {
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
    pub is_key: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTupleData {
    pub values: Vec<PgTupleValue>,
}

impl PgTupleData {
    fn ensure_width(&self, relation: &PgOutputRelation) -> Result<(), PgReplicationError> {
        if self.values.len() != relation.columns.len() {
            return Err(PgReplicationError::TupleColumnCountMismatch {
                relation: relation.relation_key(),
                expected: relation.columns.len(),
                actual: self.values.len(),
            });
        }

        Ok(())
    }

    fn column_value<'a>(
        &'a self,
        relation: &PgOutputRelation,
        column_name: &str,
    ) -> Result<Option<&'a PgTupleValue>, PgReplicationError> {
        self.ensure_width(relation)?;
        Ok(relation
            .column_index(column_name)
            .and_then(|index| self.values.get(index)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgTupleValue {
    Null,
    UnchangedToast,
    Text(String),
    Binary(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgOutputChange {
    pub relation: PgOutputRelation,
    pub kind: PgOutputChangeKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputChangeKind {
    Insert {
        new_row: PgTupleData,
    },
    Update {
        old_row: Option<PgTupleData>,
        new_row: PgTupleData,
    },
    Delete {
        old_row: PgTupleData,
    },
}

#[derive(Debug, Clone, Default)]
pub struct PgOutputDecoder {
    relations: BTreeMap<u32, PgOutputRelation>,
}

impl PgOutputDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn decode(
        &mut self,
        wal_start: Lsn,
        wal_end: Lsn,
        data: &[u8],
    ) -> Result<Option<DecodedReplicationEvent>, PgReplicationError> {
        let mut cursor = MessageCursor::new(data);
        let tag = cursor.read_u8("message tag")?;

        let event = match tag {
            b'R' => {
                let relation = self.decode_relation(&mut cursor)?;
                self.relations.insert(relation.id, relation.clone());
                DecodedReplicationEvent::PgOutputRelation {
                    wal_start,
                    wal_end,
                    relation,
                }
            }
            b'I' => {
                let relation = self.decode_relation_reference(&mut cursor, 'I')?;
                let tuple_tag = cursor.read_u8("insert tuple tag")?;
                if tuple_tag != b'N' {
                    return Err(PgReplicationError::UnexpectedTupleTag {
                        context: "insert new tuple".to_string(),
                        expected: vec!['N'],
                        actual: tuple_tag as char,
                    });
                }
                let new_row = cursor.read_tuple()?;
                DecodedReplicationEvent::PgOutputChange {
                    wal_start,
                    wal_end,
                    change: PgOutputChange {
                        relation,
                        kind: PgOutputChangeKind::Insert { new_row },
                    },
                }
            }
            b'U' => {
                let relation = self.decode_relation_reference(&mut cursor, 'U')?;
                let next_tag = cursor.read_u8("update tuple tag")?;
                let (old_row, new_tag) = match next_tag {
                    b'K' | b'O' => (
                        Some(cursor.read_tuple()?),
                        cursor.read_u8("update new tuple tag")?,
                    ),
                    b'N' => (None, b'N'),
                    other => {
                        return Err(PgReplicationError::UnexpectedTupleTag {
                            context: "update old/new tuple".to_string(),
                            expected: vec!['K', 'O', 'N'],
                            actual: other as char,
                        });
                    }
                };
                if new_tag != b'N' {
                    return Err(PgReplicationError::UnexpectedTupleTag {
                        context: "update new tuple".to_string(),
                        expected: vec!['N'],
                        actual: new_tag as char,
                    });
                }
                let new_row = cursor.read_tuple()?;
                DecodedReplicationEvent::PgOutputChange {
                    wal_start,
                    wal_end,
                    change: PgOutputChange {
                        relation,
                        kind: PgOutputChangeKind::Update { old_row, new_row },
                    },
                }
            }
            b'D' => {
                let relation = self.decode_relation_reference(&mut cursor, 'D')?;
                let old_tag = cursor.read_u8("delete old tuple tag")?;
                if !matches!(old_tag, b'K' | b'O') {
                    return Err(PgReplicationError::UnexpectedTupleTag {
                        context: "delete old tuple".to_string(),
                        expected: vec!['K', 'O'],
                        actual: old_tag as char,
                    });
                }
                let old_row = cursor.read_tuple()?;
                DecodedReplicationEvent::PgOutputChange {
                    wal_start,
                    wal_end,
                    change: PgOutputChange {
                        relation,
                        kind: PgOutputChangeKind::Delete { old_row },
                    },
                }
            }
            other => DecodedReplicationEvent::RawXLogData {
                wal_start,
                wal_end,
                tag: other,
            },
        };

        Ok(Some(event))
    }

    fn decode_relation(
        &self,
        cursor: &mut MessageCursor<'_>,
    ) -> Result<PgOutputRelation, PgReplicationError> {
        let relation_id = cursor.read_u32("relation id")?;
        let namespace = cursor.read_cstr("relation namespace")?;
        let name = cursor.read_cstr("relation name")?;
        let replica_identity = cursor.read_u8("relation replica identity")? as char;
        let column_count = cursor.read_u16("relation column count")? as usize;
        let mut columns = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            let flags = cursor.read_u8("relation column flags")?;
            let name = cursor.read_cstr("relation column name")?;
            let type_oid = cursor.read_u32("relation column type oid")?;
            let type_modifier = cursor.read_i32("relation column type modifier")?;
            columns.push(PgOutputColumn {
                name,
                type_oid,
                type_modifier,
                is_key: flags & 0x01 == 0x01,
            });
        }

        Ok(PgOutputRelation {
            id: relation_id,
            namespace,
            name,
            replica_identity,
            columns,
        })
    }

    fn decode_relation_reference(
        &self,
        cursor: &mut MessageCursor<'_>,
        message_tag: char,
    ) -> Result<PgOutputRelation, PgReplicationError> {
        let relation_id = cursor.read_u32("row relation id")?;
        self.relations
            .get(&relation_id)
            .cloned()
            .ok_or(PgReplicationError::UnknownRelation {
                relation_id,
                message_tag,
            })
    }
}

#[derive(Debug, Clone)]
pub struct JsonMessageDecoder {
    prefix: String,
    pgoutput: PgOutputDecoder,
}

impl JsonMessageDecoder {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            pgoutput: PgOutputDecoder::new(),
        }
    }

    pub fn decode(
        &mut self,
        event: ReplicationEvent,
    ) -> Result<Option<DecodedReplicationEvent>, PgReplicationError> {
        match event {
            ReplicationEvent::Message {
                prefix,
                content,
                lsn,
                ..
            } => {
                if prefix == self.prefix {
                    let event = serde_json::from_slice(content.as_ref())?;
                    Ok(Some(DecodedReplicationEvent::Cdc { lsn, event }))
                } else {
                    Ok(Some(DecodedReplicationEvent::SkippedMessage { prefix }))
                }
            }
            ReplicationEvent::KeepAlive {
                wal_end,
                reply_requested,
                ..
            } => Ok(Some(DecodedReplicationEvent::KeepAlive {
                wal_end,
                reply_requested,
            })),
            ReplicationEvent::XLogData {
                wal_start,
                wal_end,
                data,
                ..
            } => self.pgoutput.decode(wal_start, wal_end, data.as_ref()),
            ReplicationEvent::StoppedAt { reached } => {
                Ok(Some(DecodedReplicationEvent::StoppedAt { lsn: reached }))
            }
            _ => Ok(None),
        }
    }
}

pub struct PgReplicationStream {
    client: ReplicationClient,
    decoder: JsonMessageDecoder,
}

impl PgReplicationStream {
    pub async fn connect(config: &PgReplicationConfig) -> Result<Self, PgReplicationError> {
        let client = ReplicationClient::connect(config.to_wire_config()?).await?;
        Ok(Self {
            client,
            decoder: JsonMessageDecoder::new(config.logical_message_prefix.clone()),
        })
    }

    pub async fn recv(&mut self) -> Result<Option<DecodedReplicationEvent>, PgReplicationError> {
        while let Some(event) = self.client.recv().await? {
            if let Some(decoded) = self.decoder.decode(event)? {
                return Ok(Some(decoded));
            }
        }

        Ok(None)
    }

    pub fn acknowledge(&mut self, lsn: Lsn) {
        self.client.update_applied_lsn(lsn);
    }
}

pub async fn ensure_control_plane(config: &PgControlPlaneConfig) -> Result<(), PgReplicationError> {
    let (client, connection) = tokio_postgres::connect(&config.connection_string, NoTls).await?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::warn!(%error, "postgres control connection closed");
        }
    });

    let publication_exists = client
        .query_opt(
            "select 1 from pg_publication where pubname = $1",
            &[&config.publication],
        )
        .await?
        .is_some();

    if !publication_exists {
        let query = format!(
            "create publication {} for all tables",
            quote_ident(&config.publication)
        );
        client.batch_execute(&query).await?;
    }

    let slot_exists = client
        .query_opt(
            "select 1 from pg_replication_slots where slot_name = $1",
            &[&config.slot],
        )
        .await?
        .is_some();

    if !slot_exists {
        client
            .query_one(
                "select * from pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&config.slot],
            )
            .await?;
    }

    Ok(())
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn extract_string_column(
    tuple: &PgTupleData,
    relation: &PgOutputRelation,
    column_name: &str,
) -> Result<Option<String>, PgReplicationError> {
    let Some(value) = tuple.column_value(relation, column_name)? else {
        return Ok(None);
    };

    match value {
        PgTupleValue::Null | PgTupleValue::UnchangedToast => Ok(None),
        PgTupleValue::Text(value) => Ok(Some(value.clone())),
        PgTupleValue::Binary(bytes) => Ok(Some(encode_hex(bytes))),
    }
}

fn decode_text_value(type_oid: u32, text: &str) -> Result<Value, PgReplicationError> {
    match type_oid {
        16 => match text {
            "t" | "true" => Ok(Value::Bool(true)),
            "f" | "false" => Ok(Value::Bool(false)),
            _ => Err(PgReplicationError::InvalidBoolean(text.to_string())),
        },
        20 | 21 | 23 | 26 => {
            let parsed = text
                .parse::<i64>()
                .map_err(|_| PgReplicationError::InvalidInteger(text.to_string()))?;
            Ok(Value::Number(Number::from(parsed)))
        }
        700 | 701 => {
            let parsed = text
                .parse::<f64>()
                .map_err(|_| PgReplicationError::InvalidFloat(text.to_string()))?;
            let number = Number::from_f64(parsed)
                .ok_or_else(|| PgReplicationError::InvalidFloat(text.to_string()))?;
            Ok(Value::Number(number))
        }
        114 | 3802 => Ok(serde_json::from_str(text)?),
        _ => Ok(Value::String(text.to_string())),
    }
}

fn parse_u64(
    value: &str,
    relation: &PgOutputRelation,
    column: &str,
) -> Result<u64, PgReplicationError> {
    value
        .parse::<u64>()
        .map_err(|_| PgReplicationError::InvalidVersion {
            relation: relation.relation_key(),
            column: column.to_string(),
            value: value.to_string(),
        })
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let mut encoded = String::with_capacity(bytes.len() * 2 + 2);
    encoded.push_str("\\x");
    for byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

struct MessageCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> MessageCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_u8(&mut self, context: &'static str) -> Result<u8, PgReplicationError> {
        let bytes = self.read_exact(1, context)?;
        Ok(bytes[0])
    }

    fn read_u16(&mut self, context: &'static str) -> Result<u16, PgReplicationError> {
        let bytes = self.read_exact(2, context)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn read_u32(&mut self, context: &'static str) -> Result<u32, PgReplicationError> {
        let bytes = self.read_exact(4, context)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn read_i32(&mut self, context: &'static str) -> Result<i32, PgReplicationError> {
        let bytes = self.read_exact(4, context)?;
        Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn read_cstr(&mut self, context: &'static str) -> Result<String, PgReplicationError> {
        let start = self.offset;
        while self.offset < self.bytes.len() && self.bytes[self.offset] != 0 {
            self.offset += 1;
        }

        if self.offset >= self.bytes.len() {
            return Err(PgReplicationError::UnexpectedEof {
                context: context.to_string(),
            });
        }

        let text = std::str::from_utf8(&self.bytes[start..self.offset]).map_err(|_| {
            PgReplicationError::InvalidUtf8 {
                context: context.to_string(),
            }
        })?;
        self.offset += 1;
        Ok(text.to_string())
    }

    fn read_tuple(&mut self) -> Result<PgTupleData, PgReplicationError> {
        let column_count = self.read_u16("tuple column count")? as usize;
        let mut values = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            let tag = self.read_u8("tuple column tag")?;
            let value = match tag {
                b'n' => PgTupleValue::Null,
                b'u' => PgTupleValue::UnchangedToast,
                b't' => {
                    let len = self.read_u32("tuple text length")? as usize;
                    let bytes = self.read_exact(len, "tuple text payload")?;
                    let text = std::str::from_utf8(bytes).map_err(|_| {
                        PgReplicationError::InvalidUtf8 {
                            context: "tuple text payload".to_string(),
                        }
                    })?;
                    PgTupleValue::Text(text.to_string())
                }
                b'b' => {
                    let len = self.read_u32("tuple binary length")? as usize;
                    PgTupleValue::Binary(self.read_exact(len, "tuple binary payload")?.to_vec())
                }
                other => {
                    return Err(PgReplicationError::UnknownTupleValueTag { tag: other as char });
                }
            };
            values.push(value);
        }

        Ok(PgTupleData { values })
    }

    fn read_exact(
        &mut self,
        len: usize,
        context: &'static str,
    ) -> Result<&'a [u8], PgReplicationError> {
        let end = self.offset + len;
        if end > self.bytes.len() {
            return Err(PgReplicationError::UnexpectedEof {
                context: context.to_string(),
            });
        }

        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }
}

#[derive(Debug, Error)]
pub enum PgReplicationError {
    #[error(transparent)]
    Wire(#[from] PgWireError),
    #[error(transparent)]
    Lsn(#[from] ParseLsnError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    #[error("pgoutput ended unexpectedly while reading {context}")]
    UnexpectedEof { context: String },
    #[error("pgoutput message {message_tag} referenced unknown relation id {relation_id}")]
    UnknownRelation { relation_id: u32, message_tag: char },
    #[error("pgoutput contained invalid UTF-8 while reading {context}")]
    InvalidUtf8 { context: String },
    #[error("pgoutput tuple for relation {relation} had {actual} columns, expected {expected}")]
    TupleColumnCountMismatch {
        relation: String,
        expected: usize,
        actual: usize,
    },
    #[error("unexpected tuple tag {actual} while reading {context}; expected one of {expected:?}")]
    UnexpectedTupleTag {
        context: String,
        expected: Vec<char>,
        actual: char,
    },
    #[error("unknown pgoutput tuple value tag {tag}")]
    UnknownTupleValueTag { tag: char },
    #[error("missing required column {column} for relation {relation}")]
    MissingRequiredColumn { relation: String, column: String },
    #[error("invalid version value {value:?} for relation {relation} column {column}")]
    InvalidVersion {
        relation: String,
        column: String,
        value: String,
    },
    #[error("binary value is not supported for relation {relation} column {column}")]
    UnsupportedBinaryColumn { relation: String, column: String },
    #[error("invalid boolean value {0:?}")]
    InvalidBoolean(String),
    #[error("invalid integer value {0:?}")]
    InvalidInteger(String),
    #[error("invalid float value {0:?}")]
    InvalidFloat(String),
}

#[cfg(test)]
mod tests {
    use pg_cdc::{PgCdcEvent, PgCdcOperation};
    use serde_json::json;

    use super::*;

    #[test]
    fn builds_wire_config_from_defaults() {
        let config = PgReplicationConfig::default();
        let wire = config.to_wire_config().expect("wire config should build");
        assert_eq!(wire.slot, "sync_kernel_slot");
        assert_eq!(wire.publication, "sync_kernel_pub");
    }

    #[test]
    fn decoder_skips_unrelated_prefixes() {
        let mut decoder = JsonMessageDecoder::new("sync_kernel");
        let event = ReplicationEvent::Message {
            transactional: false,
            prefix: "other".to_string(),
            content: serde_json::to_vec(&PgCdcEvent {
                lsn: 1,
                tx_id: 1,
                table: "issues".to_string(),
                operation: PgCdcOperation::Insert {
                    new: Record::new("issue-1", "tenant-a", 1, json!({"status": "open"})),
                },
            })
            .unwrap()
            .into(),
            lsn: Lsn::parse("0/10").unwrap(),
        };

        let decoded = decoder.decode(event).unwrap();
        assert!(matches!(
            decoded,
            Some(DecodedReplicationEvent::SkippedMessage { prefix }) if prefix == "other"
        ));
    }

    #[test]
    fn decoder_reads_json_messages() {
        let mut decoder = JsonMessageDecoder::new("sync_kernel");
        let payload = serde_json::to_vec(&PgCdcEvent {
            lsn: 1,
            tx_id: 2,
            table: "issues".to_string(),
            operation: PgCdcOperation::Insert {
                new: Record::new("issue-1", "tenant-a", 1, json!({"status": "open"})),
            },
        })
        .unwrap();
        let event = ReplicationEvent::Message {
            transactional: false,
            prefix: "sync_kernel".to_string(),
            content: payload.into(),
            lsn: Lsn::parse("0/10").unwrap(),
        };

        let decoded = decoder.decode(event).unwrap();
        assert!(matches!(
            decoded,
            Some(DecodedReplicationEvent::Cdc { event, .. }) if event.table == "issues"
        ));
    }

    #[test]
    fn decoder_reads_relation_and_insert_messages() {
        let mut decoder = PgOutputDecoder::new();
        let relation = relation_message();
        let insert = insert_message(&[
            TupleCell::Text("issue-1"),
            TupleCell::Text("tenant-a"),
            TupleCell::Text("1"),
            TupleCell::Text("open"),
            TupleCell::Text("first"),
        ]);

        let decoded_relation = decoder
            .decode(Lsn::from(1), Lsn::from(2), &relation)
            .unwrap()
            .unwrap();
        assert!(matches!(
            decoded_relation,
            DecodedReplicationEvent::PgOutputRelation { relation, .. }
                if relation.relation_key() == "public.issues"
        ));

        let decoded_insert = decoder
            .decode(Lsn::from(3), Lsn::from(4), &insert)
            .unwrap()
            .unwrap();
        assert!(matches!(
            decoded_insert,
            DecodedReplicationEvent::PgOutputChange {
                change: PgOutputChange {
                    relation,
                    kind: PgOutputChangeKind::Insert { .. },
                },
                ..
            } if relation.name == "issues"
        ));
    }

    #[test]
    fn table_mappings_bridge_updates_using_existing_record() {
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

        let mappings = PgTableMappings::new([PgTableMapping::new("issues", "issues")]);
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

        let record_change = mappings
            .map_change(&engine, &change)
            .unwrap()
            .expect("mapped change");
        let before = record_change.before.expect("before record");
        let after = record_change.after.expect("after record");

        assert_eq!(before.version, 1);
        assert_eq!(before.data["status"], json!("open"));
        assert_eq!(after.version, 2);
        assert_eq!(after.data["status"], json!("closed"));
        assert_eq!(after.data["description"], json!("cached"));
    }

    #[test]
    fn table_mappings_bridge_deletes_using_existing_record() {
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new(
                "issue-1",
                "tenant-a",
                2,
                json!({"status": "open", "description": "cached"}),
            ),
        );

        let mappings = PgTableMappings::new([PgTableMapping::new("issues", "issues")]);
        let change = PgOutputChange {
            relation: relation_model(),
            kind: PgOutputChangeKind::Delete {
                old_row: PgTupleData {
                    values: vec![
                        PgTupleValue::Text("issue-1".to_string()),
                        PgTupleValue::Text("tenant-a".to_string()),
                        PgTupleValue::Text("2".to_string()),
                        PgTupleValue::UnchangedToast,
                        PgTupleValue::UnchangedToast,
                    ],
                },
            },
        };

        let record_change = mappings
            .map_change(&engine, &change)
            .unwrap()
            .expect("mapped change");
        let before = record_change.before.expect("before record");

        assert!(record_change.after.is_none());
        assert_eq!(before.id, "issue-1");
        assert_eq!(before.version, 2);
        assert_eq!(before.data["description"], json!("cached"));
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

    fn relation_message() -> Vec<u8> {
        let mut bytes = vec![b'R'];
        bytes.extend_from_slice(&42u32.to_be_bytes());
        push_cstr(&mut bytes, "public");
        push_cstr(&mut bytes, "issues");
        bytes.push(b'd');
        bytes.extend_from_slice(&5u16.to_be_bytes());
        push_column(&mut bytes, 1, "id", 25);
        push_column(&mut bytes, 0, "tenant_id", 25);
        push_column(&mut bytes, 0, "version", 20);
        push_column(&mut bytes, 0, "status", 25);
        push_column(&mut bytes, 0, "description", 25);
        bytes
    }

    fn insert_message(values: &[TupleCell<'_>]) -> Vec<u8> {
        let mut bytes = vec![b'I'];
        bytes.extend_from_slice(&42u32.to_be_bytes());
        bytes.push(b'N');
        push_tuple(&mut bytes, values);
        bytes
    }

    fn push_column(bytes: &mut Vec<u8>, flags: u8, name: &str, type_oid: u32) {
        bytes.push(flags);
        push_cstr(bytes, name);
        bytes.extend_from_slice(&type_oid.to_be_bytes());
        bytes.extend_from_slice(&(-1i32).to_be_bytes());
    }

    fn push_cstr(bytes: &mut Vec<u8>, text: &str) {
        bytes.extend_from_slice(text.as_bytes());
        bytes.push(0);
    }

    fn push_tuple(bytes: &mut Vec<u8>, values: &[TupleCell<'_>]) {
        bytes.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for value in values {
            match value {
                TupleCell::Text(text) => {
                    bytes.push(b't');
                    bytes.extend_from_slice(&(text.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(text.as_bytes());
                }
            }
        }
    }

    enum TupleCell<'a> {
        Text(&'a str),
    }
}
