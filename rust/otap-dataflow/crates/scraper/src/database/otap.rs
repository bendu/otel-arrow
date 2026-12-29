// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Shared typed database-row to native OTAP logs with OTLP-equivalent admission.

#[cfg(test)]
use super::Row;
use super::page::{Cursor, CursorRow, QueryPage};
use super::{CellValue, ColumnMetadata, DatabaseSystem, OutputConfig};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use otel_arrow_dfe_otap::pdata::OtapPdata;
#[cfg(test)]
use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{
    AnyValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
#[cfg(test)]
use otel_arrow_dfe_pdata::proto::opentelemetry::logs::v1::{
    LogRecord, LogsData, ResourceLogs, ScopeLogs, SeverityNumber,
};
#[cfg(test)]
use otel_arrow_dfe_pdata::proto::opentelemetry::resource::v1::Resource;
use otel_arrow_dfe_pdata::{
    encode::record::{
        attributes::StrKeysAttributesRecordBatchBuilder, logs::LogsRecordBatchBuilder,
    },
    otap::{Logs, OtapArrowRecords},
    proto::opentelemetry::arrow::v1::ArrowPayloadType,
};
#[cfg(test)]
use prost::Message;
use serde::{Serialize, Serializer, ser::SerializeMap};
use std::collections::HashMap;
use std::fmt;

const DATABASE_SCOPE: &str = "otel-arrow.database_receiver";
const SOURCE_ID_ATTRIBUTE: &str = "receiver.database.source_id";
const QUERY_NAME_ATTRIBUTE: &str = "receiver.database.query.name";
const MAX_RETAINED_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_NATIVE_BINARY_BYTES: usize = i32::MAX as usize;

/// Validates configured columns against live result metadata.
pub fn validate_mapping(
    columns: &[ColumnMetadata],
    output: &OutputConfig,
) -> Result<(), OtlpMappingError> {
    mapping_timestamp_index(columns, output).map(|_| ())
}

fn mapping_timestamp_index(
    columns: &[ColumnMetadata],
    output: &OutputConfig,
) -> Result<Option<usize>, OtlpMappingError> {
    // Column matching is case-insensitive because database drivers can change
    // identifier case based on quoting and vendor defaults.
    let mut indices = HashMap::with_capacity(columns.len());
    for (index, column) in columns.iter().enumerate() {
        if indices
            .insert(column.name.to_ascii_lowercase(), index)
            .is_some()
        {
            return Err(OtlpMappingError::DuplicateColumn {
                name: column.name.clone(),
            });
        }
    }
    let timestamp_index = if let Some(column) = &output.timestamp_column {
        let index = indices
            .get(&column.to_ascii_lowercase())
            .copied()
            .ok_or_else(|| OtlpMappingError::UnknownColumn {
                name: column.clone(),
            })?;
        let metadata = &columns[index];
        if !supports_event_time(&metadata.source_type) {
            return Err(OtlpMappingError::InvalidEventTimeMetadata {
                column: column.clone(),
                source_type: metadata.source_type.clone(),
            });
        }
        Some(index)
    } else {
        None
    };
    for column in &output.validation_columns {
        if !indices.contains_key(&column.to_ascii_lowercase()) {
            return Err(OtlpMappingError::UnknownColumn {
                name: column.clone(),
            });
        }
    }
    Ok(timestamp_index)
}

fn supports_event_time(source_type: &str) -> bool {
    // Adapters expose stable vendor type names, while row conversion provides
    // the final value-level check and timestamp parser.
    let source_type = source_type.to_ascii_uppercase();
    source_type.starts_with("DATE") || source_type.starts_with("TIMESTAMP")
}

struct MappingPlan {
    columns: Vec<ColumnMetadata>,
    timestamp_index: Option<usize>,
    key_lengths: Vec<usize>,
}

impl MappingPlan {
    fn compile(
        columns: Vec<ColumnMetadata>,
        output: &OutputConfig,
    ) -> Result<Self, OtlpMappingError> {
        let timestamp_index = mapping_timestamp_index(&columns, output)?;
        let key_lengths = columns
            .iter()
            .map(|column| nonempty_string_len(&column.name))
            .collect();
        Ok(Self {
            columns,
            timestamp_index,
            key_lengths,
        })
    }
}

/// Single-owner native encoder with one schema and cached OTLP admission lengths.
///
/// The receiver moves this value into its blocking encoding job and back again;
/// no shared mutable cache or synchronization is needed on the encoding path.
pub(crate) struct OtlpPageEncoder {
    mapping: MappingPlan,
    output: OutputConfig,
    source_id: String,
    system: DatabaseSystem,
    resource_static_bytes: usize,
    scope_static_bytes: usize,
    record_static_bytes: usize,
    body_scratch: Vec<u8>,
}

impl OtlpPageEncoder {
    /// Releases reusable row serialization storage while ingress is pressure paused.
    pub(crate) fn release_scratch(&mut self) {
        self.body_scratch = Vec::new();
    }

    #[cfg(test)]
    pub(crate) fn retained_scratch_bytes(&self) -> usize {
        self.body_scratch.capacity()
    }

    /// Validates the schema and caches lengths of the equivalent OTLP envelope.
    pub(crate) fn new(
        system: DatabaseSystem,
        source_id: String,
        output: OutputConfig,
        columns: Vec<ColumnMetadata>,
    ) -> Result<Self, OtlpMappingError> {
        let mapping = MappingPlan::compile(columns, &output)?;
        let scope_static_bytes = wire_len(
            nonempty_string_len(DATABASE_SCOPE)
                .saturating_add(nonempty_string_len(env!("CARGO_PKG_VERSION"))),
        );
        let resource_static_bytes = wire_len(
            string_attribute_len("db.system.name", system.as_str())
                .saturating_add(string_attribute_len(SOURCE_ID_ATTRIBUTE, &source_id)),
        );
        let record_static_bytes = 2_usize // severity_number = INFO
            .saturating_add(wire_len("INFO".len()))
            .saturating_add(wire_len("database.query.row".len()))
            .saturating_add(string_attribute_len(SOURCE_ID_ATTRIBUTE, &source_id))
            .saturating_add(string_attribute_len(QUERY_NAME_ATTRIBUTE, &source_id));
        Ok(Self {
            mapping,
            output,
            source_id,
            system,
            resource_static_bytes,
            scope_static_bytes,
            record_static_bytes,
            body_scratch: Vec::new(),
        })
    }

    /// Encodes a page, recompiling the plan only when its full metadata changes.
    pub(crate) fn encode_page(
        &mut self,
        page: QueryPage,
        observed_time_unix_nano: u64,
        max_batch_bytes: u64,
    ) -> Result<Option<EncodedPage>, OtlpMappingError> {
        self.encode_page_with_binary_limit(
            page,
            observed_time_unix_nano,
            max_batch_bytes,
            MAX_NATIVE_BINARY_BYTES,
        )
    }

    fn encode_page_with_binary_limit(
        &mut self,
        page: QueryPage,
        observed_time_unix_nano: u64,
        max_batch_bytes: u64,
        max_binary_bytes: usize,
    ) -> Result<Option<EncodedPage>, OtlpMappingError> {
        let result = (|| {
            validate_page_completion(&page)?;
            let QueryPage { columns, rows, .. } = page;
            if columns != self.mapping.columns {
                // Validate before replacement so rejected metadata cannot poison the plan.
                self.mapping = MappingPlan::compile(columns, &self.output)?;
            } else {
                drop(columns);
            }
            self.encode_rows_inner(
                rows,
                observed_time_unix_nano,
                max_batch_bytes,
                max_binary_bytes,
            )
        })();
        self.finish_scratch(result.is_err());
        result
    }

    fn encode_rows(
        &mut self,
        rows: Vec<CursorRow>,
        observed_time_unix_nano: u64,
        max_batch_bytes: u64,
    ) -> Result<Option<EncodedPage>, OtlpMappingError> {
        let result = self.encode_rows_inner(
            rows,
            observed_time_unix_nano,
            max_batch_bytes,
            MAX_NATIVE_BINARY_BYTES,
        );
        self.finish_scratch(result.is_err());
        result
    }

    fn finish_scratch(&mut self, failed: bool) {
        // Builders are page-local and transfer their arrays downstream. Zero the
        // only reusable row buffer so customer values do not survive a page.
        self.body_scratch.fill(0);
        self.body_scratch.clear();
        if failed || self.body_scratch.capacity() > MAX_RETAINED_BODY_BYTES {
            self.release_scratch();
        }
    }

    fn encode_rows_inner(
        &mut self,
        rows: Vec<CursorRow>,
        observed_time_unix_nano: u64,
        max_batch_bytes: u64,
        max_binary_bytes: usize,
    ) -> Result<Option<EncodedPage>, OtlpMappingError> {
        if rows.is_empty() {
            return Ok(None);
        }
        let mut logs = LogsRecordBatchBuilder::new();
        let mut attributes = StrKeysAttributesRecordBatchBuilder::<u16>::new();
        let mut resource = StrKeysAttributesRecordBatchBuilder::<u16>::new();
        let mut candidate = None;
        let mut row_count = 0;
        let mut body_bytes = 0_usize;
        let mut encoded_bytes = 0;
        let mut records_wire_bytes = 0_usize;
        let mut event_time_fallbacks = 0_usize;
        let total_rows = rows.len();
        let snapshot = matches!(rows[0].cursor, Cursor::Snapshot);
        if rows
            .iter()
            .any(|row| matches!(row.cursor, Cursor::Snapshot) != snapshot)
        {
            return Err(OtlpMappingError::MixedSnapshotCursors);
        }

        for cursor_row in rows {
            let values = &cursor_row.row.values;
            if values.len() != self.mapping.columns.len() {
                return Err(OtlpMappingError::ColumnCount);
            }
            let (time, used_event_time_fallback) =
                row_event_time(values, &self.mapping, observed_time_unix_nano)?;
            let mut kvlist_bytes = 0_usize;
            for (key_len, value) in self.mapping.key_lengths.iter().zip(values) {
                kvlist_bytes = kvlist_bytes.saturating_add(wire_len(
                    key_len.saturating_add(wire_len(cell_any_len(value)?)),
                ));
            }
            let record_bytes = self
                .record_static_bytes
                .saturating_add(if time == 0 { 0 } else { 9 })
                .saturating_add(if observed_time_unix_nano == 0 { 0 } else { 9 })
                .saturating_add(wire_len(wire_len(kvlist_bytes)));
            let next_records_wire_bytes = records_wire_bytes.saturating_add(wire_len(record_bytes));
            let scope_bytes = self
                .scope_static_bytes
                .saturating_add(next_records_wire_bytes);
            let resource_bytes = self
                .resource_static_bytes
                .saturating_add(wire_len(scope_bytes));
            let candidate_size = wire_len(resource_bytes);
            if u64::try_from(candidate_size).unwrap_or(u64::MAX) > max_batch_bytes {
                if snapshot {
                    return Err(OtlpMappingError::SnapshotByteLimit {
                        limit: max_batch_bytes,
                    });
                }
                if row_count == 0 {
                    return Err(OtlpMappingError::OversizedFirstRow {
                        encoded_bytes: candidate_size,
                        limit: max_batch_bytes,
                    });
                }
                break;
            }
            // Configured pages have at most 10,000 rows. Guard the public
            // encoder too, rather than truncating IDs for an unchecked caller.
            let id = u16::try_from(row_count).map_err(|_| OtlpMappingError::RecordIdLimit)?;
            if row_count == 0 {
                // Resource and log attributes use separate string dictionaries.
                // Count resource values once when distinct; that bound also
                // covers the log dictionary's single repeated source value.
                // Admission precedes allocation, preserving oversized-row errors.
                let system = self.system.as_str();
                _ = system
                    .len()
                    .checked_add(if self.source_id == system {
                        0
                    } else {
                        self.source_id.len()
                    })
                    .filter(|&bytes| bytes <= max_binary_bytes)
                    .ok_or(OtlpMappingError::NativeBinaryLimit)?;
                for (key, value) in [
                    ("db.system.name", system),
                    (SOURCE_ID_ATTRIBUTE, self.source_id.as_str()),
                ] {
                    resource.append_key(key);
                    resource.any_values_builder.append_str(value.as_bytes());
                    resource.append_parent_id(&0);
                }
            }
            self.body_scratch.fill(0);
            self.body_scratch.clear();
            let mut serializer =
                serde_cbor::Serializer::new(serde_cbor::ser::IoWrite::new(&mut self.body_scratch));
            RowBody(&self.mapping.columns, values).serialize(&mut serializer)?;
            // Binary dictionaries have signed 32-bit offsets. Sum before
            // deduplication to bound every possible dictionary layout, including
            // unchecked public callers with a ceiling above the configured 256MiB.
            body_bytes = body_bytes
                .checked_add(self.body_scratch.len())
                .filter(|&bytes| bytes <= max_binary_bytes)
                .ok_or(OtlpMappingError::NativeBinaryLimit)?;
            logs.body.append_map(&self.body_scratch);
            logs.append_id(Some(id));
            logs.append_time_unix_nano(time as i64);
            logs.append_observed_time_unix_nano(observed_time_unix_nano as i64);
            logs.append_severity_number(Some(9));
            logs.append_severity_text(Some(b"INFO"));
            logs.append_flags(None);
            logs.append_trace_id(None)?;
            logs.append_span_id(None)?;
            logs.append_event_name(Some(b"database.query.row"));
            for key in [SOURCE_ID_ATTRIBUTE, QUERY_NAME_ATTRIBUTE] {
                attributes.append_key(key);
                attributes
                    .any_values_builder
                    .append_str(self.source_id.as_bytes());
                attributes.append_parent_id(&id);
            }
            row_count += 1;
            event_time_fallbacks =
                event_time_fallbacks.saturating_add(usize::from(used_event_time_fallback));
            records_wire_bytes = next_records_wire_bytes;
            encoded_bytes = candidate_size;
            candidate = Some(cursor_row.cursor);
        }

        let candidate = candidate.ok_or(OtlpMappingError::MissingCandidate)?;
        logs.resource.append_id_n(0, row_count);
        logs.resource.append_schema_url_n(None, row_count);
        logs.resource
            .append_dropped_attributes_count_n(0, row_count);
        logs.scope.append_id_n(0, row_count);
        logs.scope
            .append_name_n(Some(DATABASE_SCOPE.as_bytes()), row_count);
        logs.scope
            .append_version_n(Some(env!("CARGO_PKG_VERSION").as_bytes()), row_count);
        logs.scope.append_dropped_attributes_count_n(0, row_count);
        logs.append_schema_url_n(None, row_count);
        logs.append_dropped_attributes_count_n(0, row_count);
        let mut records = OtapArrowRecords::Logs(Logs::default());
        records.set(ArrowPayloadType::Logs, logs.finish()?)?;
        records.set(ArrowPayloadType::ResourceAttrs, resource.finish()?)?;
        records.set(ArrowPayloadType::LogAttrs, attributes.finish()?)?;
        Ok(Some(EncodedPage {
            pdata: OtapPdata::new_todo_context(records.into()),
            candidate,
            row_count,
            encoded_bytes,
            deferred_rows: total_rows.saturating_sub(row_count),
            event_time_fallbacks,
        }))
    }
}

/// One native OTAP page plus the cursor of its last emitted row.
pub struct EncodedPage {
    /// Native OTAP Arrow logs payload, without intermediate OTLP serialization.
    pub pdata: OtapPdata,
    /// Cursor of the last row actually included in `pdata`.
    pub candidate: Cursor,
    /// Number of database rows encoded into `pdata`.
    pub row_count: usize,
    /// Exact equivalent serialized OTLP size used for admission, not Arrow
    /// retained memory, IPC size, or downstream transport bytes.
    pub encoded_bytes: usize,
    /// Number of fetched rows deferred to the next poll by the byte ceiling.
    pub deferred_rows: usize,
    /// Records that used observation time because source event time could not
    /// fit OTLP's unsigned nanosecond range.
    pub event_time_fallbacks: usize,
}

impl fmt::Debug for EncodedPage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncodedPage")
            .field("pdata", &"<redacted>")
            .field("candidate", &self.candidate)
            .field("row_count", &self.row_count)
            .field("encoded_bytes", &self.encoded_bytes)
            .field("deferred_rows", &self.deferred_rows)
            .field("event_time_fallbacks", &self.event_time_fallbacks)
            .finish()
    }
}

/// Encodes a complete snapshot or the largest fitting non-empty keyset prefix.
///
/// Snapshots must fit in full; an oversized snapshot returns an error with no
/// partial payload. For keysets, rows beyond the ceiling are deferred rather than dropped,
/// and the returned candidate always comes from the last row actually encoded.
/// A complete empty page returns `None`; an incomplete empty page returns
/// [`OtlpMappingError::EmptyIncompletePage`] because it cannot advance a cursor
/// or prove exhaustion. A first row that alone exceeds the ceiling is an
/// explicit error so no row is silently skipped.
/// Incomplete snapshots are rejected before creating a payload or candidate.
pub fn encode_page(
    page: QueryPage,
    system: DatabaseSystem,
    source_id: &str,
    output: &OutputConfig,
    observed_time_unix_nano: u64,
    max_batch_bytes: u64,
) -> Result<Option<EncodedPage>, OtlpMappingError> {
    validate_page_completion(&page)?;
    let QueryPage { columns, rows, .. } = page;
    if rows.is_empty() {
        validate_mapping(&columns, output)?;
        return Ok(None);
    }
    OtlpPageEncoder::new(system, source_id.to_owned(), output.clone(), columns)?.encode_rows(
        rows,
        observed_time_unix_nano,
        max_batch_bytes,
    )
}

fn validate_page_completion(page: &QueryPage) -> Result<(), OtlpMappingError> {
    if page.completion == super::QueryCompletion::Incomplete && page.is_empty() {
        return Err(OtlpMappingError::EmptyIncompletePage);
    }
    if page.completion == super::QueryCompletion::Incomplete
        && page
            .rows
            .iter()
            .any(|row| matches!(row.cursor, Cursor::Snapshot))
    {
        return Err(OtlpMappingError::IncompleteSnapshot);
    }
    Ok(())
}

// All nested fields here have one-byte protobuf tags. Saturation propagates
// through every envelope level and fails the finite configured byte ceiling.
fn wire_len(len: usize) -> usize {
    1_usize
        .saturating_add(prost::encoding::encoded_len_varint(len as u64))
        .saturating_add(len)
}

fn nonempty_string_len(value: &str) -> usize {
    if value.is_empty() {
        0
    } else {
        wire_len(value.len())
    }
}

fn string_attribute_len(key: &str, value: &str) -> usize {
    wire_len(nonempty_string_len(key).saturating_add(wire_len(wire_len(value.len()))))
}

fn cell_any_len(value: &CellValue) -> Result<usize, OtlpMappingError> {
    Ok(match value {
        CellValue::Null => 0,
        CellValue::Bool(_) => 2,
        CellValue::Int64(value) => 1 + prost::encoding::encoded_len_varint(*value as u64),
        CellValue::UInt64(value) if *value <= i64::MAX as u64 => {
            1 + prost::encoding::encoded_len_varint(*value)
        }
        CellValue::UInt64(value) => wire_len(value.to_string().len()),
        CellValue::Float64(value) if value.is_finite() => 9,
        CellValue::Float64(_) => return Err(OtlpMappingError::NonFiniteFloat),
        CellValue::Bytes(value) => wire_len(value.len()),
        CellValue::String(value)
        | CellValue::Decimal(value)
        | CellValue::Timestamp(value)
        | CellValue::TimestampTz(value)
        | CellValue::NativeTimestampBeforeEpoch(value)
        | CellValue::Interval(value) => wire_len(value.len()),
    })
}

struct Cell<'a>(&'a CellValue);

impl Serialize for Cell<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            CellValue::Null => serializer.serialize_none(),
            CellValue::Bool(value) => serializer.serialize_bool(*value),
            CellValue::Int64(value) => serializer.serialize_i64(*value),
            CellValue::UInt64(value) if *value <= i64::MAX as u64 => {
                serializer.serialize_i64(*value as i64)
            }
            CellValue::UInt64(value) => serializer.serialize_str(&value.to_string()),
            CellValue::Float64(value) => serializer.serialize_f64(*value),
            CellValue::Bytes(value) => serializer.serialize_bytes(value),
            CellValue::String(value)
            | CellValue::Decimal(value)
            | CellValue::Timestamp(value)
            | CellValue::TimestampTz(value)
            | CellValue::NativeTimestampBeforeEpoch(value)
            | CellValue::Interval(value) => serializer.serialize_str(value),
        }
    }
}

struct RowBody<'a>(&'a [ColumnMetadata], &'a [CellValue]);

impl Serialize for RowBody<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Match pdata's native ordered CBOR KeyValueList representation; do not
        // use a sorted map or JSON, which would change order or scalar types.
        let mut map = serializer.serialize_map(None)?;
        for (column, value) in self.0.iter().zip(self.1) {
            map.serialize_entry(&column.name, &Cell(value))?;
        }
        map.end()
    }
}

fn row_event_time(
    values: &[CellValue],
    mapping: &MappingPlan,
    observed: u64,
) -> Result<(u64, bool), OtlpMappingError> {
    if let Some(index) = mapping.timestamp_index {
        let value = &values[index];
        if !matches!(value, CellValue::Null) {
            let time = parse_event_time(value, &mapping.columns[index].name)?;
            return Ok((time.unwrap_or(observed), time.is_none()));
        }
    }
    Ok((observed, false))
}

#[cfg(test)]
fn row_to_record(
    row: Row,
    mapping: &MappingPlan,
    source_id: &str,
    observed_time_unix_nano: u64,
) -> Result<(LogRecord, bool), OtlpMappingError> {
    let columns = &mapping.columns;
    if row.values.len() != columns.len() {
        return Err(OtlpMappingError::ColumnCount);
    }
    let mut body = Vec::with_capacity(columns.len());
    let attributes = vec![
        KeyValue {
            key: SOURCE_ID_ATTRIBUTE.to_owned(),
            value: Some(string_value(source_id)),
        },
        KeyValue {
            key: QUERY_NAME_ATTRIBUTE.to_owned(),
            // The Oracle receiver has one query per source, so its stable
            // source_id is also the unambiguous query identity.
            value: Some(string_value(source_id)),
        },
    ];
    let mut event_time = None;
    let mut used_event_time_fallback = false;
    if let Some(index) = mapping.timestamp_index {
        let value = &row.values[index];
        if !matches!(value, CellValue::Null) {
            event_time = parse_event_time(value, &columns[index].name)?;
            used_event_time_fallback = event_time.is_none();
        }
    }
    for (column, value) in columns.iter().zip(row.values) {
        body.push(KeyValue {
            key: column.name.clone(),
            value: Some(cell_to_any(value)?),
        });
    }
    Ok((
        LogRecord {
            time_unix_nano: event_time.unwrap_or(observed_time_unix_nano),
            observed_time_unix_nano,
            severity_number: SeverityNumber::Info as i32,
            severity_text: "INFO".to_owned(),
            body: Some(AnyValue {
                value: Some(any_value::Value::KvlistValue(KeyValueList { values: body })),
            }),
            attributes,
            event_name: "database.query.row".to_owned(),
            ..Default::default()
        },
        used_event_time_fallback,
    ))
}

#[cfg(test)]
fn cell_to_any(value: CellValue) -> Result<AnyValue, OtlpMappingError> {
    // Precision-sensitive SQL values remain text unless OTLP has an exact
    // scalar representation. In particular, OTLP has no unsigned integer or
    // decimal attribute type.
    Ok(match value {
        CellValue::Null => AnyValue::default(),
        CellValue::Bool(value) => AnyValue {
            value: Some(any_value::Value::BoolValue(value)),
        },
        CellValue::Int64(value) => int_value(value),
        CellValue::UInt64(value) => i64::try_from(value)
            .map(int_value)
            .unwrap_or_else(|_| string_value(value.to_string())),
        CellValue::Float64(value) if value.is_finite() => AnyValue {
            value: Some(any_value::Value::DoubleValue(value)),
        },
        CellValue::Float64(_) => return Err(OtlpMappingError::NonFiniteFloat),
        CellValue::Bytes(value) => AnyValue {
            value: Some(any_value::Value::BytesValue(value)),
        },
        CellValue::Decimal(value)
        | CellValue::String(value)
        | CellValue::Timestamp(value)
        | CellValue::TimestampTz(value)
        | CellValue::NativeTimestampBeforeEpoch(value)
        | CellValue::Interval(value) => string_value(value),
    })
}

fn parse_event_time(value: &CellValue, column: &str) -> Result<Option<u64>, OtlpMappingError> {
    let text = match value {
        CellValue::NativeTimestampBeforeEpoch(_) => return Ok(None),
        CellValue::Timestamp(value) | CellValue::TimestampTz(value) | CellValue::String(value) => {
            value
        }
        _ => {
            return Err(OtlpMappingError::InvalidEventTimeType {
                column: column.to_owned(),
            });
        }
    };
    let timestamp =
        parse_utc_timestamp(text).map_err(|source| OtlpMappingError::InvalidEventTime {
            column: column.to_owned(),
            source,
        })?;
    Ok(timestamp_to_nanos(timestamp))
}

/// Parses supported timestamp representations for both progress and event time.
pub(crate) fn parse_utc_timestamp(text: &str) -> Result<DateTime<Utc>, chrono::ParseError> {
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(text) {
        return Ok(timestamp.with_timezone(&Utc));
    }
    if let Ok(timestamp) = DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f %:z") {
        return Ok(timestamp.with_timezone(&Utc));
    }
    // The adapter must establish the UTC meaning of timezone-less values;
    // interpreting them must never depend on the collector host's timezone.
    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f"))
        .or_else(|_| {
            NaiveDate::parse_from_str(text, "%Y-%m-%d").map(|date| date.and_time(NaiveTime::MIN))
        })
        .map(|timestamp| timestamp.and_utc())
}

fn timestamp_to_nanos(timestamp: DateTime<Utc>) -> Option<u64> {
    // OTLP reserves zero for an unknown event time. Like out-of-range values,
    // the exact epoch is preserved in the body and falls back to observation time.
    u64::try_from(timestamp.timestamp())
        .ok()
        .and_then(|seconds| seconds.checked_mul(1_000_000_000))
        .and_then(|nanos| nanos.checked_add(u64::from(timestamp.timestamp_subsec_nanos())))
        .filter(|&nanos| nanos != 0)
}

#[cfg(test)]
fn string_value(value: impl Into<String>) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(value.into())),
    }
}

#[cfg(test)]
fn int_value(value: i64) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::IntValue(value)),
    }
}

#[cfg(test)]
pub(crate) fn roundtrip_bytes(pdata: &OtapPdata) -> Vec<u8> {
    use otel_arrow_dfe_pdata::otlp::{ProtoBuffer, ProtoBytesEncoder, logs::LogsProtoBytesEncoder};
    let payload = pdata.payload_ref();
    assert!(
        payload.encoded_bytes().is_none(),
        "must not stage OTLP bytes"
    );
    let mut records = payload.otap_ref().expect("native OTAP Arrow").clone();
    assert!(matches!(records, OtapArrowRecords::Logs(_)));
    let mut buffer = ProtoBuffer::default();
    LogsProtoBytesEncoder::new()
        .encode(&mut records, &mut buffer)
        .expect("Arrow to OTLP");
    buffer.as_ref().to_vec()
}

/// Database-row to OTLP conversion failure.
#[derive(Debug, thiserror::Error)]
pub enum OtlpMappingError {
    /// An unchecked page exceeds the native Arrow binary offset capacity.
    #[error("database page exceeds the native OTAP binary value byte capacity")]
    NativeBinaryLimit,
    /// A caller bypassed the configured page bound and exhausted OTAP log IDs.
    #[error("database page exceeds the native OTAP log ID limit")]
    RecordIdLimit,
    /// Native Arrow array construction failed.
    #[error("database Arrow construction failed")]
    Arrow(#[from] otel_arrow_dfe_pdata::arrow::error::ArrowError),
    /// Native OTAP batch assembly failed.
    #[error("database OTAP assembly failed")]
    Otap(#[from] otel_arrow_dfe_pdata::error::Error),
    /// Native structured-body serialization failed.
    #[error("database structured body serialization failed")]
    Body(#[from] serde_cbor::Error),
    /// An empty page neither proves exhaustion nor retains a resumable cursor.
    #[error("database query returned an empty incomplete page")]
    EmptyIncompletePage,
    /// An adapter returned a snapshot prefix without proving result exhaustion.
    #[error("database query returned an incomplete snapshot")]
    IncompleteSnapshot,
    /// A snapshot cannot defer a row prefix without a resumable position.
    #[error("complete snapshot exceeds the {limit}-byte query.max_batch_bytes limit")]
    SnapshotByteLimit {
        /// Configured serialized-byte ceiling.
        limit: u64,
    },
    /// A page mixed no-position markers with ordered source positions.
    #[error("snapshot and keyset cursors cannot be mixed in one page")]
    MixedSnapshotCursors,
    /// Live metadata contains duplicate normalized names.
    #[error("result metadata contains duplicate column '{name}'")]
    DuplicateColumn {
        /// Duplicate result column.
        name: String,
    },
    /// Output configuration references an absent result column.
    #[error("configured output column '{name}' is not present in result metadata")]
    UnknownColumn {
        /// Missing result column.
        name: String,
    },
    /// Row width does not match the inspected result metadata.
    #[error("database row value count does not match its result metadata")]
    ColumnCount,
    /// A float cannot be represented in OTLP.
    #[error("non-finite floating-point values are not supported")]
    NonFiniteFloat,
    /// Configured event-time column has an unsupported type.
    #[error("event-time column '{column}' is not a date, timestamp, or string")]
    InvalidEventTimeType {
        /// Configured result column.
        column: String,
    },
    /// Live metadata reports an unsupported event-time source type.
    #[error("event-time column '{column}' has unsupported source type '{source_type}'")]
    InvalidEventTimeMetadata {
        /// Configured result column.
        column: String,
        /// Adapter-reported source type.
        source_type: String,
    },
    /// Configured event-time text is invalid.
    #[error("event-time column '{column}' contains an invalid timestamp")]
    InvalidEventTime {
        /// Configured result column.
        column: String,
        /// Timestamp parsing failure.
        #[source]
        source: chrono::ParseError,
    },
    /// The first row alone exceeds the configured encoded-byte ceiling.
    #[error(
        "the first database row encodes to {encoded_bytes} bytes, exceeding the {limit}-byte query.max_batch_bytes limit"
    )]
    OversizedFirstRow {
        /// Exact serialized size of the single-row payload.
        encoded_bytes: usize,
        /// Configured encoded-byte ceiling.
        limit: u64,
    },
    /// A non-empty page produced no candidate cursor.
    #[error("a non-empty database page produced no candidate cursor")]
    MissingCandidate,
}

#[cfg(test)]
mod cache_tests {
    use super::*;

    fn columns() -> Vec<ColumnMetadata> {
        vec![ColumnMetadata {
            name: "PAYLOAD".to_owned(),
            source_type: "VARCHAR2".to_owned(),
            nullable: true,
        }]
    }

    fn encoder() -> OtlpPageEncoder {
        OtlpPageEncoder::new(
            DatabaseSystem::Oracle,
            "source".to_owned(),
            OutputConfig::default(),
            columns(),
        )
        .expect("encoder")
    }

    fn page(values: Vec<CellValue>) -> QueryPage {
        QueryPage {
            completion: super::super::QueryCompletion::Complete,
            columns: columns(),
            rows: values
                .into_iter()
                .map(|value| CursorRow {
                    row: Row {
                        values: vec![value],
                    },
                    cursor: Cursor::composite("2026-01-01T00:00:00Z".to_owned(), 1),
                })
                .collect(),
        }
    }

    /// Scenario: Successive pages share the same complete result metadata.
    /// Guarantees: The schema plan and bounded, zeroed body scratch are reused, with no rows retained.
    #[test]
    fn stable_schema_reuses_plan_and_record_storage() {
        let mut encoder = encoder();
        let schema = encoder.mapping.columns.as_ptr();
        _ = encoder
            .encode_page(page(vec![CellValue::String("first!".to_owned())]), 1, 4096)
            .expect("first page");
        let storage = encoder.body_scratch.as_ptr();
        _ = encoder
            .encode_page(page(vec![CellValue::String("second".to_owned())]), 2, 4096)
            .expect("second page");
        assert!(std::ptr::eq(schema, encoder.mapping.columns.as_ptr()));
        assert!(std::ptr::eq(storage, encoder.body_scratch.as_ptr()));
        assert!(encoder.body_scratch.is_empty());
    }

    /// Scenario: Conversion fails after a prior row has been admitted into the envelope.
    /// Guarantees: No accepted-prefix payload remains cached after the error.
    #[test]
    fn conversion_error_clears_cached_row_payloads() {
        let mut encoder = encoder();
        assert!(matches!(
            encoder.encode_page(
                page(vec![
                    CellValue::String("customer payload".to_owned()),
                    CellValue::Float64(f64::NAN),
                ]),
                1,
                4096,
            ),
            Err(OtlpMappingError::NonFiniteFloat)
        ));
        assert_eq!(encoder.body_scratch.capacity(), 0);
    }

    /// Scenario: A one-off encoded row requires more than the retained body scratch limit.
    /// Guarantees: The encoder discards scratch capacity above its fixed retention bound.
    #[test]
    fn oversized_record_storage_is_not_retained() {
        let mut encoder = encoder();
        let encoded = encoder
            .encode_page(
                page(vec![CellValue::String(
                    "x".repeat(MAX_RETAINED_BODY_BYTES + 1),
                )]),
                1,
                u64::MAX,
            )
            .expect("large row")
            .expect("one row");
        assert_eq!(encoded.row_count, 1);
        assert_eq!(encoder.body_scratch.capacity(), 0);
        assert!(
            encoder
                .encode_page(page(Vec::new()), 1, 4096)
                .expect("empty page")
                .is_none()
        );
        assert_eq!(encoder.body_scratch.capacity(), 0);
    }

    /// Scenario: A cached encoder receives invalid replacement metadata or an incomplete snapshot.
    /// Guarantees: Pre-conversion errors release retained scratch without poisoning the last valid schema.
    #[test]
    fn validation_errors_release_scratch_and_preserve_schema() {
        let mut encoder = encoder();
        for invalid_schema in [true, false] {
            _ = encoder
                .encode_page(page(vec![CellValue::String("warm".into())]), 1, 4096)
                .unwrap();
            assert!(encoder.retained_scratch_bytes() > 0);
            let mut invalid = page(vec![CellValue::Null]);
            if invalid_schema {
                invalid.columns.push(invalid.columns[0].clone());
            } else {
                invalid.completion = super::super::QueryCompletion::Incomplete;
                invalid.rows[0].cursor = Cursor::Snapshot;
            }
            assert!(encoder.encode_page(invalid, 1, 4096).is_err());
            assert_eq!(encoder.retained_scratch_bytes(), 0);
            assert_eq!(encoder.mapping.columns, columns());
            assert_eq!(
                encoder
                    .encode_page(page(vec![CellValue::Null]), 2, 4096)
                    .unwrap()
                    .unwrap()
                    .row_count,
                1
            );
        }
    }

    /// Scenario: Payload lengths cross protobuf length-prefix boundaries.
    /// Guarantees: Equivalent admission sizes and Arrow roundtrips match the independent Prost oracle.
    #[test]
    fn cached_sizes_match_generated_protobuf_encoding() {
        for size in [0, 1, 127, 128, 16_383, 16_384] {
            let mut encoder = encoder();
            let page = page(vec![CellValue::String("x".repeat(size))]);
            let expected = oracle(&page, 1);
            let encoded = encoder
                .encode_page(page, 1, u64::MAX)
                .expect("encode")
                .expect("one row");
            assert_eq!(encoded.encoded_bytes, expected.encoded_len());
            assert_eq!(
                LogsData::decode(roundtrip_bytes(&encoded.pdata).as_slice()).unwrap(),
                expected
            );
        }
    }

    /// Scenario: A row contains every SQL cell representation and scalar edge case.
    /// Guarantees: Native Arrow preserves field order, types, exact text/binary, negative zero and OTLP admission length.
    #[test]
    fn native_cells_match_protobuf_oracle() {
        let values = vec![
            CellValue::Null,
            CellValue::Bool(false),
            CellValue::Bool(true),
            CellValue::Int64(i64::MIN),
            CellValue::Int64(0),
            CellValue::Int64(i64::MAX),
            CellValue::UInt64(0),
            CellValue::UInt64(i64::MAX as u64),
            CellValue::UInt64(i64::MAX as u64 + 1),
            CellValue::UInt64(u64::MAX),
            CellValue::Float64(-0.0),
            CellValue::Float64(f64::MIN_POSITIVE),
            CellValue::Float64(f64::MAX),
            CellValue::Bytes(Vec::new()),
            CellValue::Bytes(vec![0, 128, 255]),
            CellValue::String(String::new()),
            CellValue::String("text\u{1f600}".into()),
            CellValue::Decimal("-12345678901234567890.000000000123".into()),
            CellValue::Timestamp("2026-01-01 00:00:00.123456789".into()),
            CellValue::TimestampTz("2026-01-01T00:00:00.123456789+05:30".into()),
            CellValue::NativeTimestampBeforeEpoch("0001-01-01 00:00:00 BC".into()),
            CellValue::Interval("-123 00:00:00.123456789".into()),
        ];
        let mut input = page(Vec::new());
        input.columns = values
            .iter()
            .enumerate()
            .map(|(index, _)| ColumnMetadata {
                name: if index == 0 {
                    String::new()
                } else {
                    format!("field_{index}")
                },
                source_type: "VARCHAR2".into(),
                nullable: true,
            })
            .collect();
        input.rows = vec![CursorRow {
            row: Row { values },
            cursor: Cursor::Snapshot,
        }];
        for observed in [0, 1, i64::MAX as u64, u64::MAX] {
            let expected = oracle(&input, observed);
            let mut encoder = OtlpPageEncoder::new(
                DatabaseSystem::Oracle,
                "source".into(),
                OutputConfig::default(),
                input.columns.clone(),
            )
            .unwrap();
            let encoded = encoder
                .encode_page(input.clone(), observed, u64::MAX)
                .unwrap()
                .unwrap();
            assert_eq!(encoded.encoded_bytes, expected.encoded_len());
            let actual = LogsData::decode(roundtrip_bytes(&encoded.pdata).as_slice()).unwrap();
            assert_eq!(actual, expected);
            let Some(any_value::Value::KvlistValue(body)) = &actual.resource_logs[0].scope_logs[0]
                .log_records[0]
                .body
                .as_ref()
                .unwrap()
                .value
            else {
                panic!("structured body");
            };
            let Some(any_value::Value::DoubleValue(value)) =
                body.values[10].value.as_ref().unwrap().value
            else {
                panic!("double");
            };
            assert_eq!(value.to_bits(), (-0.0_f64).to_bits());
        }
    }

    /// Scenario: A configured maximum-size page uses a distinct log ID for every row.
    /// Guarantees: All 10,000 rows and their attributes roundtrip without ID truncation or aliasing.
    #[test]
    fn configured_maximum_rows_preserve_ids_and_attributes() {
        let input = page((0..10_000).map(CellValue::Int64).collect());
        let expected = oracle(&input, 123);
        let encoded = encoder()
            .encode_page(input, 123, u64::MAX)
            .unwrap()
            .unwrap();
        assert_eq!(encoded.row_count, 10_000);
        assert_eq!(encoded.encoded_bytes, expected.encoded_len());
        assert_eq!(
            LogsData::decode(roundtrip_bytes(&encoded.pdata).as_slice()).unwrap(),
            expected
        );
    }

    /// Scenario: An unchecked caller exceeds the 16-bit native log ID space.
    /// Guarantees: Encoding fails explicitly, drops partial output and scratch, and recovers on the next page.
    #[test]
    fn unchecked_record_id_overflow_is_recoverable() {
        let mut encoder = encoder();
        let input = page(vec![CellValue::Null; usize::from(u16::MAX) + 2]);
        assert!(matches!(
            encoder.encode_page(input, 123, u64::MAX),
            Err(OtlpMappingError::RecordIdLimit)
        ));
        assert_eq!(encoder.retained_scratch_bytes(), 0);
        assert_eq!(
            encoder
                .encode_page(page(vec![CellValue::Int64(1)]), 123, 4096)
                .unwrap()
                .unwrap()
                .row_count,
            1
        );
    }

    /// Scenario: Admitted distinct structured bodies reach or exceed Arrow's physical byte capacity.
    /// Guarantees: Exact fit succeeds, one byte over returns an error without a prefix, and scratch/schema recover.
    #[test]
    fn native_body_offset_boundary_is_recoverable() {
        let input = page(vec![
            CellValue::String("first!".into()),
            CellValue::String("second".into()),
        ]);
        let body_bytes: usize = input
            .rows
            .iter()
            .map(|row| {
                serde_cbor::to_vec(&RowBody(&input.columns, &row.row.values))
                    .unwrap()
                    .len()
            })
            .sum();
        let mut encoder = encoder();
        let expected = oracle(&input, 123);
        let exact = encoder
            .encode_page_with_binary_limit(input.clone(), 123, u64::MAX, body_bytes)
            .unwrap()
            .unwrap();
        assert_eq!(exact.row_count, 2);
        assert_eq!(exact.encoded_bytes, expected.encoded_len());
        assert_eq!(
            LogsData::decode(roundtrip_bytes(&exact.pdata).as_slice()).unwrap(),
            expected
        );
        assert!(matches!(
            encoder.encode_page_with_binary_limit(input, 123, u64::MAX, body_bytes - 1),
            Err(OtlpMappingError::NativeBinaryLimit)
        ));
        assert_eq!(encoder.retained_scratch_bytes(), 0);
        let next = page(vec![CellValue::Null]);
        let expected = oracle(&next, 456);
        let recovered = encoder.encode_page(next, 456, 4096).unwrap().unwrap();
        assert_eq!(recovered.row_count, 1);
        assert_eq!(recovered.encoded_bytes, expected.encoded_len());
        assert_eq!(
            LogsData::decode(roundtrip_bytes(&recovered.pdata).as_slice()).unwrap(),
            expected
        );
    }

    /// Scenario: Source identity values reach the resource dictionary limit, including a duplicate system value.
    /// Guarantees: Distinct values count once, exact fit works, admission errors take precedence, and capacity failures recover.
    #[test]
    fn native_identity_offset_boundary_preserves_admission_and_recovery() {
        let input = QueryPage {
            completion: super::super::QueryCompletion::Complete,
            columns: Vec::new(),
            rows: vec![CursorRow {
                row: Row { values: Vec::new() },
                cursor: Cursor::composite("2026-01-01T00:00:00Z".into(), 1),
            }],
        };
        for source in ["src", "oracle.db"] {
            let mut encoder = OtlpPageEncoder::new(
                DatabaseSystem::Oracle,
                source.into(),
                OutputConfig::default(),
                Vec::new(),
            )
            .unwrap();
            let limit = if source == "oracle.db" {
                9
            } else {
                9 + source.len()
            };
            let exact = encoder
                .encode_page_with_binary_limit(input.clone(), 123, u64::MAX, limit)
                .unwrap()
                .unwrap();
            let logs = LogsData::decode(roundtrip_bytes(&exact.pdata).as_slice()).unwrap();
            assert_eq!(exact.row_count, 1);
            assert_eq!(exact.encoded_bytes, logs.encoded_len());
            assert_eq!(
                logs.resource_logs[0].resource.as_ref().unwrap().attributes[1].value,
                Some(string_value(source))
            );
            assert!(matches!(
                encoder.encode_page_with_binary_limit(input.clone(), 123, 1, limit - 1),
                Err(OtlpMappingError::OversizedFirstRow { .. })
            ));
            assert!(matches!(
                encoder.encode_page_with_binary_limit(input.clone(), 123, u64::MAX, limit - 1),
                Err(OtlpMappingError::NativeBinaryLimit)
            ));
            assert_eq!(encoder.retained_scratch_bytes(), 0);
            let recovered = encoder
                .encode_page(input.clone(), 123, u64::MAX)
                .unwrap()
                .unwrap();
            assert_eq!(recovered.encoded_bytes, exact.encoded_bytes);
            assert_eq!(recovered.candidate, exact.candidate);
            assert_eq!(
                LogsData::decode(roundtrip_bytes(&recovered.pdata).as_slice()).unwrap(),
                logs
            );
        }
    }

    /// Scenario: Nested protobuf length calculations exceed addressable size.
    /// Guarantees: Every length-delimited envelope saturates instead of wrapping into a fitting byte budget.
    #[test]
    fn nested_wire_lengths_saturate() {
        for value in [usize::MAX, usize::MAX - 1, usize::MAX - 9] {
            assert_eq!(wire_len(wire_len(value)), usize::MAX);
        }
    }

    fn oracle(page: &QueryPage, observed: u64) -> LogsData {
        let mapping = MappingPlan::compile(page.columns.clone(), &OutputConfig::default()).unwrap();
        LogsData {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        KeyValue {
                            key: "db.system.name".into(),
                            value: Some(string_value("oracle.db")),
                        },
                        KeyValue {
                            key: SOURCE_ID_ATTRIBUTE.into(),
                            value: Some(string_value("source")),
                        },
                    ],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: DATABASE_SCOPE.into(),
                        version: env!("CARGO_PKG_VERSION").into(),
                        ..Default::default()
                    }),
                    log_records: page
                        .rows
                        .iter()
                        .map(|row| {
                            row_to_record(row.row.clone(), &mapping, "source", observed)
                                .unwrap()
                                .0
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }
}
