//! Source column names to destination column names, applied the same way at
//! plan time and at run time, including for columns a source reveals mid-run.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::error::{HaulError, Result};
use crate::naming::{NamingStyle, normalize};
use crate::system_columns::SystemColumns;

/// Remembers every name it has mapped, so two source columns that normalize to
/// the same destination name are caught instead of silently merged.
#[derive(Debug, Clone)]
pub struct ColumnMapper {
    style: NamingStyle,
    system: SystemColumns,
    table: String,
    by_source: HashMap<String, String>,
    by_destination: HashMap<String, String>,
}

impl ColumnMapper {
    /// `table` names the table in error messages.
    pub fn new(table: &str, style: NamingStyle, system: SystemColumns) -> Self {
        Self {
            style,
            system,
            table: table.to_string(),
            by_source: HashMap::new(),
            by_destination: HashMap::new(),
        }
    }

    /// Destination name for a source column.
    pub fn destination_name(&mut self, source: &str) -> Result<String> {
        if let Some(existing) = self.by_source.get(source) {
            return Ok(existing.clone());
        }
        let candidate = self.system.resolve_collision(&normalize(source, self.style));
        if let Some(other) = self.by_destination.get(&candidate) {
            return Err(HaulError::validation(format!(
                "columns {other:?} and {source:?} of {} both map to {candidate:?}",
                self.table
            ))
            .with_fix("Use `naming: source` for this pipeline, or rename one of the columns at the source."));
        }
        self.by_source.insert(source.to_string(), candidate.clone());
        self.by_destination.insert(candidate.clone(), source.to_string());
        Ok(candidate)
    }

    /// Renames every field of a batch, keeping types and metadata.
    pub fn map_batch(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|f| Ok(f.as_ref().clone().with_name(self.destination_name(f.name())?)))
            .collect::<Result<_>>()?;
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            batch.columns().to_vec(),
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::DataType;

    #[test]
    fn maps_names_consistently_and_detects_collisions() {
        let mut m = ColumnMapper::new("users", NamingStyle::Application, SystemColumns::default());
        assert_eq!(m.destination_name("firstName").unwrap(), "first_name");
        assert_eq!(m.destination_name("firstName").unwrap(), "first_name");
        let err = m.destination_name("first_name").unwrap_err();
        assert!(err.message.contains("firstName"));
        assert_eq!(m.destination_name("_haul_synced").unwrap(), "#_haul_synced");
    }

    #[test]
    fn renames_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("createdAt", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        let mut m = ColumnMapper::new("t", NamingStyle::Application, SystemColumns::default());
        let mapped = m.map_batch(&batch).unwrap();
        assert_eq!(mapped.schema().field(0).name(), "created_at");
    }
}
