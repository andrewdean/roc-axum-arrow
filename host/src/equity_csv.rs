use anyhow::{Context, Result, bail};
use arrow_array::{BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde::Deserialize;
use std::{cmp::Ordering, collections::HashMap, fs, path::Path, sync::Arc};

#[derive(Debug, Clone)]
pub struct EquityRow {
    pub instrument_id: i64,
    pub share_class: String,
    pub voting_rights: bool,
    pub par_value: f64,
    pub shares_outstanding: i64,
}

#[derive(Clone)]
pub struct EquityDataset {
    schema: Arc<Schema>,
    rows: Arc<Vec<EquityRow>>,
}

#[derive(Debug, Default, Deserialize)]
struct FilterEnvelope {
    #[serde(default)]
    voting: Option<String>,
    #[serde(default, rename = "gridQuery")]
    grid_query: Option<GridQueryPayload>,
}

#[derive(Debug, Default, Deserialize)]
struct GridQueryPayload {
    #[serde(default)]
    sort: Vec<SortSpec>,
    #[serde(default)]
    filter: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct SortSpec {
    col: String,
    dir: String,
}

impl EquityDataset {
    pub fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("instrument_id", DataType::Int64, false),
            Field::new("share_class", DataType::Utf8, false),
            Field::new("voting_rights", DataType::Boolean, false),
            Field::new("par_value", DataType::Float64, false),
            Field::new("shares_outstanding", DataType::Int64, false),
        ]))
    }

    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        let contents = fs::read_to_string(path_ref)
            .with_context(|| format!("failed to read equity CSV at {}", path_ref.display()))?;
        Self::from_csv_str(&contents)
    }

    pub fn from_csv_str(contents: &str) -> Result<Self> {
        let mut lines = contents.lines();
        let header = lines
            .next()
            .ok_or_else(|| anyhow::anyhow!("CSV file is empty"))?
            .trim();
        if header != "instrument_id,share_class,voting_rights,par_value,shares_outstanding" {
            bail!("unexpected CSV header: {header}");
        }

        let mut rows = Vec::new();
        for (idx, raw_line) in lines.enumerate() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split(',').collect();
            if parts.len() != 5 {
                bail!("invalid column count at CSV row {}: {}", idx + 2, line);
            }
            let instrument_id: i64 = parts[0]
                .trim()
                .parse()
                .with_context(|| format!("invalid instrument_id at row {}", idx + 2))?;
            let share_class = parts[1].trim().to_owned();
            let voting_rights: bool = parts[2]
                .trim()
                .parse()
                .with_context(|| format!("invalid voting_rights at row {}", idx + 2))?;
            let par_value: f64 = parts[3]
                .trim()
                .parse()
                .with_context(|| format!("invalid par_value at row {}", idx + 2))?;
            let shares_outstanding: i64 = parts[4]
                .trim()
                .parse()
                .with_context(|| format!("invalid shares_outstanding at row {}", idx + 2))?;

            rows.push(EquityRow {
                instrument_id,
                share_class,
                voting_rights,
                par_value,
                shares_outstanding,
            });
        }

        Ok(Self {
            schema: Self::schema(),
            rows: Arc::new(rows),
        })
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn arrow_schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }

    /// Applies the Roc-authorized `dataset` slice plus the JSON `filter` payload
    /// (voting rights + AG Grid sort/column filter model) and returns Arrow `RecordBatch`es.
    pub fn query_batches(
        &self,
        dataset: &str,
        filter_json: &str,
        batch_size: usize,
    ) -> Result<Vec<RecordBatch>> {
        let envelope: FilterEnvelope = if filter_json.trim().is_empty() {
            FilterEnvelope::default()
        } else {
            serde_json::from_str(filter_json).unwrap_or_default()
        };

        let voting_mode = envelope.voting.as_deref().unwrap_or("all");
        let grid_query = envelope.grid_query.unwrap_or_default();

        let mut matched: Vec<&EquityRow> = self
            .rows
            .iter()
            .filter(|row| matches_dataset(row, dataset))
            .filter(|row| matches_voting(row, voting_mode))
            .filter(|row| matches_grid_filters(row, &grid_query.filter))
            .collect();

        if !grid_query.sort.is_empty() {
            matched.sort_by(|a, b| compare_rows(a, b, &grid_query.sort));
        }

        let chunk_len = batch_size.max(1);
        let mut batches = Vec::with_capacity(matched.len().div_ceil(chunk_len));

        for chunk in matched.chunks(chunk_len) {
            let ids = Int64Array::from_iter_values(chunk.iter().map(|r| r.instrument_id));
            let classes = StringArray::from_iter_values(chunk.iter().map(|r| r.share_class.as_str()));
            let voting = BooleanArray::from_iter(chunk.iter().map(|r| Some(r.voting_rights)));
            let par = Float64Array::from_iter_values(chunk.iter().map(|r| r.par_value));
            let shares = Int64Array::from_iter_values(chunk.iter().map(|r| r.shares_outstanding));

            let batch = RecordBatch::try_new(
                self.schema.clone(),
                vec![
                    Arc::new(ids),
                    Arc::new(classes),
                    Arc::new(voting),
                    Arc::new(par),
                    Arc::new(shares),
                ],
            )?;
            batches.push(batch);
        }

        Ok(batches)
    }
}

fn matches_dataset(row: &EquityRow, dataset: &str) -> bool {
    match dataset {
        "" | "all" => true,
        "common" => row.share_class.eq_ignore_ascii_case("COMMON"),
        "preferred" => row.share_class.eq_ignore_ascii_case("PREFERRED"),
        "class_a" => row.share_class.eq_ignore_ascii_case("A"),
        "class_b" => row.share_class.eq_ignore_ascii_case("B"),
        _ => false,
    }
}

fn matches_voting(row: &EquityRow, voting: &str) -> bool {
    match voting {
        "" | "all" => true,
        "voting" => row.voting_rights,
        "non_voting" => !row.voting_rights,
        _ => true,
    }
}

fn matches_grid_filters(row: &EquityRow, filters: &HashMap<String, serde_json::Value>) -> bool {
    for (col, spec) in filters {
        if !matches_column_filter(row, col, spec) {
            return false;
        }
    }
    true
}

fn matches_column_filter(row: &EquityRow, col: &str, spec: &serde_json::Value) -> bool {
    if let Some(op) = spec.get("operator").and_then(|v| v.as_str()) {
        let c1 = spec
            .get("condition1")
            .map(|c| matches_single_condition(row, col, c))
            .unwrap_or(true);
        let c2 = spec
            .get("condition2")
            .map(|c| matches_single_condition(row, col, c))
            .unwrap_or(true);
        return if op.eq_ignore_ascii_case("OR") {
            c1 || c2
        } else {
            c1 && c2
        };
    }
    matches_single_condition(row, col, spec)
}

fn matches_single_condition(row: &EquityRow, col: &str, cond: &serde_json::Value) -> bool {
    let filter_type = cond
        .get("filterType")
        .and_then(|v| v.as_str())
        .unwrap_or("text");
    let op = cond
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("contains");

    if filter_type == "number" {
        let val = match col {
            "instrument_id" => row.instrument_id as f64,
            "par_value" => row.par_value,
            "shares_outstanding" => row.shares_outstanding as f64,
            _ => return true,
        };
        let target = match cond.get("filter").and_then(|v| v.as_f64()) {
            Some(n) => n,
            None => return true,
        };
        let target_to = cond.get("filterTo").and_then(|v| v.as_f64());
        return match op {
            "equals" => (val - target).abs() < 1e-9,
            "notEqual" => (val - target).abs() >= 1e-9,
            "lessThan" => val < target,
            "lessThanOrEqual" => val <= target,
            "greaterThan" => val > target,
            "greaterThanOrEqual" => val >= target,
            "inRange" => {
                if let Some(hi) = target_to {
                    val >= target && val <= hi
                } else {
                    val >= target
                }
            }
            _ => true,
        };
    }

    // Text / boolean filter fallback
    let field_str = match col {
        "instrument_id" => row.instrument_id.to_string(),
        "share_class" => row.share_class.clone(),
        "voting_rights" => row.voting_rights.to_string(),
        "par_value" => row.par_value.to_string(),
        "shares_outstanding" => row.shares_outstanding.to_string(),
        _ => return true,
    };
    let needle = match cond.get("filter").and_then(|v| v.as_str()) {
        Some(s) => s.to_lowercase(),
        None => return true,
    };
    let hay = field_str.to_lowercase();
    match op {
        "contains" => hay.contains(&needle),
        "notContains" => !hay.contains(&needle),
        "equals" => hay == needle,
        "notEqual" => hay != needle,
        "startsWith" => hay.starts_with(&needle),
        "endsWith" => hay.ends_with(&needle),
        _ => true,
    }
}

fn compare_rows(a: &EquityRow, b: &EquityRow, sort_specs: &[SortSpec]) -> Ordering {
    for spec in sort_specs {
        let ord = match spec.col.as_str() {
            "instrument_id" => a.instrument_id.cmp(&b.instrument_id),
            "share_class" => a.share_class.cmp(&b.share_class),
            "voting_rights" => a.voting_rights.cmp(&b.voting_rights),
            "par_value" => a
                .par_value
                .partial_cmp(&b.par_value)
                .unwrap_or(Ordering::Equal),
            "shares_outstanding" => a.shares_outstanding.cmp(&b.shares_outstanding),
            _ => Ordering::Equal,
        };
        if ord != Ordering::Equal {
            return if spec.dir.eq_ignore_ascii_case("desc") {
                ord.reverse()
            } else {
                ord
            };
        }
    }
    a.instrument_id.cmp(&b.instrument_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_CSV: &str = "\
instrument_id,share_class,voting_rights,par_value,shares_outstanding
1000000,COMMON,true,0.01,3671770211
1000004,PREFERRED,false,0.1,4015109413
1000008,B,true,5.0,91924672
1000009,A,true,1.0,3376464195
";

    #[test]
    fn parses_csv_and_slices_by_dataset() {
        let ds = EquityDataset::from_csv_str(SAMPLE_CSV).unwrap();
        assert_eq!(ds.len(), 4);

        let all_batches = ds.query_batches("all", "", 2).unwrap();
        assert_eq!(all_batches.len(), 2);
        assert_eq!(all_batches[0].num_rows(), 2);

        let pref_batches = ds.query_batches("preferred", "", 64).unwrap();
        assert_eq!(pref_batches.len(), 1);
        assert_eq!(pref_batches[0].num_rows(), 1);
    }

    #[test]
    fn filters_by_voting_and_sorts_descending() {
        let ds = EquityDataset::from_csv_str(SAMPLE_CSV).unwrap();
        let filter = r#"{"voting":"voting","gridQuery":{"sort":[{"col":"par_value","dir":"desc"}],"filter":{}}}"#;
        let batches = ds.query_batches("all", filter, 64).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);

        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        // par_value desc: 5.0 (1000008), 1.0 (1000009), 0.01 (1000000)
        assert_eq!(ids.value(0), 1000008);
        assert_eq!(ids.value(1), 1000009);
        assert_eq!(ids.value(2), 1000000);
    }

    #[test]
    fn loads_workspace_equity_csv() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../equity-000.csv");
        let ds = EquityDataset::load_from_path(&path).unwrap();
        assert_eq!(ds.len(), 255);
    }
}
