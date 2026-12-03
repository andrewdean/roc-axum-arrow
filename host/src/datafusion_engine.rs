//! Apache DataFusion 46 query engine for out-of-core Parquet scans, multi-table
//! joins, SQL-grade filter/sort/limit execution, group-by aggregation, and KPI /
//! VWAP / Notional summaries (`mode=summary`, `mode=aggregate`, `mode=paged`).
//!
//! Shares all query IR ADTs, SQL AST validation (`ReadOnlySql`), security typestates
//! (`ScopedSession`, `VerifiedPlan`, `DataFrameStage`), and aggregation execution
//! with `flight-server` via `query-core`.

use crate::{
    authz::{SQL_LOGICAL_TABLES, SqlTableScope, TableAccess},
    catalog::DataCatalog,
};
use anyhow::{Context, Result};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use datafusion::{
    datasource::{MemTable, ViewTable},
    logical_expr::{Expr, JoinType},
    prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext},
};
pub use query_core::{
    ColumnSelector, QuerySpec, ReadOnlySql, SQL_WORKBENCH_DATASET, ScopedSession, VerifiedPlan,
    aggregate_schema,
};
use query_core::{
    DataFrameStage, JoinKind, compile_ag_grid_filter, compile_predicate_expr,
    execute_group_aggregate, execute_kpi_aggregate, typed_col,
};
use serde::Serialize;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

const MAX_SQL_ROWS: usize = 50_000;

/// Returns true if the filter JSON requests a multi-table DataFusion join.
pub fn filter_has_join(filter_json: &str) -> bool {
    QuerySpec::parse_json(filter_json)
        .map(|spec| spec.has_join())
        .unwrap_or(false)
}

/// Strict read-only SQL validation guard delegating to `query-core`'s AST-based [`ReadOnlySql`].
pub fn validate_readonly_sql(raw: &str) -> Result<String> {
    Ok(ReadOnlySql::parse(raw)?.as_str().to_owned())
}

/// Extracts the raw SQL query from a `__sql__` ticket's filter JSON (`{"sql": "..."}`).
pub fn extract_sql_from_filter(filter_json: &str) -> Option<String> {
    QuerySpec::parse_json(filter_json).ok().and_then(|s| s.sql)
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnSchemaInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableSchemaInfo {
    pub name: String,
    pub rls_enforced: bool,
    pub cls_hidden_count: usize,
    pub columns: Vec<ColumnSchemaInfo>,
}

fn schema_columns(arrow_schema: &Schema) -> Vec<ColumnSchemaInfo> {
    arrow_schema
        .fields()
        .iter()
        .map(|f| ColumnSchemaInfo {
            name: f.name().clone(),
            data_type: format!("{}", f.data_type()),
            nullable: f.is_nullable(),
        })
        .collect()
}

#[derive(Clone)]
pub struct DataFusionEngine {
    data_dir: PathBuf,
}

impl DataFusionEngine {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
        }
    }

    fn new_context(&self) -> SessionContext {
        let mut cfg = SessionConfig::new()
            .with_batch_size(65_536)
            .with_information_schema(true);
        // Emit standard Arrow Utf8 (not Utf8View / IPC type 24) for full browser Arrow JS compatibility.
        cfg.options_mut().execution.parquet.schema_force_view_types = false;
        SessionContext::new_with_config(cfg)
    }

    async fn register_named_source(
        &self,
        ctx: &SessionContext,
        catalog: &DataCatalog,
        table_name: &str,
        source: &str,
    ) -> Result<Arc<Schema>> {
        if let Some(pq_path) = catalog.resolve_parquet_path(source)? {
            let path_str = pq_path
                .to_str()
                .with_context(|| format!("non-UTF8 parquet path: {}", pq_path.display()))?;
            ctx.register_parquet(table_name, path_str, ParquetReadOptions::default())
                .await
                .with_context(|| {
                    format!("DataFusion failed to register Parquet {}", pq_path.display())
                })?;
            let df = ctx.table(table_name).await?;
            return Ok(Arc::new(df.schema().as_arrow().clone()));
        }

        let cat = catalog.clone();
        let src = source.to_owned();
        let (schema, batches) =
            tokio::task::spawn_blocking(move || cat.cached_schema_and_batches(&src)).await??;
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table(table_name, Arc::new(mem))?;
        Ok(schema)
    }

    /// Builds a DataFrame for `source`, applying any declarative multi-table `join`
    /// first (dropping duplicate right join key columns cleanly so column names stay unique).
    async fn open_base_df(
        &self,
        ctx: &SessionContext,
        catalog: &DataCatalog,
        source: &str,
        spec: &QuerySpec,
    ) -> Result<(DataFrame, Arc<Schema>)> {
        let left_schema = self
            .register_named_source(ctx, catalog, "left_tbl", source)
            .await?;
        let left_df = ctx.table("left_tbl").await?;

        let Some(join_spec) = &spec.join else {
            return Ok((left_df, left_schema));
        };

        let right_schema = self
            .register_named_source(ctx, catalog, "right_tbl", &join_spec.right_dataset)
            .await?;
        let right_df = ctx.table("right_tbl").await?;

        let join_type = match join_spec.join_type {
            JoinKind::Left => JoinType::Left,
            JoinKind::Inner => JoinType::Inner,
        };

        let same_key_name = join_spec.left_key == join_spec.right_key;
        let right_key_alias = if same_key_name {
            format!("__r_{}", join_spec.right_key)
        } else {
            join_spec.right_key.clone()
        };

        let right_df = if same_key_name {
            let right_exprs: Vec<Expr> = right_schema
                .fields()
                .iter()
                .map(|f| {
                    let name = f.name();
                    if name == &join_spec.right_key {
                        typed_col(name).alias(&right_key_alias)
                    } else if left_schema.index_of(name).is_ok() {
                        typed_col(name).alias(format!("right_{name}"))
                    } else {
                        typed_col(name)
                    }
                })
                .collect();
            right_df.select(right_exprs)?
        } else {
            right_df
        };

        let joined = left_df.join(
            right_df,
            join_type,
            &[join_spec.left_key.as_str()],
            &[right_key_alias.as_str()],
            None,
        )?;

        let final_df = if same_key_name {
            let keep: Vec<Expr> = joined
                .schema()
                .fields()
                .iter()
                .filter(|f| f.name() != &right_key_alias)
                .map(|f| typed_col(f.name()))
                .collect();
            joined.select(keep)?
        } else {
            joined
        };

        let out_schema = Arc::new(final_df.schema().as_arrow().clone());
        Ok((final_df, out_schema))
    }

    /// Executes Roc's generic Query IR (`predicates`, `gridQuery.filter`, `join`, `sort`, `limit`)
    /// directly inside Apache DataFusion (Parquet pushdown or zero-copy Arrow MemTable).
    pub async fn query_batches(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let ctx = self.new_context();
        let spec = QuerySpec::parse_json(filter_json)?;
        let (base_df, schema) = self.open_base_df(&ctx, catalog, source, &spec).await?;
        let df = apply_spec_to_df(base_df, &schema, &spec, true)?;
        let out_schema = Arc::new(df.schema().as_arrow().clone());
        let batches = df.collect().await?;
        Ok((out_schema, batches))
    }

    /// Computes KPI / VWAP / Notional summary metrics using Apache DataFusion's vectorized
    /// aggregate engine over the exact filtered (and optionally joined / top-K limited) slice.
    pub async fn summarize_kpi(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
        price_col: Option<&str>,
        qty_col: Option<&str>,
    ) -> Result<RecordBatch> {
        let ctx = self.new_context();
        let spec = QuerySpec::parse_json(filter_json)?;
        let has_limit = spec.limit.is_some();
        let (base_df, schema) = self.open_base_df(&ctx, catalog, source, &spec).await?;
        let df = apply_spec_to_df(base_df, &schema, &spec, has_limit)?;
        Ok(execute_kpi_aggregate(df, &schema, price_col, qty_col, None).await?)
    }

    /// Computes group-by `(group: Utf8, count: Int64, total: Float64)` via DataFusion
    /// (used for joined queries and Parquet out-of-core group-by).
    pub async fn aggregate_by(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let ctx = self.new_context();
        let spec = QuerySpec::parse_json(filter_json)?;
        let has_limit = spec.limit.is_some();
        let (base_df, schema) = self.open_base_df(&ctx, catalog, source, &spec).await?;
        let df = apply_spec_to_df(base_df, &schema, &spec, has_limit)?;
        let gb_sel = ColumnSelector::parse(group_by).unwrap_or(ColumnSelector::Auto);
        let val_sel = value_col.and_then(ColumnSelector::parse);
        Ok(execute_group_aggregate(df, &schema, &gb_sel, val_sel.as_ref()).await?)
    }

    /// Runs the exact same DataFusion KPI aggregation on an in-memory batch stream
    /// (used for `FLIGHT_ADDR` external Arrow Flight parity).
    pub async fn summarize_batches(
        &self,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        price_col: Option<&str>,
        qty_col: Option<&str>,
    ) -> Result<RecordBatch> {
        let ctx = self.new_context();
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table("dataset", Arc::new(mem))?;
        let df = ctx.table("dataset").await?;
        Ok(execute_kpi_aggregate(df, &schema, price_col, qty_col, None).await?)
    }

    /// Runs group-by `(group, count, total)` on an in-memory batch stream
    /// (used for `FLIGHT_ADDR` `mode=aggregate` parity).
    pub async fn aggregate_batches(
        &self,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let ctx = self.new_context();
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table("dataset", Arc::new(mem))?;
        let df = ctx.table("dataset").await?;
        let gb_sel = ColumnSelector::parse(group_by).unwrap_or(ColumnSelector::Auto);
        let val_sel = value_col.and_then(ColumnSelector::parse);
        Ok(execute_group_aggregate(df, &schema, &gb_sel, val_sel.as_ref()).await?)
    }

    #[allow(dead_code)]
    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    async fn build_scoped_sql_session(
        &self,
        catalog: &DataCatalog,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<(ScopedSession, bool)> {
        let ctx = self.new_context();
        let mut entries: Vec<(&String, &SqlTableScope)> = scopes.iter().collect();
        entries.sort_by(|a, b| a.0.cmp(b.0));

        for (alias, scope) in entries {
            let TableAccess::Allowed {
                predicates,
                denied_columns,
            } = &scope.access
            else {
                continue;
            };
            let source: &str = if !scope.source.is_empty() {
                scope.source.as_str()
            } else if let Some(&(_, default_src)) =
                SQL_LOGICAL_TABLES.iter().find(|&&(a, _)| a == alias.as_str())
            {
                default_src
            } else {
                continue;
            };
            if predicates.is_empty() && denied_columns.is_empty() {
                let _ = self.register_named_source(&ctx, catalog, alias, source).await;
                continue;
            }

            // Wrap RLS predicates + CLS projection into a DataFusion ViewTable, then deregister
            // the temporary raw table so user SQL can never bypass Cedar RLS or CLS.
            let raw_name = format!("__raw_{alias}");
            let Ok(raw_schema) = self
                .register_named_source(&ctx, catalog, &raw_name, source)
                .await
            else {
                continue;
            };
            let Ok(df) = ctx.table(&raw_name).await else {
                let _ = ctx.deregister_table(&raw_name);
                continue;
            };
            let combined = predicates
                .iter()
                .filter_map(|p| compile_predicate_expr(&raw_schema, p))
                .reduce(Expr::and);
            let df = match combined {
                Some(expr) => df.filter(expr)?,
                None => df,
            };
            let cls_stage = DataFrameStage::new(df).enforce_cls(denied_columns)?;
            if cls_stage.arrow_schema().fields().is_empty() {
                let _ = ctx.deregister_table(&raw_name);
                continue;
            }
            let view = ViewTable::try_new(cls_stage.into_dataframe().into_unoptimized_plan(), None)?;
            let _ = ctx.deregister_table(&raw_name);
            ctx.register_table(alias.as_str(), Arc::new(view))?;
        }

        let has_audit = match audit_table {
            Some((audit_schema, audit_batch)) => {
                let mem = MemTable::try_new(audit_schema, vec![vec![audit_batch]])?;
                ctx.register_table("audit_events", Arc::new(mem))?;
                true
            }
            None => false,
        };

        Ok((ScopedSession::from_registered(ctx), has_audit))
    }

    /// Executes a validated read-only SQL query across Cedar RLS + CLS scoped views
    /// plus an optional Admin-only `audit_events` virtual table, capped at `MAX_SQL_ROWS`.
    pub async fn execute_readonly_sql(
        &self,
        catalog: &DataCatalog,
        raw_sql: &str,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let query = ReadOnlySql::parse(raw_sql)?;
        let (session, _) = self
            .build_scoped_sql_session(catalog, scopes, audit_table)
            .await?;
        let plan: VerifiedPlan = session.plan(&query).await?;
        let out_schema = plan.arrow_schema();
        let batches = plan.collect_limited(MAX_SQL_ROWS).await?;
        Ok((out_schema, batches))
    }

    /// Summarizes a read-only SQL query result (row_count + timing) for `<arrow-kpi>`.
    pub async fn summarize_readonly_sql(
        &self,
        catalog: &DataCatalog,
        raw_sql: &str,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<RecordBatch> {
        let (schema, batches) = self
            .execute_readonly_sql(catalog, raw_sql, scopes, audit_table)
            .await?;
        self.summarize_batches(schema, batches, None, None).await
    }

    /// Returns Cedar-scoped table & column schema metadata for `GET /api/schema`,
    /// strictly honoring per-table RLS visibility and CLS column redactions.
    pub async fn introspect_scoped_schema(
        &self,
        catalog: &DataCatalog,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<Vec<TableSchemaInfo>> {
        let (session, has_audit) = self
            .build_scoped_sql_session(catalog, scopes, audit_table)
            .await?;
        let ctx = session.context();

        // Canonical tables first, followed by any dynamically discovered DATA_DIR tables sorted alphabetically.
        let mut extra_aliases: Vec<&str> = scopes
            .keys()
            .map(String::as_str)
            .filter(|a| !SQL_LOGICAL_TABLES.iter().any(|&(c, _)| c == *a))
            .collect();
        extra_aliases.sort_unstable();

        let ordered_aliases = SQL_LOGICAL_TABLES
            .iter()
            .map(|&(a, _)| a)
            .chain(extra_aliases);

        let mut tables = Vec::new();
        for alias in ordered_aliases {
            let Some(scope) = scopes.get(alias) else {
                continue;
            };
            let TableAccess::Allowed {
                predicates,
                denied_columns,
            } = &scope.access
            else {
                continue;
            };
            let Ok(df) = ctx.table(alias).await else {
                continue;
            };
            tables.push(TableSchemaInfo {
                name: alias.to_owned(),
                rls_enforced: !predicates.is_empty(),
                cls_hidden_count: denied_columns.len(),
                columns: schema_columns(df.schema().as_arrow()),
            });
        }

        if has_audit && let Ok(df) = ctx.table("audit_events").await {
            tables.push(TableSchemaInfo {
                name: "audit_events".to_owned(),
                rls_enforced: false,
                cls_hidden_count: 0,
                columns: schema_columns(df.schema().as_arrow()),
            });
        }
        Ok(tables)
    }
}

fn apply_spec_to_df(
    df: DataFrame,
    schema: &Schema,
    spec: &QuerySpec,
    apply_sort_and_limit: bool,
) -> Result<DataFrame> {
    let combined_filter = spec
        .predicates
        .iter()
        .filter_map(|p| compile_predicate_expr(schema, p))
        .chain(
            spec.grid_filters()
                .filter_map(|(c, f)| compile_ag_grid_filter(schema, c, &f)),
        )
        .reduce(Expr::and);

    let df = match combined_filter {
        Some(expr) => df.filter(expr)?,
        None => df,
    };

    if !apply_sort_and_limit {
        return Ok(df);
    }

    let sort_exprs: Vec<datafusion::logical_expr::SortExpr> = spec
        .effective_sort()
        .iter()
        .filter(|s| schema.index_of(&s.col).is_ok())
        .map(|s| typed_col(&s.col).sort(!s.dir.is_desc(), false))
        .collect();

    let df = if sort_exprs.is_empty() {
        df
    } else {
        df.sort(sort_exprs)?
    };

    let df = match spec.limit {
        Some(lim) => df.limit(0, Some(lim.get()))?,
        None => df,
    };

    Ok(df)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int64Array, StringArray};

    #[tokio::test]
    async fn datafusion_summarizes_equities_and_supports_parquet_roundtrip() {
        let catalog = DataCatalog::new("..");
        let engine = DataFusionEngine::new("..");

        let filter = r#"{"predicates":[{"col":"share_class","op":"in","val":"PREFERRED,A"}]}"#;
        let kpi = engine
            .summarize_kpi(&catalog, "equity-000.csv", filter, None, Some("shares_outstanding"))
            .await
            .expect("datafusion kpi");
        assert_eq!(kpi.num_rows(), 1);
        let row_count = kpi
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(row_count, 10);

        let (_, agg_opt, agg_total) = engine
            .aggregate_by(
                &catalog,
                "equity-000.csv",
                filter,
                "share_class",
                Some("shares_outstanding"),
            )
            .await
            .expect("datafusion aggregate_by");
        assert_eq!(agg_total, 10);
        assert_eq!(agg_opt.unwrap().num_rows(), 2);

        let pq_bytes = catalog
            .export_filtered_parquet("equity-000.csv", filter)
            .expect("export parquet");
        assert!(!pq_bytes.is_empty());

        let tmp_dir = std::env::temp_dir().join(format!("roc_df_pq_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let pq_file = tmp_dir.join("pref-sample.parquet");
        std::fs::write(&pq_file, &pq_bytes).expect("write temp parquet");

        let pq_catalog = DataCatalog::new(&tmp_dir);
        let pq_engine = DataFusionEngine::new(&tmp_dir);
        let (_, batches) = pq_engine
            .query_batches(&pq_catalog, "pref-sample.parquet", "")
            .await
            .expect("query parquet with datafusion");
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 10);

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn readonly_sql_workbench_executes_joins_and_rejects_writes() {
        assert!(validate_readonly_sql("DROP TABLE equities").is_err());
        assert!(validate_readonly_sql("DELETE FROM accounts").is_err());
        assert!(validate_readonly_sql("SELECT 1; DROP TABLE equities").is_err());
        assert!(validate_readonly_sql("   ").is_err());
        assert!(validate_readonly_sql("SELECT * FROM equities;").is_ok());

        let authz = crate::authz::CedarAuthorizer::load(None).expect("load cedar");
        let catalog = DataCatalog::new("..");
        let engine = DataFusionEngine::new("..");

        let admin_scopes = authz.sql_table_scopes("admin", "admin");
        let (schema, batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT share_class, COUNT(*) AS cnt FROM equities GROUP BY share_class ORDER BY cnt DESC",
                &admin_scopes,
                None,
            )
            .await
            .expect("readonly sql");
        assert!(schema.index_of("share_class").is_ok());
        assert!(schema.index_of("cnt").is_ok());
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert!(rows >= 2);

        let emea_scopes = authz.sql_table_scopes("alice", "emea_desk");
        let (acct_schema, acct_batches) = engine
            .execute_readonly_sql(&catalog, "SELECT * FROM accounts", &emea_scopes, None)
            .await
            .expect("emea accounts sql");
        assert!(acct_schema.index_of("external_account_number").is_err());
        let cur_idx = acct_schema.index_of("currency_code").unwrap();
        let mut acct_rows = 0usize;
        for b in &acct_batches {
            let col = b
                .column(cur_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                let c = col.value(i);
                assert!(c == "EUR" || c == "GBP");
                acct_rows += 1;
            }
        }
        assert!(acct_rows > 0);

        assert!(
            engine
                .execute_readonly_sql(
                    &catalog,
                    "SELECT external_account_number FROM accounts",
                    &emea_scopes,
                    None,
                )
                .await
                .is_err()
        );
        assert!(
            engine
                .execute_readonly_sql(&catalog, "SELECT * FROM __raw_accounts", &emea_scopes, None)
                .await
                .is_err()
        );

        assert!(validate_readonly_sql("EXPLAIN DROP TABLE equities").is_err());
        let (exp_schema, exp_batches) = engine
            .execute_readonly_sql(&catalog, "EXPLAIN SELECT * FROM accounts", &emea_scopes, None)
            .await
            .expect("readonly explain");
        assert!(exp_schema.index_of("plan_type").is_ok());
        assert!(exp_schema.index_of("plan").is_ok());
        let plan_idx = exp_schema.index_of("plan").unwrap();
        let plan_text: String = exp_batches
            .iter()
            .flat_map(|b| {
                let col = b
                    .column(plan_idx)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..b.num_rows()).map(move |i| col.value(i).to_owned())
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(plan_text.contains("currency_code"));
        assert!(!plan_text.contains("external_account_number"));

        let _ = authz.authorize_principal(
            "bob",
            "iex_trader",
            crate::authz::AuthzAction::Export,
            "trades-10m.csv",
            crate::authz::AuditMode::Record,
        );
        assert!(authz.can_view_audit("admin", "admin"));
        assert!(!authz.can_view_audit("alice", "emea_desk"));
        let audit_tbl = authz.audit_record_batch().ok();
        let (aud_schema, aud_batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT role, action, decision FROM audit_events",
                &admin_scopes,
                audit_tbl,
            )
            .await
            .expect("admin audit_events sql");
        assert!(aud_schema.index_of("decision").is_ok());
        assert_eq!(
            aud_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1
        );
        assert!(
            engine
                .execute_readonly_sql(&catalog, "SELECT * FROM audit_events", &emea_scopes, None)
                .await
                .is_err()
        );

        let (is_schema, is_batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT table_name, column_name FROM information_schema.columns WHERE table_name = 'accounts'",
                &emea_scopes,
                None,
            )
            .await
            .expect("emea information_schema");
        let col_idx = is_schema.index_of("column_name").unwrap();
        let emea_info_cols: Vec<String> = is_batches
            .iter()
            .flat_map(|b| {
                let arr = b
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..b.num_rows()).map(move |i| arr.value(i).to_owned())
            })
            .collect();
        assert!(emea_info_cols.contains(&"currency_code".to_owned()));
        assert!(!emea_info_cols.contains(&"external_account_number".to_owned()));

        let emea_meta = engine
            .introspect_scoped_schema(&catalog, &emea_scopes, None)
            .await
            .expect("introspect emea schema");
        assert!(emea_meta.iter().all(|t| t.name != "audit_events"));
    }

    #[tokio::test]
    async fn dynamic_dropped_csv_is_queryable_by_admin_and_denied_by_cedar_for_emea() {
        let dir = std::env::temp_dir().join(format!(
            "roc-arrow-dyn-sql-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("positions.csv"),
            "symbol,qty\nAAPL,500\nNVDA,1200\n",
        )
        .unwrap();

        let catalog = DataCatalog::new(&dir);
        let engine = DataFusionEngine::new(&dir);
        let authz = crate::authz::CedarAuthorizer::load(None).unwrap();
        let tables = catalog.sql_logical_tables();
        assert!(
            tables
                .iter()
                .any(|(a, s)| a == "positions" && s == "positions.csv")
        );

        let admin_scopes = authz.sql_table_scopes_for_tables("admin", "admin", &tables);
        let (_, batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT symbol, qty FROM positions ORDER BY qty DESC",
                &admin_scopes,
                None,
            )
            .await
            .expect("admin dynamic table query");
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 2);

        let emea_scopes = authz.sql_table_scopes_for_tables("alice", "emea_desk", &tables);
        assert!(
            engine
                .execute_readonly_sql(&catalog, "SELECT * FROM positions", &emea_scopes, None)
                .await
                .is_err()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
