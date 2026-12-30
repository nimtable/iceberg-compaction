/*
 * Copyright 2025 iceberg-compaction
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use backon::{ExponentialBuilder, Retryable};
use iceberg::spec::{DataFile, MAIN_BRANCH, Snapshot};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::{Catalog, ErrorKind, TableIdent};
use mixtrics::metrics::BoxedRegistry;
use mixtrics::registry::noop::NoopMetricsRegistry;

use crate::common::{CompactionMetricsRecorder, Metrics};
use crate::compaction::validator::CompactionValidator;
use crate::config::{CompactionExecutionConfig, CompactionPlanningConfig};
use crate::executor::{
    ExecutorType, RewriteFilesRequest, RewriteFilesResponse, RewriteFilesStat, TableSortOrder,
    create_compaction_executor,
};
use crate::file_selection::{FileGroup, FileSelector};
use crate::{CompactionConfig, CompactionError, CompactionExecutor, Result};

mod validator;

const UNASSIGNED_SNAPSHOT_ID: i64 = -1;

/// Validates that all rewrite results target the same snapshot and branch.
///
/// # Errors
///
/// Returns `CompactionError::InvalidInput` if any result has mismatched `to_branch` or `snapshot_id`.
fn validate_rewrite_results_consistency(
    rewrite_results: &[RewriteResult],
    expected_snapshot_id: i64,
    expected_branch: &str,
) -> Result<()> {
    for result in rewrite_results {
        if result.plan.to_branch != expected_branch {
            return Err(CompactionError::Execution(format!(
                "Compaction plan branch '{}' does not match configured branch '{}'",
                result.plan.to_branch, expected_branch
            )));
        }

        if result.plan.snapshot_id != expected_snapshot_id {
            return Err(CompactionError::Execution(format!(
                "Compaction plan snapshot '{}' does not match other plans snapshot '{}'",
                result.plan.snapshot_id, expected_snapshot_id
            )));
        }
    }
    Ok(())
}

/// Builder for `Compaction` with optional configuration.
///
/// # Examples
///
/// ```ignore
/// let compaction = CompactionBuilder::new(catalog, table_ident)
///     .with_config(config)
///     .with_executor_type(ExecutorType::DataFusion)
///     .build();
/// ```
pub struct CompactionBuilder {
    catalog: Arc<dyn Catalog>,
    table_ident: TableIdent,

    catalog_name: Option<Cow<'static, str>>,
    config: Option<Arc<CompactionConfig>>,
    executor_type: Option<ExecutorType>,
    registry: Option<BoxedRegistry>,
    commit_retry_config: Option<CommitManagerRetryConfig>,
    to_branch: Option<Cow<'static, str>>,
    snapshot_properties: Option<HashMap<String, String>>,
}

impl CompactionBuilder {
    /// Creates a new builder with required catalog and table identifier.
    pub fn new(catalog: Arc<dyn Catalog>, table_ident: TableIdent) -> Self {
        Self {
            catalog,
            table_ident,

            catalog_name: None,
            config: None,
            executor_type: None,
            registry: None,
            commit_retry_config: None,
            to_branch: None,
            snapshot_properties: None,
        }
    }

    /// Sets the compaction configuration.
    pub fn with_config(mut self, config: Arc<CompactionConfig>) -> Self {
        self.config = Some(config);
        self
    }

    /// Sets the executor type. Defaults to `ExecutorType::DataFusion`.
    pub fn with_executor_type(mut self, executor_type: ExecutorType) -> Self {
        self.executor_type = Some(executor_type);
        self
    }

    /// Sets the catalog name for metrics labels.
    pub fn with_catalog_name(mut self, catalog_name: impl Into<Cow<'static, str>>) -> Self {
        self.catalog_name = Some(catalog_name.into());
        self
    }

    /// Sets the metrics registry. Defaults to `NoopMetricsRegistry`.
    pub fn with_registry(mut self, registry: BoxedRegistry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Sets commit retry configuration for transient failures.
    pub fn with_retry_config(mut self, retry_config: CommitManagerRetryConfig) -> Self {
        self.commit_retry_config = Some(retry_config);
        self
    }

    /// Sets the target branch for compaction commits. Defaults to `main`.
    pub fn with_to_branch(mut self, to_branch: impl Into<Cow<'static, str>>) -> Self {
        self.to_branch = Some(to_branch.into());
        self
    }

    /// Sets custom snapshot properties stamped onto snapshots produced by compaction
    /// commits.
    ///
    /// These are merged over `CompactionExecutionConfig::snapshot_properties` (builder
    /// values win on key conflicts) and over the custom properties inherited from the
    /// parent snapshot. Standard summary keys are ignored; see
    /// `CompactionExecutionConfig::snapshot_properties`.
    pub fn with_snapshot_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = Some(properties);
        self
    }

    /// Builds the `Compaction` instance with configured values.
    pub fn build(self) -> Compaction {
        let executor_type = self.executor_type.unwrap_or(ExecutorType::DataFusion);
        let executor = create_compaction_executor(executor_type);

        let metrics = if let Some(registry) = self.registry {
            Arc::new(Metrics::new(registry))
        } else {
            Arc::new(Metrics::new(Box::new(NoopMetricsRegistry)))
        };

        let commit_retry_config = self.commit_retry_config.unwrap_or_default();

        let to_branch = self
            .to_branch
            .unwrap_or_else(|| MAIN_BRANCH.to_owned().into());

        let catalog_name = self
            .catalog_name
            .unwrap_or_else(|| "default".to_owned().into());

        let table_ident_name = Cow::Owned(self.table_ident.name().to_owned());

        let mut snapshot_properties = self
            .config
            .as_ref()
            .map(|config| config.execution.snapshot_properties.clone())
            .unwrap_or_default();
        if let Some(properties) = self.snapshot_properties {
            snapshot_properties.extend(properties);
        }

        Compaction {
            config: self.config,
            executor,
            catalog: self.catalog,
            metrics,
            table_ident: self.table_ident,
            table_ident_name,
            catalog_name,
            commit_retry_config,
            to_branch,
            snapshot_properties,
        }
    }
}

/// Iceberg table compaction orchestrator supporting managed and plan-driven workflows.
///
/// # Workflows
///
/// **Managed workflow**: [`compact()`](Self::compact) handles planning, execution, and commit atomically.
///
/// **Plan-driven workflow**: Caller controls each phase:
/// 1. [`plan_compaction()`](Self::plan_compaction) → generate plans
/// 2. [`rewrite_plan()`](Self::rewrite_plan) → execute rewrites
/// 3. [`commit_rewrite_results()`](Self::commit_rewrite_results) → commit transaction
///
/// # Fields
///
/// - `config`: Optional global config for managed workflow. Plan-driven workflow provides config per-plan.
pub struct Compaction {
    /// Optional global configuration for managed workflows
    pub config: Option<Arc<CompactionConfig>>,
    pub executor: Box<dyn CompactionExecutor>,
    pub catalog: Arc<dyn Catalog>,
    pub metrics: Arc<Metrics>,
    pub table_ident: TableIdent,
    pub table_ident_name: Cow<'static, str>,
    pub catalog_name: Cow<'static, str>,

    pub commit_retry_config: CommitManagerRetryConfig,
    pub to_branch: Cow<'static, str>,
    /// Custom snapshot properties stamped onto compaction commits, resolved from the
    /// config and builder (see `CompactionBuilder::with_snapshot_properties`).
    pub snapshot_properties: HashMap<String, String>,
}

/// Intermediate result from `rewrite_plan()` before commit.
#[derive(Debug, Clone)]
pub struct RewriteResult {
    pub output_data_files: Vec<DataFile>,
    pub stats: RewriteFilesStat,
    pub plan: CompactionPlan,
    /// Validation info for creating `CompactionValidator` later
    pub validation_info: Option<ValidationInfo>,
}

impl RewriteResult {
    fn input_data_file_paths(&self) -> impl Iterator<Item = &str> {
        self.plan
            .file_group
            .data_files
            .iter()
            .map(|task| task.data_file_path.as_str())
    }
}

/// Outcome of a commit that leaves out conflicting rewrite results.
pub struct RewriteCommit {
    pub table: Table,
    pub committed: Vec<RewriteResult>,
    /// Results left out because row-level deletes were added to their inputs after planning.
    pub skipped: Vec<RewriteResult>,
}

/// Replaced data file paths that a rejected rewrite commit reports as hit by newer deletes.
fn conflicting_data_file_paths(error: &iceberg::Error) -> HashSet<&str> {
    error
        .context()
        .iter()
        .filter(|(key, _)| *key == iceberg::transaction::CONFLICTING_DATA_FILE_CONTEXT_KEY)
        .map(|(_, path)| path.as_str())
        .collect()
}

/// Information for deferred `CompactionValidator` creation.
#[derive(Debug, Clone)]
pub struct ValidationInfo {
    pub file_group: FileGroup,
    pub executor_parallelism: usize,
}

/// Result of a successful compaction containing rewritten files and metadata.
#[derive(Default)]
pub struct CompactionResult {
    /// Newly written data files from compaction
    pub data_files: Vec<DataFile>,
    /// Statistics about the compaction operation
    pub stats: RewriteFilesStat,
    /// Updated table metadata after commit (if available)
    pub table: Option<Table>,
}

impl Compaction {
    /// Runs managed compaction: planning, execution, commit, and optional validation.
    ///
    /// # Returns
    ///
    /// - `Ok(Some(CompactionResult))` if files were compacted
    /// - `Ok(None)` if no files needed compaction
    /// - `Err(_)` if `config` is `None` or operation failed
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - `self.config` is `None`
    /// - Planning, execution, commit, or validation fails
    pub async fn compact(&self) -> Result<Option<CompactionResult>> {
        if let Some(config) = &self.config {
            let overall_start_time = std::time::Instant::now();

            // 1. Get all compaction plans
            let plans = self.plan_compaction().await?;

            if plans.is_empty() {
                return Ok(None);
            }

            let table = self.catalog.load_table(&self.table_ident).await?;

            // 2. Concurrently execute rewrite for all plans
            let rewrite_results = self
                .concurrent_rewrite_plans(plans, &config.execution, &table)
                .await?;

            if rewrite_results.is_empty() {
                return Ok(None);
            }

            // 3. Commit all rewrite results in a single transaction
            let commit_start_time = std::time::Instant::now();
            let final_table = self.commit_rewrite_results(rewrite_results.clone()).await?;

            // 4. Run validations if enabled
            if config.execution.enable_validate_compaction {
                self.run_validations(rewrite_results.clone(), &final_table)
                    .await?;
            }

            // 6. Update metrics for the entire compaction operation
            self.record_overall_metrics(&rewrite_results, overall_start_time, commit_start_time);

            // 7. Merge results for response
            let merged_result =
                self.merge_rewrite_results_to_compaction_result(rewrite_results, Some(final_table));
            Ok(Some(merged_result))
        } else {
            Err(crate::error::CompactionError::Execution(
                "CompactionConfig is required".to_owned(),
            ))
        }
    }

    /// Records metrics for overall compaction duration and statistics.
    pub(crate) fn record_overall_metrics(
        &self,
        rewrite_results: &[RewriteResult],
        overall_start_time: std::time::Instant,
        commit_start_time: std::time::Instant,
    ) {
        let metrics_recorder = CompactionMetricsRecorder::new(
            self.metrics.clone(),
            self.catalog_name.clone(),
            self.table_ident_name.clone(),
        );

        // Record commit duration
        metrics_recorder.record_commit_duration(commit_start_time.elapsed().as_millis() as _);

        // Record total compaction duration
        metrics_recorder.record_compaction_duration(overall_start_time.elapsed().as_millis() as _);

        // Record plan-level metrics for each rewrite result
        for result in rewrite_results {
            metrics_recorder.record_plan_file_count(result.stats.input_files_count);
            metrics_recorder.record_plan_size_bytes(result.stats.input_total_bytes);
        }

        // Merge all stats and record completion
        let merged_stats = self.merge_rewrite_stats(rewrite_results);
        metrics_recorder.record_compaction_complete(&merged_stats);
    }

    /// Merges statistics from multiple rewrite results into a single aggregate.
    pub(crate) fn merge_rewrite_stats(
        &self,
        rewrite_results: &[RewriteResult],
    ) -> RewriteFilesStat {
        let mut merged_stats = RewriteFilesStat::default();

        for result in rewrite_results {
            merged_stats.input_files_count += result.stats.input_files_count;
            merged_stats.output_files_count += result.stats.output_files_count;
            merged_stats.input_total_bytes += result.stats.input_total_bytes;
            merged_stats.output_total_bytes += result.stats.output_total_bytes;
            merged_stats.input_data_file_count += result.stats.input_data_file_count;
            merged_stats.input_position_delete_file_count +=
                result.stats.input_position_delete_file_count;
            merged_stats.input_equality_delete_file_count +=
                result.stats.input_equality_delete_file_count;
            merged_stats.input_data_file_total_bytes += result.stats.input_data_file_total_bytes;
            merged_stats.input_position_delete_file_total_bytes +=
                result.stats.input_position_delete_file_total_bytes;
            merged_stats.input_equality_delete_file_total_bytes +=
                result.stats.input_equality_delete_file_total_bytes;
        }

        merged_stats
    }

    /// Executes rewrite for a single plan without committing.
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - `plan.to_branch != self.to_branch`
    /// - Snapshot with `plan.snapshot_id` does not exist
    /// - Executor rewrite operation fails
    pub async fn rewrite_plan(
        &self,
        plan: CompactionPlan,
        execution_config: &CompactionExecutionConfig,
        table: &Table,
    ) -> Result<RewriteResult> {
        if plan.to_branch != *self.to_branch {
            return Err(CompactionError::Execution(format!(
                "Compaction plan branch '{}' does not match configured branch '{}'",
                plan.to_branch, self.to_branch
            )));
        }

        // Check if the current snapshot exists
        if let Some(_branch_snapshot) = table.metadata().snapshot_by_id(plan.snapshot_id) {
            let now = std::time::Instant::now();
            let metrics_recorder = CompactionMetricsRecorder::new(
                self.metrics.clone(),
                self.catalog_name.clone(),
                self.table_ident_name.clone(),
            );

            // Step 1: Create rewrite request
            let rewrite_files_request =
                self.create_rewrite_request(table, &plan.file_group, execution_config)?;

            // Step 2: Execute rewrite
            let RewriteFilesResponse {
                data_files: output_data_files,
                stats,
            } = match self.executor.rewrite_files(rewrite_files_request).await {
                Ok(response) => response,
                Err(e) => {
                    metrics_recorder.record_executor_error();
                    return Err(e);
                }
            };

            // Step 3: (Delayed) Input file collection moved to commit phase to avoid duplicate IO

            // Step 4: Setup validation info if enabled
            let validation_info = if execution_config.enable_validate_compaction {
                Some(ValidationInfo {
                    file_group: plan.file_group.clone(),
                    executor_parallelism: plan.file_group.executor_parallelism,
                })
            } else {
                None
            };

            // Step 5: Update metrics - record plan-level metrics
            metrics_recorder.record_plan_execution_duration(now.elapsed().as_millis() as _);
            metrics_recorder.record_plan_file_count(stats.input_files_count);
            metrics_recorder.record_plan_size_bytes(stats.input_total_bytes);

            Ok(RewriteResult {
                output_data_files,
                stats,
                plan,
                validation_info,
            })
        } else {
            Err(CompactionError::Execution(format!(
                "Snapshot {} not found",
                plan.snapshot_id
            )))
        }
    }

    /// Generates compaction plans without executing them.
    ///
    /// # Returns
    ///
    /// Vector of `CompactionPlan` based on `self.config.planning`.
    ///
    /// # Errors
    ///
    /// Returns error if `self.config` is `None` or planning fails.
    pub async fn plan_compaction(&self) -> Result<Vec<CompactionPlan>> {
        if let Some(config) = &self.config {
            let table = self.catalog.load_table(&self.table_ident).await?;
            let compaction_planner = CompactionPlanner::new(config.planning.clone());

            compaction_planner
                .plan_compaction_with_branch(&table, &self.to_branch)
                .await
        } else {
            Err(crate::error::CompactionError::Execution(
                "CompactionConfig is required for planning".to_owned(),
            ))
        }
    }

    /// Commits multiple rewrite results in a single Iceberg transaction.
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - `rewrite_results` is empty
    /// - Results have inconsistent `to_branch` or `snapshot_id`
    /// - Snapshot does not exist
    /// - Commit fails
    pub async fn commit_rewrite_results(
        &self,
        rewrite_results: Vec<RewriteResult>,
    ) -> Result<Table> {
        if rewrite_results.is_empty() {
            return Err(CompactionError::Execution(
                "No rewrite results to commit".to_owned(),
            ));
        }

        self.commit_manager_for_results(&rewrite_results)
            .await?
            .rewrite_files_from_results(rewrite_results, &self.to_branch)
            .await
    }

    /// Commits rewrite results in a single Iceberg transaction, leaving out each result whose
    /// input data files received row-level deletes after the planned snapshot.
    ///
    /// The left-out inputs stay in the table, so a later plan compacts them with the new deletes.
    ///
    /// This is opt-in: [`compact()`](Self::compact) keeps the strict commit, which fails on any
    /// conflict, like Java's `RewriteDataFiles` by default. The effect is close to Java's
    /// `partial-progress.enabled`, where commit groups that conflict are ignored, but here the
    /// remaining results are committed in one snapshot.
    ///
    /// # Errors
    ///
    /// Returns error under the same conditions as
    /// [`commit_rewrite_results()`](Self::commit_rewrite_results), including when every result
    /// conflicts.
    pub async fn commit_rewrite_results_skipping_conflicts(
        &self,
        rewrite_results: Vec<RewriteResult>,
    ) -> Result<RewriteCommit> {
        if rewrite_results.is_empty() {
            return Err(CompactionError::Execution(
                "No rewrite results to commit".to_owned(),
            ));
        }

        self.commit_manager_for_results(&rewrite_results)
            .await?
            .rewrite_files_from_results_skipping_conflicts(rewrite_results, &self.to_branch)
            .await
    }

    async fn commit_manager_for_results(
        &self,
        rewrite_results: &[RewriteResult],
    ) -> Result<CommitManager> {
        let table = self.catalog.load_table(&self.table_ident).await?;
        let snapshot_id = rewrite_results[0].plan.snapshot_id;

        // verify all rewrite results are from the same branch and snapshot
        validate_rewrite_results_consistency(rewrite_results, snapshot_id, &self.to_branch)?;

        let snapshot = table
            .metadata()
            .snapshot_by_id(snapshot_id)
            .ok_or_else(|| {
                CompactionError::Execution(format!("Snapshot {} not found", snapshot_id))
            })?;
        Ok(self.build_commit_manager(CommitConsistencyParams {
            starting_snapshot_id: snapshot.snapshot_id(),
            use_starting_sequence_number: true,
            basic_schema_id: table.metadata().current_schema().schema_id(),
        }))
    }

    /// Executes multiple plans concurrently using `futures::stream`.
    ///
    /// # Performance
    ///
    /// Uses buffered stream for concurrent execution.
    pub(crate) async fn concurrent_rewrite_plans(
        &self,
        plans: Vec<CompactionPlan>,
        execution_config: &CompactionExecutionConfig,
        table: &Table,
    ) -> Result<Vec<RewriteResult>> {
        use futures::stream::{self, StreamExt};

        let results: Result<Vec<RewriteResult>> = stream::iter(plans)
            .map(|plan| async move { self.rewrite_plan(plan, execution_config, table).await })
            .buffer_unordered(execution_config.max_concurrent_compaction_plans) // Limit concurrency based on config
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect();

        results
    }

    /// Runs `CompactionValidator` for each result if validation info is present.
    pub(crate) async fn run_validations(
        &self,
        rewrite_results: Vec<RewriteResult>,
        committed_table: &Table,
    ) -> Result<()> {
        for rewrite_result in rewrite_results {
            if let Some(validation_info) = rewrite_result.validation_info {
                let mut validator = CompactionValidator::new(
                    validation_info.file_group,
                    rewrite_result.output_data_files,
                    validation_info.executor_parallelism,
                    committed_table.metadata().current_schema().clone(),
                    committed_table.metadata().current_schema().clone(),
                    committed_table.clone(),
                    self.catalog_name.clone(),
                    self.to_branch.clone(),
                )
                .await?;

                validator.validate().await?;
                tracing::info!(
                    "Compaction validation completed successfully for table '{}'",
                    self.table_ident
                );
            }
        }
        Ok(())
    }

    /// Merges multiple rewrite results into a single `CompactionResult`.
    pub(crate) fn merge_rewrite_results_to_compaction_result(
        &self,
        results: Vec<RewriteResult>,
        table: Option<Table>,
    ) -> CompactionResult {
        // Reuse the existing stats merger to avoid duplication
        let merged_stats = self.merge_rewrite_stats(&results);

        // Collect all output data files
        let mut merged_data_files = Vec::new();
        for result in results {
            merged_data_files.extend(result.output_data_files);
        }

        CompactionResult {
            data_files: merged_data_files,
            stats: merged_stats,
            table,
        }
    }

    /// Creates a `RewriteFilesRequest` for the executor.
    ///
    /// Default implementation creates standard request. Override for customization.
    fn create_rewrite_request(
        &self,
        table: &Table,
        file_group: &FileGroup,
        execution_config: &CompactionExecutionConfig,
    ) -> Result<RewriteFilesRequest> {
        let schema = table.metadata().current_schema().clone();
        let location_generator = DefaultLocationGenerator::new(table.metadata()).unwrap();
        let metrics_recorder = CompactionMetricsRecorder::new(
            self.metrics.clone(),
            self.catalog_name.clone(),
            self.table_ident_name.clone(),
        );

        Ok(RewriteFilesRequest {
            file_io: table.file_io().clone(),
            schema,
            file_group: file_group.clone(),
            execution_config: Arc::new(execution_config.clone()),
            location_generator,
            partition_spec: table.metadata().default_partition_spec().clone(),
            metrics_recorder: Some(metrics_recorder),
            sort_order: {
                let default_sort_order_id = table.metadata().default_sort_order_id();
                table
                    .metadata()
                    .sort_order_by_id(default_sort_order_id)
                    .cloned()
                    .map(|order| TableSortOrder {
                        id: default_sort_order_id,
                        order,
                    })
            },
            format_version: table.metadata().format_version(),
        })
    }

    /// Compacts the table using a single provided plan.
    ///
    /// # Returns
    ///
    /// - `Ok(Some(_))` if files were compacted
    /// - `Ok(None)` if plan has no files
    ///
    /// # Errors
    ///
    /// Returns error if rewrite, commit, or validation fails.
    pub async fn compact_with_plan(
        &self,
        plan: CompactionPlan,
        execution_config: &CompactionExecutionConfig,
    ) -> Result<Option<CompactionResult>> {
        // Check if there are files to compact
        if plan.file_count() == 0 {
            return Ok(None);
        }

        let overall_start_time = std::time::Instant::now();

        let table = self.catalog.load_table(&self.table_ident).await?;

        // Use the new rewrite_plan method
        let rewrite_result = self.rewrite_plan(plan, execution_config, &table).await?;

        // Commit the single rewrite result
        let commit_start_time = std::time::Instant::now();
        let final_table = self
            .commit_rewrite_results(vec![rewrite_result.clone()])
            .await?;

        // Run validation if enabled
        if execution_config.enable_validate_compaction
            && let Some(validation_info) = &rewrite_result.validation_info
        {
            let mut validator = CompactionValidator::new(
                validation_info.file_group.clone(),
                rewrite_result.output_data_files.clone(),
                validation_info.executor_parallelism,
                final_table.metadata().current_schema().clone(),
                final_table.metadata().current_schema().clone(),
                final_table.clone(),
                self.catalog_name.clone(),
                self.to_branch.clone(),
            )
            .await?;

            validator.validate().await?;
            tracing::info!(
                "Compaction validation completed successfully for table '{}'",
                self.table_ident
            );
        }

        // Record metrics for single plan compaction
        self.record_overall_metrics(
            std::slice::from_ref(&rewrite_result),
            overall_start_time,
            commit_start_time,
        );

        // Convert to CompactionResult
        let result = CompactionResult {
            data_files: rewrite_result.output_data_files,
            stats: rewrite_result.stats,
            table: Some(final_table),
        };

        Ok(Some(result))
    }

    /// Returns the metrics registry for this compaction instance.
    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    /// Builds a `CommitManager` with the given consistency parameters.
    pub fn build_commit_manager(
        &self,
        consistency_params: CommitConsistencyParams,
    ) -> CommitManager {
        CommitManager::new(
            self.commit_retry_config.clone(),
            self.catalog.clone(),
            self.table_ident.clone(),
            self.table_ident_name.clone(),
            self.catalog_name.clone(),
            self.metrics.clone(),
            consistency_params,
        )
        .with_snapshot_properties(self.snapshot_properties.clone())
    }
}

/// Number of manifests loaded concurrently when resolving rewrite inputs.
///
/// Mirrors `iceberg`'s own `DEFAULT_LOAD_CONCURRENCY_LIMIT`, which is crate-private
/// and therefore cannot be reused here.
const MANIFEST_LOAD_CONCURRENCY: usize = 16;

/// Resolves the `wanted` data file paths to their `DataFile` records in `snapshot`.
///
/// # Performance
///
/// Entries are filtered against `wanted` *during* the manifest scan, so the resolved map
/// is `O(wanted)` rather than `O(files in the table)`. Peak memory is that plus a bounded
/// manifest working set, not strictly `O(wanted)`: `load_manifest` fully materializes each
/// manifest, and `buffer_unordered` keeps up to `MANIFEST_LOAD_CONCURRENCY` decoded
/// manifests in flight at once. The scan stops as soon as every wanted path has been
/// found.
///
/// Deleted entries are skipped. A path can appear both as a live entry and as a tombstone
/// from an earlier lifecycle, and only the live record is a valid rewrite input; skipping
/// tombstones is also what makes the early exit safe, since it guarantees a path is only
/// ever recorded from a live entry.
///
/// # Errors
///
/// Returns error if manifest list or manifest loading fails.
async fn resolve_data_files_by_path(
    snapshot: &Arc<Snapshot>,
    table: &Table,
    wanted: &HashSet<&str>,
) -> Result<HashMap<String, DataFile>> {
    use futures::StreamExt;

    if wanted.is_empty() {
        return Ok(HashMap::new());
    }

    let manifest_list = table
        .object_cache()
        .get_manifest_list(snapshot, &table.metadata_ref())
        .await?;

    // The manifest futures deliberately own their inputs rather than borrowing. Borrowed
    // futures inside `buffer_unordered` make the enclosing future's `Send` bound
    // higher-ranked, which rustc cannot discharge, and that surfaces as a confusing
    // "`Send` is not general enough" error in downstream callers that spawn compaction.
    // Cloning is cheap: `FileIO` is a handle, and this list is one entry per manifest, not
    // per data file.
    let file_io = table.file_io().clone();
    let manifest_files = manifest_list.entries().to_vec();
    let mut manifests = futures::stream::iter(manifest_files)
        .map(|manifest_file| {
            let file_io = file_io.clone();
            async move { manifest_file.load_manifest(&file_io).await }
        })
        .buffer_unordered(MANIFEST_LOAD_CONCURRENCY);

    let mut resolved: HashMap<String, DataFile> = HashMap::with_capacity(wanted.len());
    while let Some(manifest) = manifests.next().await {
        let manifest = manifest?;
        for entry in manifest.entries() {
            if !entry.is_alive() || entry.content_type() != iceberg::spec::DataContentType::Data {
                continue;
            }
            let path = entry.data_file().file_path();
            if !wanted.contains(path) {
                continue;
            }
            resolved.insert(path.to_owned(), entry.data_file().clone());
        }

        if resolved.len() == wanted.len() {
            break;
        }
    }

    Ok(resolved)
}

/// Configuration for commit retry behavior with exponential backoff.
#[derive(Debug, Clone)]
pub struct CommitManagerRetryConfig {
    /// Maximum number of retry attempts
    pub max_retries: u32,
    /// Initial delay before the first retry
    pub retry_initial_delay: Duration,
    /// Maximum delay between retries (for exponential backoff)
    pub retry_max_delay: Duration,
}

impl Default for CommitManagerRetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            retry_initial_delay: Duration::from_secs(1),
            retry_max_delay: Duration::from_secs(10),
        }
    }
}

/// Manages commit operations with retry logic and consistency validation.
///
/// Uses exponential backoff for transient failures (e.g., optimistic lock conflicts).
pub struct CommitManager {
    config: CommitManagerRetryConfig,
    catalog: Arc<dyn Catalog>,
    table_ident: TableIdent,
    /// Snapshot ID for consistency checks during commit
    starting_snapshot_id: i64,
    /// Enable sequence number validation during commit
    use_starting_sequence_number: bool,
    /// Metrics recorder for commit operations
    metrics_recorder: CompactionMetricsRecorder,
    /// Schema ID for validation
    basic_schema_id: i32,
    /// Custom properties stamped onto produced snapshots, minus standard summary keys
    snapshot_properties: HashMap<String, String>,
}

/// Parameters for commit consistency validation.
pub struct CommitConsistencyParams {
    /// Base snapshot ID for consistency validation
    pub starting_snapshot_id: i64,
    /// Enable sequence number validation
    pub use_starting_sequence_number: bool,
    /// Table schema ID for validation
    pub basic_schema_id: i32,
}

impl CommitManager {
    /// Creates a new `CommitManager` with retry configuration.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: CommitManagerRetryConfig,
        catalog: Arc<dyn Catalog>,
        table_ident: TableIdent,
        table_ident_name: impl Into<Cow<'static, str>>,
        catalog_name: impl Into<Cow<'static, str>>,
        metrics: Arc<Metrics>,
        consistency_params: CommitConsistencyParams,
    ) -> Self {
        let catalog_name = catalog_name.into();
        let table_ident_name = table_ident_name.into();

        let metrics_recorder =
            CompactionMetricsRecorder::new(metrics, catalog_name.clone(), table_ident_name.clone());

        Self {
            config,
            catalog,
            table_ident,
            starting_snapshot_id: consistency_params.starting_snapshot_id,
            use_starting_sequence_number: consistency_params.use_starting_sequence_number,
            metrics_recorder,
            basic_schema_id: consistency_params.basic_schema_id,
            snapshot_properties: HashMap::new(),
        }
    }

    /// Sets custom snapshot properties stamped onto snapshots produced by this
    /// manager's commits. See `CompactionExecutionConfig::snapshot_properties`.
    pub fn with_snapshot_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = properties;
        self
    }

    /// Configured snapshot properties minus the standard summary keys that snapshot
    /// production computes (`total-records`, `added-*`, ...), which must never be
    /// stamped over.
    fn configured_snapshot_properties(&self) -> HashMap<String, String> {
        self.snapshot_properties
            .iter()
            .filter(|(key, _)| {
                !KNOWN_SNAPSHOT_SUMMARY_KEYS.contains(&key.as_str())
                    && !key.starts_with("partitions.")
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    /// Collects added and rewritten files from rewrite results by loading snapshot.
    ///
    /// # Performance
    ///
    /// Loads snapshot files once, builds `HashMap` index for efficient lookup.
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - `rewrite_results` is empty
    /// - Results have inconsistent `to_branch` or `snapshot_id`
    /// - Snapshot or file loading fails
    async fn collect_files_from_results(
        &self,
        rewrite_results: &[RewriteResult],
        to_branch: &str,
    ) -> Result<(Vec<DataFile>, Vec<DataFile>)> {
        if rewrite_results.is_empty() {
            return Err(CompactionError::Execution(
                "No rewrite results to process".to_owned(),
            ));
        }

        let snapshot_id = rewrite_results[0].plan.snapshot_id;

        // Validate consistency across all rewrite results
        validate_rewrite_results_consistency(rewrite_results, snapshot_id, to_branch)?;

        // Load table and get snapshot
        let table = self.catalog.load_table(&self.table_ident).await?;
        let snapshot = table
            .metadata()
            .snapshot_by_id(snapshot_id)
            .ok_or_else(|| {
                CompactionError::Execution(format!("Snapshot {} not found", snapshot_id))
            })?;

        // --- Batch collect input files from all plans ---

        // 1. Gather the input paths this batch replaces, in plan order.
        //    Note: Only data files are collected, delete files are excluded.
        let input_paths: Vec<&str> = rewrite_results
            .iter()
            .flat_map(|rr| {
                rr.plan
                    .file_group
                    .data_files
                    .iter()
                    .map(|task| task.data_file_path.as_str())
            })
            .collect();

        // 2. Resolve just those paths against the snapshot. Scanning for the batch's own
        //    inputs keeps this `O(batch)`; loading the whole snapshot made commit memory
        //    scale with total table size and OOM-killed large tables.
        let resolved =
            resolve_data_files_by_path(snapshot, &table, &input_paths.iter().copied().collect())
                .await?;

        // 3. Collect rewritten data files (to be replaced), preserving plan order and
        //    silently skipping paths that are no longer present in the snapshot.
        let rewritten_data_files: Vec<DataFile> = input_paths
            .iter()
            .filter_map(|path| resolved.get(*path).cloned())
            .collect();

        // 4. Collect added data files (newly written) from all plans
        let added_data_files: Vec<DataFile> = rewrite_results
            .iter()
            .flat_map(|rr| rr.output_data_files.iter().cloned())
            .collect();

        Ok((added_data_files, rewritten_data_files))
    }

    /// Rewrites files from results: file collection, validation, and commit.
    ///
    /// # Errors
    ///
    /// Propagates errors from `collect_files_from_results()` and `rewrite_files()`.
    pub async fn rewrite_files_from_results(
        &self,
        rewrite_results: Vec<RewriteResult>,
        to_branch: &str,
    ) -> Result<Table> {
        let delete_cleanup_min_data_sequence_number = rewrite_results
            .first()
            .and_then(|result| result.plan.delete_cleanup_min_data_sequence_number);
        let (added_data_files, rewritten_data_files) = self
            .collect_files_from_results(&rewrite_results, to_branch)
            .await?;
        self.rewrite_files_with_delete_cleanup_sequence(
            added_data_files,
            rewritten_data_files,
            to_branch,
            delete_cleanup_min_data_sequence_number,
        )
        .await
    }

    /// Rewrites files from results, leaving out each result whose input data files received
    /// row-level deletes after the planned snapshot.
    ///
    /// The remaining results are committed together. A left-out result's output files are not
    /// referenced by the table, and its input files stay live for a later plan.
    ///
    /// Each time results are left out, the rest are committed again. After the configured retries
    /// end on a catalog commit conflict, one more attempt is made so that the delete check can
    /// run against the commit that caused the conflict.
    ///
    /// # Errors
    ///
    /// Returns the conflict error if every result conflicts, and propagates other errors from
    /// `collect_files_from_results()` and `rewrite_files()`.
    pub async fn rewrite_files_from_results_skipping_conflicts(
        &self,
        rewrite_results: Vec<RewriteResult>,
        to_branch: &str,
    ) -> Result<RewriteCommit> {
        // The bound is computed over every file in the planned snapshot, so it stays a valid lower
        // bound when results are left out and their inputs stay live.
        let delete_cleanup_min_data_sequence_number = rewrite_results
            .first()
            .and_then(|result| result.plan.delete_cleanup_min_data_sequence_number);
        let (added_data_files, rewritten_data_files) = self
            .collect_files_from_results(&rewrite_results, to_branch)
            .await?;

        let mut committed = rewrite_results;
        let mut skipped: Vec<RewriteResult> = Vec::new();
        // A catalog commit conflict names no files. With commit retries disabled it would end the
        // run before the delete check sees the commit that caused it, so it gets one more attempt.
        let mut conflict_attempt_used = false;
        loop {
            let skipped_inputs: HashSet<&str> = skipped
                .iter()
                .flat_map(|result| result.input_data_file_paths())
                .collect();
            let skipped_outputs: HashSet<&str> = skipped
                .iter()
                .flat_map(|result| result.output_data_files.iter().map(DataFile::file_path))
                .collect();
            let added = added_data_files
                .iter()
                .filter(|file| !skipped_outputs.contains(file.file_path()))
                .cloned()
                .collect();
            let rewritten = rewritten_data_files
                .iter()
                .filter(|file| !skipped_inputs.contains(file.file_path()))
                .cloned()
                .collect();

            let error = match self
                .rewrite_files_with_delete_cleanup_sequence(
                    added,
                    rewritten,
                    to_branch,
                    delete_cleanup_min_data_sequence_number,
                )
                .await
            {
                Ok(table) => {
                    return Ok(RewriteCommit {
                        table,
                        committed,
                        skipped,
                    });
                }
                Err(CompactionError::Iceberg(error)) => error,
                Err(error) => return Err(error),
            };

            if error.kind() == iceberg::ErrorKind::CatalogCommitConflicts && !conflict_attempt_used
            {
                conflict_attempt_used = true;
                continue;
            }
            let conflicting = conflicting_data_file_paths(&error);
            let (hit, rest): (Vec<_>, Vec<_>) = committed.into_iter().partition(|result| {
                result
                    .input_data_file_paths()
                    .any(|path| conflicting.contains(path))
            });
            // Stop when the error names no planned input, or nothing would be left to commit.
            if hit.is_empty() || rest.is_empty() {
                return Err(CompactionError::Iceberg(error));
            }
            tracing::warn!(
                "Skipping {} of {} rewrite results for table '{}': row-level deletes were added \
                 to their inputs after snapshot {}",
                hit.len(),
                hit.len() + rest.len() + skipped.len(),
                self.table_ident,
                self.starting_snapshot_id
            );
            skipped.extend(hit);
            committed = rest;
        }
    }

    /// Overwrites files from results: file collection, validation, and commit.
    ///
    /// # Errors
    ///
    /// Propagates errors from `collect_files_from_results()` and `overwrite_files()`.
    pub async fn overwrite_files_from_results(
        &self,
        rewrite_results: Vec<RewriteResult>,
        to_branch: &str,
    ) -> Result<Table> {
        let (added_data_files, rewritten_data_files) = self
            .collect_files_from_results(&rewrite_results, to_branch)
            .await?;
        self.overwrite_files(added_data_files, rewritten_data_files, to_branch)
            .await
    }

    /// Rewrites files with retry on transient failures (e.g., optimistic lock).
    ///
    /// # Errors
    ///
    /// Returns error if all retries exhausted or non-retryable error occurs.
    pub async fn rewrite_files(
        &self,
        added_data_files: Vec<DataFile>,
        rewritten_data_files: Vec<DataFile>,
        to_branch: &str,
    ) -> Result<Table> {
        self.rewrite_files_with_delete_cleanup_sequence(
            added_data_files,
            rewritten_data_files,
            to_branch,
            None,
        )
        .await
    }

    async fn rewrite_files_with_delete_cleanup_sequence(
        &self,
        added_data_files: Vec<DataFile>,
        rewritten_data_files: Vec<DataFile>,
        to_branch: &str,
        delete_cleanup_min_data_sequence_number: Option<i64>,
    ) -> Result<Table> {
        let data_files = added_data_files;
        let delete_files = rewritten_data_files;
        let snapshot_properties = self.configured_snapshot_properties();

        let operation = || {
            let catalog = self.catalog.clone();
            let table_ident = self.table_ident.clone();
            let data_files = data_files.clone();
            let delete_files = delete_files.clone();
            let use_starting_sequence_number = self.use_starting_sequence_number;
            let starting_snapshot_id = self.starting_snapshot_id;
            let metrics_recorder = self.metrics_recorder.clone();
            let snapshot_properties = snapshot_properties.clone();

            async move {
                // reload the table to get the latest state
                let table = catalog.load_table(&table_ident).await?;

                let schema_id = table.metadata().current_schema().schema_id();
                if schema_id != self.basic_schema_id {
                    return Err(iceberg::Error::new(
                        ErrorKind::DataInvalid,
                        format!(
                            "Schema ID mismatch: expected {}, found {}",
                            self.basic_schema_id, schema_id
                        ),
                    ));
                }

                let txn = Transaction::new(&table);

                // Custom snapshot properties (e.g. a writer's commit watermark) come from the real
                // parent, which iceberg-rust re-reads when a retry rebases onto a newer head.
                // The rewrite materialized the deletes that were visible at `starting_snapshot_id`.
                // `validate_from_snapshot_id` rejects the commit, on every attempt, when a delete
                // added after that snapshot applies to a replaced data file but not to the added
                // files: committing would bring the deleted rows back.
                let mut rewrite_action = if use_starting_sequence_number {
                    // TODO: avoid retry if the snapshot_id is not found
                    if let Some(snapshot) = table.metadata().snapshot_by_id(starting_snapshot_id) {
                        txn.rewrite_files()
                            .set_enable_delete_filter_manager(true)
                            .add_data_files(data_files)
                            .delete_files(delete_files)
                            .set_target_branch(to_branch.to_owned())
                            .set_new_data_file_sequence_number(snapshot.sequence_number())
                            .set_check_file_existence(true)
                            .set_inherit_parent_snapshot_properties(true)
                            .validate_from_snapshot_id(starting_snapshot_id)
                    } else {
                        return Err(iceberg::Error::new(
                            ErrorKind::Unexpected,
                            format!(
                                "No snapshot found with the given snapshot_id {starting_snapshot_id}"
                            ),
                        ));
                    }
                } else {
                    // The added files get a new data sequence number here, so any new equality
                    // delete that can match a replaced file is a conflict (as in Java).
                    txn.rewrite_files()
                        .set_enable_delete_filter_manager(true)
                        .add_data_files(data_files)
                        .delete_files(delete_files)
                        .set_target_branch(to_branch.to_owned())
                        .set_check_file_existence(true)
                        .set_inherit_parent_snapshot_properties(true)
                        .validate_from_snapshot_id(starting_snapshot_id)
                };

                if let Some(sequence_number) = delete_cleanup_min_data_sequence_number {
                    rewrite_action = rewrite_action
                        .set_delete_file_cleanup_min_data_sequence_number(sequence_number);
                }

                // Configured properties take precedence over the inherited parent properties.
                if !snapshot_properties.is_empty() {
                    rewrite_action.set_snapshot_properties(snapshot_properties);
                }

                let txn = rewrite_action.apply(txn)?;
                match txn.commit(catalog.as_ref()).await {
                    Ok(table) => {
                        // Update metrics after a successful commit
                        metrics_recorder.record_commit_success();
                        Ok(table)
                    }
                    Err(commit_err) => {
                        metrics_recorder.record_commit_failure();

                        tracing::error!(
                            "Commit attempt failed for table '{}': {:?}. Will retry if applicable.",
                            table_ident,
                            commit_err
                        );
                        Err(commit_err)
                    }
                }
            }
        };

        let retry_strategy = ExponentialBuilder::default()
            .with_min_delay(self.config.retry_initial_delay)
            .with_max_delay(self.config.retry_max_delay)
            .with_max_times(self.config.max_retries as usize);

        operation
            .retry(retry_strategy)
            .when(|e| {
                matches!(e.kind(), iceberg::ErrorKind::DataInvalid)
                    || matches!(e.kind(), iceberg::ErrorKind::Unexpected)
                    || matches!(e.kind(), iceberg::ErrorKind::CatalogCommitConflicts)
            })
            .notify(|e, d| {
                // Notify the user about the error
                // TODO: add metrics
                tracing::info!("Retrying Compaction failed {:?} after {:?}", e, d);
            })
            .await
            .map_err(|e: iceberg::Error| CompactionError::from(e)) // Convert backon::Error to your CompactionError
    }

    /// Overwrites files with retry on transient failures (e.g., optimistic lock).
    ///
    /// # Errors
    ///
    /// Returns error if all retries exhausted or non-retryable error occurs.
    pub async fn overwrite_files(
        &self,
        added_data_files: Vec<DataFile>,
        rewritten_data_files: Vec<DataFile>,
        to_branch: &str,
    ) -> Result<Table> {
        let data_files = added_data_files;
        let delete_files = rewritten_data_files;
        let snapshot_properties = self.configured_snapshot_properties();

        let operation = || {
            let catalog = self.catalog.clone();
            let table_ident = self.table_ident.clone();
            let data_files = data_files.clone();
            let delete_files = delete_files.clone();
            let use_starting_sequence_number = self.use_starting_sequence_number;
            let starting_snapshot_id = self.starting_snapshot_id;
            let metrics_recorder = self.metrics_recorder.clone();
            let snapshot_properties = snapshot_properties.clone();

            async move {
                // reload the table to get the latest state
                let table = catalog.load_table(&table_ident).await?;

                let schema_id = table.metadata().current_schema().schema_id();
                if schema_id != self.basic_schema_id {
                    return Err(iceberg::Error::new(
                        ErrorKind::DataInvalid,
                        format!(
                            "Schema ID mismatch: expected {}, found {}",
                            self.basic_schema_id, schema_id
                        ),
                    ));
                }

                let txn = Transaction::new(&table);

                // TODO: support validation of data files and delete files with starting snapshot before applying the rewrite
                let overwrite_action = if use_starting_sequence_number {
                    // TODO: avoid retry if the snapshot_id is not found
                    if let Some(snapshot) = table.metadata().snapshot_by_id(starting_snapshot_id) {
                        let mut action = txn
                            .overwrite_files()
                            .add_data_files(data_files)
                            .delete_files(delete_files)
                            .set_target_branch(to_branch.to_owned())
                            .set_new_data_file_sequence_number(snapshot.sequence_number())
                            .set_check_file_existence(true);
                        let mut merged = custom_snapshot_properties(snapshot);
                        merged.extend(snapshot_properties.clone());
                        action.set_snapshot_properties(merged);
                        action
                    } else {
                        return Err(iceberg::Error::new(
                            ErrorKind::Unexpected,
                            format!(
                                "No snapshot found with the given snapshot_id {starting_snapshot_id}"
                            ),
                        ));
                    }
                } else {
                    let mut action = txn
                        .overwrite_files()
                        .add_data_files(data_files)
                        .delete_files(delete_files)
                        .set_target_branch(to_branch.to_owned())
                        .set_check_file_existence(true);
                    if let Some(snapshot) = table.metadata().snapshot_for_ref(to_branch) {
                        let mut merged = custom_snapshot_properties(snapshot);
                        merged.extend(snapshot_properties.clone());
                        action.set_snapshot_properties(merged);
                    }
                    action
                };

                let txn = overwrite_action.apply(txn)?;
                match txn.commit(catalog.as_ref()).await {
                    Ok(table) => {
                        // Update metrics after a successful commit
                        metrics_recorder.record_commit_success();
                        Ok(table)
                    }
                    Err(commit_err) => {
                        metrics_recorder.record_commit_failure();

                        tracing::error!(
                            "Commit attempt failed for table '{}': {:?}. Will retry if applicable.",
                            table_ident,
                            commit_err
                        );
                        Err(commit_err)
                    }
                }
            }
        };

        let retry_strategy = ExponentialBuilder::default()
            .with_min_delay(self.config.retry_initial_delay)
            .with_max_delay(self.config.retry_max_delay)
            .with_max_times(self.config.max_retries as usize);

        operation
            .retry(retry_strategy)
            .when(|e| {
                matches!(e.kind(), iceberg::ErrorKind::DataInvalid)
                    || matches!(e.kind(), iceberg::ErrorKind::Unexpected)
                    || matches!(e.kind(), iceberg::ErrorKind::CatalogCommitConflicts)
            })
            .notify(|e, d| {
                // Notify the user about the error
                // TODO: add metrics
                tracing::info!("Retrying Compaction failed {:?} after {:?}", e, d);
            })
            .await
            .map_err(|e: iceberg::Error| CompactionError::from(e))
    }
}

/// Known Iceberg snapshot summary keys managed by `SnapshotSummaryCollector`
/// and `update_snapshot_summaries`.
///
/// These keys are auto-computed by iceberg-rust during snapshot production and must
/// NOT be copied from the previous snapshot — doing so would overwrite the correctly
/// recalculated values. Only properties whose keys are *not* in this list (and don't
/// start with `"partitions."`) are considered custom metadata that must be preserved.
const KNOWN_SNAPSHOT_SUMMARY_KEYS: &[&str] = &[
    "added-data-files",
    "added-delete-files",
    "added-equality-delete-files",
    "added-position-delete-files",
    "added-files-size",
    "added-records",
    "added-equality-deletes",
    "added-position-deletes",
    "deleted-data-files",
    "removed-delete-files",
    "removed-equality-delete-files",
    "removed-position-delete-files",
    "removed-files-size",
    "deleted-records",
    "removed-equality-deletes",
    "removed-position-deletes",
    "total-data-files",
    "total-delete-files",
    "total-files-size",
    "total-records",
    "total-equality-deletes",
    "total-position-deletes",
    "changed-partition-count",
];

/// Extracts non-standard (custom) properties from a snapshot's summary.
fn custom_snapshot_properties(snapshot: &Snapshot) -> HashMap<String, String> {
    snapshot
        .summary()
        .additional_properties
        .iter()
        .filter(|(k, _)| {
            !KNOWN_SNAPSHOT_SUMMARY_KEYS.contains(&k.as_str()) && !k.starts_with("partitions.")
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Compaction plan describing files to rewrite and target commit location.
#[derive(Debug, Clone)]
pub struct CompactionPlan {
    /// Group of files to be compacted together
    pub file_group: FileGroup,
    /// Target branch for committing the compaction result
    pub to_branch: Cow<'static, str>,
    /// Snapshot ID from which files were selected
    pub snapshot_id: i64,
    /// Minimum data sequence among files with applicable deletes in the planned snapshot.
    delete_cleanup_min_data_sequence_number: Option<i64>,
}

impl CompactionPlan {
    /// Creates a new compaction plan.
    pub fn new(
        file_group: FileGroup,
        to_branch: impl Into<Cow<'static, str>>,
        snapshot_id: i64,
    ) -> Self {
        Self {
            file_group,
            to_branch: to_branch.into(),
            snapshot_id,
            delete_cleanup_min_data_sequence_number: None,
        }
    }

    pub(crate) fn with_delete_cleanup_min_data_sequence_number(
        mut self,
        sequence_number: Option<i64>,
    ) -> Self {
        self.delete_cleanup_min_data_sequence_number = sequence_number;
        self
    }

    /// Creates an empty plan for testing.
    pub fn dummy() -> Self {
        Self {
            file_group: FileGroup::empty(),
            to_branch: Cow::Borrowed(MAIN_BRANCH),
            snapshot_id: UNASSIGNED_SNAPSHOT_ID,
            delete_cleanup_min_data_sequence_number: None,
        }
    }

    /// Returns total number of files to be compacted.
    pub fn file_count(&self) -> usize {
        self.file_group.input_files_count()
    }

    /// Returns total size in bytes of files to be compacted.
    pub fn total_bytes(&self) -> u64 {
        self.file_group.input_total_bytes()
    }

    /// Returns whether this plan has any files to compact.
    /// Returns `false` if the file group is empty, `true` otherwise.
    pub fn has_files(&self) -> bool {
        !self.file_group.is_empty()
    }

    /// Returns recommended executor parallelism from file group.
    pub fn recommended_executor_parallelism(&self) -> usize {
        self.file_group.executor_parallelism
    }

    /// Returns recommended output parallelism from file group.
    pub fn recommended_output_parallelism(&self) -> usize {
        self.file_group.output_parallelism
    }
}

/// Planner for generating compaction plans from table snapshots.
pub struct CompactionPlanner {
    config: CompactionPlanningConfig,
}

impl CompactionPlanner {
    /// Creates a new planner with the given configuration.
    pub fn new(config: CompactionPlanningConfig) -> Self {
        Self { config }
    }

    /// Plans compaction for a specific branch.
    ///
    /// # Returns
    ///
    /// Vector of `CompactionPlan` based on file grouping strategy.
    ///
    /// # Errors
    ///
    /// Returns error if branch snapshot not found or file grouping fails.
    pub async fn plan_compaction_with_branch(
        &self,
        table: &Table,
        to_branch: &str,
    ) -> Result<Vec<CompactionPlan>> {
        if let Some(branch_snapshot) = table.metadata().snapshot_for_ref(to_branch) {
            // Step 1: Group files for compaction (extensible)
            let (file_groups, delete_cleanup_min_data_sequence_number) = self
                .group_files_for_compaction(table, branch_snapshot.snapshot_id())
                .await?;

            // Convert each FileGroup to a separate CompactionPlan
            // Filter out empty plans to avoid unnecessary processing
            let plans = file_groups
                .into_iter()
                .map(|file_group| {
                    CompactionPlan::new(
                        file_group,
                        to_branch.to_owned(),
                        branch_snapshot.snapshot_id(),
                    )
                    .with_delete_cleanup_min_data_sequence_number(
                        delete_cleanup_min_data_sequence_number,
                    )
                })
                .filter(|plan| plan.has_files())
                .collect();

            Ok(plans)
        } else {
            Ok(vec![])
        }
    }

    /// Plans compaction for the main branch.
    pub async fn plan_compaction(&self, table: &Table) -> Result<Vec<CompactionPlan>> {
        self.plan_compaction_with_branch(table, MAIN_BRANCH).await
    }

    /// Customization point for file grouping logic.
    ///
    /// Default implementation uses `FileStrategy`. Override for custom behavior.
    async fn group_files_for_compaction(
        &self,
        table: &Table,
        snapshot_id: i64,
    ) -> Result<(Vec<FileGroup>, Option<i64>)> {
        use crate::file_selection::PlanStrategy;

        let strategy = PlanStrategy::try_from(&self.config)?;
        let tasks = FileSelector::scan_data_files(table, snapshot_id).await?;
        let min_sequence = FileSelector::delete_cleanup_min_data_sequence_number(&tasks);
        let file_groups = FileSelector::group_tasks_with_strategy(tasks, strategy, &self.config)?;
        Ok((file_groups, min_sequence))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::array::{Int32Array, Int64Array, StringArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::record_batch::RecordBatch;
    use futures::TryStreamExt;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
    use iceberg::metadata_columns::{
        RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_ROW_ID,
        RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_FIELD_ID_ROW_ID,
    };
    use iceberg::spec::{
        DataFile, FormatVersion, MAIN_BRANCH, NestedField, NullOrder, PrimitiveType, Schema, Type,
    };
    use iceberg::table::Table;
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::base_writer::equality_delete_writer::{
        EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
    };
    use iceberg::writer::base_writer::position_delete_file_writer::PositionDeleteFileWriterBuilder;
    use iceberg::writer::delta_writer::{DELETE_OP, DeltaWriterBuilder, INSERT_OP};
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator,
    };
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
    use itertools::Itertools;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use tempfile::TempDir;
    use uuid::Uuid;

    use crate::CompactionError;
    // Additional imports for new tests
    use crate::compaction::{
        CommitConsistencyParams, CommitManagerRetryConfig, CompactionPlan, RewriteResult,
        UNASSIGNED_SNAPSHOT_ID,
    };
    use crate::compaction::{
        CompactionBuilder, CompactionPlanner, conflicting_data_file_paths,
        resolve_data_files_by_path,
    };
    use crate::config::{
        CompactionConfigBuilder, CompactionExecutionConfigBuilder, CompactionPlanningConfig,
        SmallFilesConfigBuilder,
    };
    use crate::executor::{ExecutorType, RewriteFilesStat};
    use crate::file_selection::FileGroup;

    mod file_group_scope;
    mod skip_conflicts;

    // ----------------------
    // Test helpers to reduce duplication
    // ----------------------

    struct TestEnv {
        #[allow(dead_code)]
        temp_dir: TempDir,
        warehouse_location: String,
        catalog: Arc<MemoryCatalog>,
        table_ident: TableIdent,
        table: Table,
    }

    async fn create_test_env() -> TestEnv {
        let temp_dir = TempDir::new().unwrap();
        let warehouse_location = temp_dir.path().to_str().unwrap().to_owned();
        let catalog = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        warehouse_location.clone(),
                    )]),
                )
                .await
                .unwrap(),
        );

        let namespace_ident = NamespaceIdent::new("test_namespace".into());
        create_namespace(catalog.as_ref(), &namespace_ident).await;

        let table_ident = TableIdent::new(namespace_ident.clone(), "test_table".into());
        create_table(catalog.as_ref(), &table_ident).await;

        let table = catalog.load_table(&table_ident).await.unwrap();

        TestEnv {
            temp_dir,
            warehouse_location,
            catalog,
            table_ident,
            table,
        }
    }

    async fn append_and_commit<C: Catalog>(
        table: &Table,
        catalog: &C,
        data_files: Vec<DataFile>,
    ) -> Table {
        let transaction = Transaction::new(table);
        let append_action = transaction.fast_append().add_data_files(data_files);
        let tx = append_action.apply(transaction).unwrap();
        tx.commit(catalog).await.unwrap()
    }

    async fn write_simple_files(
        table: &Table,
        warehouse_location: &str,
        suffix_prefix: &str,
        count: usize,
    ) -> Vec<DataFile> {
        let mut all = Vec::new();
        for i in 0..count {
            let mut writer = build_simple_data_writer(
                table,
                warehouse_location.to_owned(),
                &format!("{suffix_prefix}_{i}"),
            )
            .await;
            let batch = create_test_record_batch(&simple_table_schema());
            writer.write(batch).await.unwrap();
            let files = writer.close().await.unwrap();
            all.extend(files);
        }
        all
    }

    async fn create_namespace<C: Catalog>(catalog: &C, namespace_ident: &NamespaceIdent) {
        let _ = catalog
            .create_namespace(namespace_ident, HashMap::new())
            .await
            .unwrap();
    }

    fn simple_table_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    fn simple_table_schema_with_pos() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "pos", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap()
    }

    async fn create_table<C: Catalog>(catalog: &C, table_ident: &TableIdent) {
        let _ = catalog
            .create_table(
                &table_ident.namespace,
                TableCreation::builder()
                    .name(table_ident.name().into())
                    .schema(simple_table_schema())
                    .build(),
            )
            .await
            .unwrap();
    }

    fn create_test_record_batch_with_pos(iceberg_schema: &Schema, insert: bool) -> RecordBatch {
        let id_array = Int32Array::from(vec![1, 2, 3]);
        let name_array = StringArray::from(vec!["Alice", "Bob", "Charlie"]);
        let op = if insert { INSERT_OP } else { DELETE_OP };
        let pos_array = Int32Array::from(vec![op, op, op]);

        // Convert iceberg schema to arrow schema to ensure field ID consistency
        let arrow_schema = schema_to_arrow_schema(iceberg_schema).unwrap();

        RecordBatch::try_new(Arc::new(arrow_schema), vec![
            Arc::new(id_array),
            Arc::new(name_array),
            Arc::new(pos_array),
        ])
        .unwrap()
    }

    fn create_test_record_batch(iceberg_schema: &Schema) -> RecordBatch {
        let id_array = Int32Array::from(vec![1, 2, 3]);
        let name_array = StringArray::from(vec!["Alice", "Bob", "Charlie"]);

        // Convert iceberg schema to arrow schema to ensure field ID consistency
        let arrow_schema = schema_to_arrow_schema(iceberg_schema).unwrap();

        RecordBatch::try_new(Arc::new(arrow_schema), vec![
            Arc::new(id_array),
            Arc::new(name_array),
        ])
        .unwrap()
    }

    /// Creates a large record batch (1000 rows) for tests that need files
    /// significantly larger than the small test files (~1.3 KB).
    fn create_test_record_batch_large(iceberg_schema: &Schema) -> RecordBatch {
        let ids: Vec<i32> = (0..1000).collect();
        let names: Vec<String> = (0..1000).map(|i| format!("name_{i:0>100}")).collect();
        let id_array = Int32Array::from(ids);
        let name_array = StringArray::from(names.iter().map(|s| s.as_str()).collect::<Vec<_>>());

        let arrow_schema = schema_to_arrow_schema(iceberg_schema).unwrap();

        RecordBatch::try_new(Arc::new(arrow_schema), vec![
            Arc::new(id_array),
            Arc::new(name_array),
        ])
        .unwrap()
    }

    async fn build_equality_delta_writer(
        table: &Table,
        warehouse_location: String,
        unique_column_ids: Vec<i32>,
    ) -> impl IcebergWriter {
        let table_schema = table.metadata().current_schema().clone();
        let unique_uuid_suffix = Uuid::now_v7().to_string();

        let location_generator =
            DefaultLocationGenerator::with_data_location(warehouse_location.clone());
        let file_name_generator = DefaultFileNameGenerator::new(
            "data".to_owned(),
            Some(unique_uuid_suffix.clone()),
            iceberg::spec::DataFileFormat::Parquet,
        );

        let data_file_builder = DataFileWriterBuilder::new(RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(WriterProperties::builder().build(), table_schema.clone()),
            1024 * 1024,
            table.file_io().clone(),
            location_generator.clone(),
            file_name_generator.clone(),
        ));

        let position_delete_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(
                        2147483546,
                        "file_path",
                        Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                    NestedField::required(2147483545, "pos", Type::Primitive(PrimitiveType::Long))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        let position_delete_builder =
            PositionDeleteFileWriterBuilder::new(RollingFileWriterBuilder::new(
                ParquetWriterBuilder::new(WriterProperties::new(), position_delete_schema),
                1024 * 1024,
                table.file_io().clone(),
                location_generator.clone(),
                file_name_generator.clone(),
            ));

        let equality_delete_config =
            EqualityDeleteWriterConfig::new(unique_column_ids.clone(), table_schema.clone())
                .unwrap();
        let equality_delete_builder = EqualityDeleteFileWriterBuilder::new(
            RollingFileWriterBuilder::new(
                ParquetWriterBuilder::new(
                    WriterProperties::new(),
                    Arc::new(
                        Schema::builder()
                            .with_fields(
                                unique_column_ids
                                    .iter()
                                    .map(|id| table_schema.field_by_id(*id).unwrap().clone())
                                    .collect_vec(),
                            )
                            .build()
                            .unwrap(),
                    ),
                ),
                1024 * 1024,
                table.file_io().clone(),
                location_generator,
                file_name_generator,
            ),
            equality_delete_config,
        );

        DeltaWriterBuilder::new(
            data_file_builder,
            position_delete_builder,
            equality_delete_builder,
            unique_column_ids,
            table_schema,
        )
        .build(None)
        .await
        .unwrap()
    }

    async fn build_simple_data_writer(
        table: &Table,
        warehouse_location: String,
        file_name_suffix: &str,
    ) -> impl IcebergWriter {
        let table_schema = table.metadata().current_schema();

        // Set up writer
        let location_generator = DefaultLocationGenerator::with_data_location(warehouse_location);

        let file_name_generator = DefaultFileNameGenerator::new(
            "data".to_owned(),
            Some(file_name_suffix.to_owned()),
            iceberg::spec::DataFileFormat::Parquet,
        );

        let rolling_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(WriterProperties::builder().build(), table_schema.clone()),
            table.file_io().clone(),
            location_generator,
            file_name_generator,
        );

        let data_file_builder = DataFileWriterBuilder::new(rolling_writer_builder);

        data_file_builder.build(None).await.unwrap()
    }

    async fn load_data_files_from_snapshot(table: &Table, branch: &str) -> Vec<DataFile> {
        let snapshot = table.metadata().snapshot_for_ref(branch).unwrap();
        let manifest_list = table
            .object_cache()
            .get_manifest_list(snapshot, &table.metadata_ref())
            .await
            .unwrap();

        let mut data_files = Vec::new();
        for manifest in manifest_list.entries() {
            let manifest_file = manifest.load_manifest(table.file_io()).await.unwrap();
            for entry in manifest_file.entries() {
                if entry.is_alive() {
                    data_files.push(entry.data_file().clone());
                }
            }
        }
        data_files
    }

    fn assert_compaction_stats(
        stats: &RewriteFilesStat,
        expected_input_count: usize,
        allow_output_increase: bool,
    ) {
        assert_eq!(stats.input_files_count, expected_input_count);
        if !allow_output_increase {
            assert!(stats.output_files_count <= expected_input_count);
        }
        assert!(stats.output_files_count > 0);
        assert!(stats.input_total_bytes > 0);
        assert!(stats.output_total_bytes > 0);
    }

    fn create_default_compaction(
        catalog: Arc<dyn Catalog>,
        table_ident: TableIdent,
    ) -> crate::compaction::Compaction {
        CompactionBuilder::new(catalog, table_ident)
            .with_config(Arc::new(
                CompactionConfigBuilder::default().build().unwrap(),
            ))
            .build()
    }

    /// Creates a V3 table, which is what deletion vectors require.
    async fn create_v3_test_env() -> TestEnv {
        let temp_dir = TempDir::new().unwrap();
        let warehouse_location = temp_dir.path().to_str().unwrap().to_owned();
        let catalog = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        warehouse_location.clone(),
                    )]),
                )
                .await
                .unwrap(),
        );

        let namespace_ident = NamespaceIdent::new("test_namespace".into());
        create_namespace(catalog.as_ref(), &namespace_ident).await;

        let table_ident = TableIdent::new(namespace_ident.clone(), "test_table_v3".into());
        catalog
            .create_table(
                &table_ident.namespace,
                TableCreation::builder()
                    .name(table_ident.name().into())
                    .schema(simple_table_schema())
                    .format_version(iceberg::spec::FormatVersion::V3)
                    .build(),
            )
            .await
            .unwrap();

        let table = catalog.load_table(&table_ident).await.unwrap();
        assert_eq!(
            table.metadata().format_version(),
            iceberg::spec::FormatVersion::V3,
            "the fixture must actually be V3, or deletion vectors are not exercised"
        );

        TestEnv {
            temp_dir,
            warehouse_location,
            catalog,
            table_ident,
            table,
        }
    }

    /// Writes **one** Puffin file containing a deletion vector for each entry in `deletes`, and
    /// returns the delete-file entries that reference the blobs inside it.
    ///
    /// A single Puffin carrying several deletion vectors is the case that distinguishes a correct
    /// implementation from a broken one: anything that reasons about deletion vectors by *file path*
    /// rather than by blob will treat these as one unit, and retiring one will silently retire the
    /// other — resurrecting rows. Note `iceberg-rust`'s own `DeletionVectorWriter` emits one Puffin
    /// per data file, so this shape only arises from other engines and has to be built by hand.
    async fn write_shared_puffin_deletion_vectors(
        table: &Table,
        warehouse_location: &str,
        deletes: &[(String, u64)],
    ) -> Vec<DataFile> {
        let unpartitioned = (
            iceberg::spec::Struct::empty(),
            table.metadata().default_partition_spec_id(),
        );
        write_puffin_deletion_vectors(table, warehouse_location, deletes, |_| {
            unpartitioned.clone()
        })
        .await
    }

    /// Like [`write_shared_puffin_deletion_vectors`], with each delete entry placed in the
    /// partition (and spec) that `partition_of` returns for its referenced data file.
    async fn write_puffin_deletion_vectors(
        table: &Table,
        warehouse_location: &str,
        deletes: &[(String, u64)],
        partition_of: impl Fn(&str) -> (iceberg::spec::Struct, i32),
    ) -> Vec<DataFile> {
        use std::collections::HashMap as StdHashMap;

        use iceberg::puffin::{CompressionCodec, PuffinWriter};
        use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat};

        let puffin_path = format!(
            "{warehouse_location}/data/shared-deletes-{}.puffin",
            Uuid::now_v7()
        );
        let output = table.file_io().new_output(&puffin_path).unwrap();

        let mut writer = PuffinWriter::new(&output, StdHashMap::new(), false)
            .await
            .unwrap();

        for (referenced_data_file, position) in deletes {
            let mut delete_vector = iceberg::delete_vector::DeleteVector::default();
            delete_vector.insert(*position);

            let blob = delete_vector
                .to_puffin_blob(StdHashMap::from([
                    ("cardinality".to_owned(), "1".to_owned()),
                    (
                        "referenced-data-file".to_owned(),
                        referenced_data_file.clone(),
                    ),
                ]))
                .unwrap();

            writer.add(blob, CompressionCodec::None).await.unwrap();
        }

        let result = writer.close_with_metadata().await.unwrap();
        assert_eq!(
            result.blobs_metadata.len(),
            deletes.len(),
            "every deletion vector must have landed in the one Puffin file"
        );

        result
            .blobs_metadata
            .iter()
            .zip(deletes)
            .map(|(blob, (referenced_data_file, _))| {
                let (partition, partition_spec_id) = partition_of(referenced_data_file);
                DataFileBuilder::default()
                    .content(DataContentType::PositionDeletes)
                    .file_path(puffin_path.clone())
                    .file_format(DataFileFormat::Puffin)
                    .partition(partition)
                    .partition_spec_id(partition_spec_id)
                    .record_count(1)
                    .file_size_in_bytes(result.file_size_in_bytes)
                    .referenced_data_file(Some(referenced_data_file.clone()))
                    .content_offset(Some(blob.offset() as i64))
                    .content_size_in_bytes(Some(blob.length() as i64))
                    .build()
                    .unwrap()
            })
            .collect()
    }

    /// Reads the table and returns the surviving `id` values, sorted.
    async fn surviving_ids(table: &Table) -> Vec<i32> {
        use futures::TryStreamExt;

        let batches: Vec<RecordBatch> = table
            .scan()
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let mut ids = Vec::new();
        for batch in &batches {
            let column = batch
                .column_by_name("id")
                .expect("the test schema has an id column");
            let ids_array = column.as_any().downcast_ref::<Int32Array>().unwrap();
            ids.extend(ids_array.iter().flatten());
        }
        ids.sort_unstable();
        ids
    }

    /// End-to-end: a deletion vector must survive compaction of a *different* data file that shares
    /// its Puffin.
    ///
    /// This is the shape that separates a correct implementation from a broken one, and it is easy to
    /// get wrong in a test. Compacting *both* data files proves nothing: both deletion vectors become
    /// dangling, and dropping both is correct, so such a test passes even against an implementation
    /// that condemns deletion vectors by Puffin *path*. The discriminating case is one file rewritten
    /// and the other left alone — then the untouched file's deletion vector must stay live even though
    /// it sits in the same Puffin as one that is now dangling.
    ///
    /// A small file and a large file with a threshold between them is what forces that asymmetry, and
    /// the test asserts the asymmetry actually held rather than trusting the planner.
    #[tokio::test]
    async fn test_v3_compaction_keeps_a_live_deletion_vector_sharing_a_puffin() {
        let env = create_v3_test_env().await;
        let batch = create_test_record_batch(&simple_table_schema());

        // Small file: one batch of ids 1, 2, 3 — this one gets compacted.
        let small_files = write_simple_files(&env.table, &env.warehouse_location, "small", 1).await;
        assert_eq!(small_files.len(), 1);
        let small_path = small_files[0].file_path().to_owned();

        // Large file: ten batches — above the threshold, so compaction leaves it alone.
        let mut large_writer =
            build_simple_data_writer(&env.table, env.warehouse_location.clone(), "large").await;
        for _ in 0..10 {
            large_writer.write(batch.clone()).await.unwrap();
        }
        let large_files = large_writer.close().await.unwrap();
        assert_eq!(large_files.len(), 1);
        let large_path = large_files[0].file_path().to_owned();

        let small_size = small_files[0].file_size_in_bytes();
        let large_size = large_files[0].file_size_in_bytes();
        assert!(
            small_size < large_size,
            "fixture must produce genuinely different sizes, got {small_size} and {large_size}"
        );
        let small_file_threshold = (small_size + large_size) / 2;

        let mut all_files = small_files;
        all_files.extend(large_files);
        let table = append_and_commit(&env.table, env.catalog.as_ref(), all_files).await;

        // One Puffin, two deletion vectors: position 0 of each data file.
        let delete_files =
            write_shared_puffin_deletion_vectors(&table, &env.warehouse_location, &[
                (small_path.clone(), 0),
                (large_path.clone(), 0),
            ])
            .await;
        assert_eq!(
            delete_files[0].file_path(),
            delete_files[1].file_path(),
            "precondition: both deletion vectors must live in the SAME Puffin, or this proves nothing"
        );

        let transaction = Transaction::new(&table);
        let table = transaction
            .rewrite_files()
            .add_data_files(delete_files)
            .apply(transaction)
            .unwrap()
            .commit(env.catalog.as_ref())
            .await
            .unwrap();

        // 3 rows + 30 rows, less one deleted row from each file.
        let before = surviving_ids(&table).await;
        assert_eq!(before.len(), 31, "precondition: one row deleted per file");
        assert_eq!(
            before.iter().filter(|id| **id == 1).count(),
            9,
            "precondition: id=1 was deleted once from each file, leaving 9 of the 11 written"
        );

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(
                CompactionConfigBuilder::default()
                    .planning(CompactionPlanningConfig::SmallFiles(
                        SmallFilesConfigBuilder::default()
                            .small_file_threshold_bytes(small_file_threshold)
                            .build()
                            .unwrap(),
                    ))
                    .build()
                    .unwrap(),
            ))
            .build();

        let result = compaction
            .compact()
            .await
            .unwrap()
            .expect("compaction must actually run, not decline");

        // The whole point of the fixture: exactly one data file was rewritten, so the other file's
        // deletion vector is still live while its neighbour in the same Puffin is now dangling.
        assert_eq!(
            result.stats.input_data_file_count, 1,
            "exactly one *data* file must have been compacted, or the shared-Puffin asymmetry this \
             test depends on never arose; stats {:?}",
            result.stats
        );
        assert_eq!(
            result.stats.input_position_delete_file_count, 1,
            "the compacted file's deletion vector must have been consumed; stats {:?}",
            result.stats
        );

        let compacted = env.catalog.load_table(&env.table_ident).await.unwrap();
        let data_file_paths: Vec<String> = load_data_files_from_snapshot(&compacted, MAIN_BRANCH)
            .await
            .iter()
            .map(|file| file.file_path().to_owned())
            .collect();
        assert!(
            data_file_paths.contains(&large_path),
            "the large file must have been left in place, got {data_file_paths:?}"
        );

        let after = surviving_ids(&compacted).await;
        assert_eq!(
            after.len(),
            31,
            "compacting the small file must not resurrect the row deleted from the large file by a \
             deletion vector sharing the same Puffin"
        );
        assert_eq!(
            after.iter().filter(|id| **id == 1).count(),
            9,
            "the large file's deleted id=1 must still be deleted"
        );
    }

    /// A deletion vector committed between planning and commit for one group's input must not be
    /// lost: the strict commit fails, and the skipping commit leaves that group out and commits
    /// the other.
    #[tokio::test]
    async fn test_commit_skips_groups_whose_inputs_received_new_deletes() {
        let env = create_v3_test_env().await;
        let files = write_simple_files(&env.table, &env.warehouse_location, "input", 2).await;
        let (kept_path, hit_path) = (
            files[0].file_path().to_owned(),
            files[1].file_path().to_owned(),
        );
        let table = append_and_commit(&env.table, env.catalog.as_ref(), files).await;

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(
                CompactionConfigBuilder::default().build().unwrap(),
            ))
            .build();
        let plans = compaction.plan_compaction().await.unwrap();
        assert_eq!(plans.len(), 1);
        let execution_config = CompactionExecutionConfigBuilder::default().build().unwrap();
        // One group per input file, so the conflict hits exactly one group.
        let mut results = Vec::new();
        for task in plans[0].file_group.data_files.clone() {
            let plan = CompactionPlan::new(
                FileGroup::new(vec![task]),
                MAIN_BRANCH,
                plans[0].snapshot_id,
            );
            results.push(
                compaction
                    .rewrite_plan(plan, &execution_config, &table)
                    .await
                    .unwrap(),
            );
        }
        results.sort_by_key(|result| {
            result.plan.file_group.data_files[0].data_file_path() == hit_path
        });

        // Another writer deletes id=1 from the second input after planning.
        let deletes = write_shared_puffin_deletion_vectors(&table, &env.warehouse_location, &[(
            hit_path.clone(),
            0,
        )])
        .await;
        append_and_commit(&table, env.catalog.as_ref(), deletes).await;

        let err = compaction
            .commit_rewrite_results(results.clone())
            .await
            .expect_err("the strict commit must reject the conflicting group");
        let CompactionError::Iceberg(err) = err else {
            panic!("expected an iceberg conflict error, got {err:?}");
        };
        assert_eq!(
            conflicting_data_file_paths(&err),
            HashSet::from([hit_path.as_str()])
        );

        let commit = compaction
            .commit_rewrite_results_skipping_conflicts(results.clone())
            .await
            .unwrap();
        assert_eq!(
            commit
                .committed
                .iter()
                .flat_map(RewriteResult::input_data_file_paths)
                .collect::<Vec<_>>(),
            vec![kept_path.as_str()]
        );
        assert_eq!(
            commit
                .skipped
                .iter()
                .flat_map(RewriteResult::input_data_file_paths)
                .collect::<Vec<_>>(),
            vec![hit_path.as_str()]
        );

        let live_paths: HashSet<String> = load_data_files_from_snapshot(&commit.table, MAIN_BRANCH)
            .await
            .iter()
            .filter(|file| file.content_type() == iceberg::spec::DataContentType::Data)
            .map(|file| file.file_path().to_owned())
            .collect();
        let expected_paths: HashSet<String> = results[0]
            .output_data_files
            .iter()
            .map(|file| file.file_path().to_owned())
            .chain([hit_path])
            .collect();
        assert_eq!(live_paths, expected_paths);
        assert_eq!(surviving_ids(&commit.table).await, vec![1, 2, 2, 3, 3]);

        // With nothing left to commit, the conflict is returned instead.
        let err = compaction
            .commit_rewrite_results_skipping_conflicts(vec![results[1].clone()])
            .await
            .err()
            .expect("a commit where every group conflicts must fail");
        assert!(
            matches!(&err, CompactionError::Iceberg(err) if err.kind() == iceberg::ErrorKind::PreconditionFailed),
            "unexpected error {err:?}"
        );
    }

    #[tokio::test]
    async fn test_write_commit_and_compaction() {
        let env = create_test_env().await;
        let table = &env.table;

        let unique_column_ids = vec![1];
        let mut writer =
            build_equality_delta_writer(table, env.warehouse_location.clone(), unique_column_ids)
                .await;

        let insert_batch = create_test_record_batch_with_pos(&simple_table_schema_with_pos(), true);
        let delete_batch =
            create_test_record_batch_with_pos(&simple_table_schema_with_pos(), false);

        writer.write(insert_batch.clone()).await.unwrap();
        writer.write(delete_batch).await.unwrap();
        writer.write(insert_batch).await.unwrap();

        let data_files = writer.close().await.unwrap();
        let initial_file_count = data_files.len();

        let updated_table = append_and_commit(table, env.catalog.as_ref(), data_files).await;

        assert_eq!(updated_table.metadata().snapshots().len(), 1);
        let latest_snapshot = updated_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();

        let reloaded_table = env.catalog.load_table(&env.table_ident).await.unwrap();
        let current_snapshot = reloaded_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();
        assert_eq!(
            current_snapshot.snapshot_id(),
            latest_snapshot.snapshot_id()
        );

        let execution_config = CompactionExecutionConfigBuilder::default()
            .enable_validate_compaction(true)
            .build()
            .unwrap();

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(
                CompactionConfigBuilder::default()
                    .execution(execution_config)
                    .build()
                    .unwrap(),
            ))
            .build();

        let result = compaction.compact().await.unwrap().unwrap();
        assert_compaction_stats(&result.stats, initial_file_count, false);
    }

    #[tokio::test]
    async fn test_compaction_heals_duplicate_file_references_from_streaming_appends() {
        let env = create_test_env().await;
        let files = write_simple_files(&env.table, &env.warehouse_location, "batch", 2).await;
        // Streaming engine (Arroyo) appends by spec without cross-snapshot duplicate checking;
        // retried commits can add the exact same files across snapshots.
        let tx1 = Transaction::new(&env.table);
        let action1 = tx1
            .fast_append()
            .set_check_duplicate(false)
            .add_data_files(files.clone());
        let tx1 = action1.apply(tx1).unwrap();
        let table = tx1.commit(env.catalog.as_ref()).await.unwrap();

        let tx2 = Transaction::new(&table);
        let action2 = tx2
            .fast_append()
            .set_check_duplicate(false)
            .add_data_files(files);
        let tx2 = action2.apply(tx2).unwrap();
        let table = tx2.commit(env.catalog.as_ref()).await.unwrap();

        let snapshot = table.metadata().snapshot_for_ref(MAIN_BRANCH).unwrap();
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("total-data-files"),
            Some(&"4".to_owned())
        );

        let execution_config = CompactionExecutionConfigBuilder::default()
            .enable_validate_compaction(true)
            .build()
            .unwrap();

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(
                CompactionConfigBuilder::default()
                    .execution(execution_config)
                    .build()
                    .unwrap(),
            ))
            .build();
        let result = compaction.compact().await.unwrap().unwrap();
        assert!(result.stats.input_files_count >= 2);

        let reloaded = env.catalog.load_table(&env.table_ident).await.unwrap();
        let compacted_snapshot = reloaded.metadata().snapshot_for_ref(MAIN_BRANCH).unwrap();
        assert_eq!(
            compacted_snapshot
                .summary()
                .additional_properties
                .get("total-data-files"),
            Some(&"1".to_owned())
        );
    }

    /// Resolution must return exactly the requested paths, gathering them from across
    /// multiple manifests and ignoring every other file in the snapshot. This is the
    /// property that keeps commit memory proportional to the batch instead of to the
    /// whole table.
    #[tokio::test]
    async fn test_resolve_data_files_by_path_returns_only_requested_paths() {
        let env = create_test_env().await;

        // Two appends, so the snapshot spans more than one manifest.
        let first = write_simple_files(&env.table, &env.warehouse_location, "first", 2).await;
        let table = append_and_commit(&env.table, env.catalog.as_ref(), first.clone()).await;
        let second = write_simple_files(&table, &env.warehouse_location, "second", 2).await;
        let table = append_and_commit(&table, env.catalog.as_ref(), second.clone()).await;

        let snapshot = table.metadata().snapshot_for_ref(MAIN_BRANCH).unwrap();

        // Guard the premise of this test: the resolver must be crossing manifest boundaries.
        let manifest_count = table
            .object_cache()
            .get_manifest_list(snapshot, &table.metadata_ref())
            .await
            .unwrap()
            .entries()
            .len();
        assert!(
            manifest_count >= 2,
            "expected the snapshot to span multiple manifests, got {manifest_count}"
        );

        // One file from each manifest, plus a path that is not in the table at all.
        let requested = [
            first[0].file_path().to_owned(),
            second[0].file_path().to_owned(),
        ];
        let mut wanted: HashSet<&str> = requested.iter().map(String::as_str).collect();
        wanted.insert("s3://nonexistent/file.parquet");

        let resolved = resolve_data_files_by_path(snapshot, &table, &wanted)
            .await
            .unwrap();

        // The unknown path is dropped rather than erroring, and the real paths each
        // resolve to their own record.
        assert_eq!(resolved.len(), 2);
        for path in &requested {
            assert_eq!(resolved.get(path).unwrap().file_path(), path);
        }
    }

    /// An empty request must short-circuit *before* reading the manifest list, not merely
    /// happen to return an empty result because there was nothing to match. Proven with a
    /// snapshot whose `manifest_list` points at a path that does not exist: scanning a valid
    /// snapshot with an empty `wanted` set would also return an empty map even without the
    /// short-circuit, so that alone doesn't distinguish "skipped the read" from "did the read
    /// and it happened to match nothing". If the short-circuit were removed, this call would
    /// instead try to read the nonexistent path and return `Err`, so `.unwrap()` only survives
    /// while the empty-request check runs first.
    #[tokio::test]
    async fn test_resolve_data_files_by_path_short_circuits_on_empty_request() {
        let env = create_test_env().await;

        let bogus_snapshot = Arc::new(
            iceberg::spec::Snapshot::builder()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_timestamp_ms(0)
                .with_manifest_list(format!(
                    "{}/metadata/does-not-exist-{}.avro",
                    env.warehouse_location,
                    Uuid::new_v4()
                ))
                .with_summary(iceberg::spec::Summary {
                    operation: iceberg::spec::Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build(),
        );

        let resolved = resolve_data_files_by_path(&bogus_snapshot, &env.table, &HashSet::new())
            .await
            .unwrap();

        assert!(resolved.is_empty());
    }

    /// A live entry and a same-path tombstone from an earlier lifecycle can coexist in one
    /// manifest list -- deleting a file does not rewrite the *old* manifest that originally
    /// added it, and, empirically, the snapshot producer stops referencing that manifest once
    /// none of its entries are live rather than editing it in place. Resolution must return
    /// the live record and must not let the tombstone shadow it.
    ///
    /// Both entries are written into a *single* synthetic manifest, live first then the
    /// tombstone, deliberately rather than mirroring the two-separate-manifests shape the doc
    /// comment above describes. Two reasons:
    ///
    /// - `resolve_data_files_by_path` only re-checks its `resolved.len() == wanted.len()` early
    ///   exit *between* manifests, not between entries within one (`core/src/compaction/mod.rs`,
    ///   the `while let Some(manifest) = manifests.next().await` loop). With one path spread
    ///   across two manifests loaded concurrently via `buffer_unordered`, whichever manifest
    ///   happens to be visited first satisfies the exit on its own and the second manifest is
    ///   never even loaded -- so with a two-manifest layout, whether the tombstone is seen at
    ///   all (with or without the resolver's `is_alive` check) depends on manifest completion
    ///   order, which `buffer_unordered` does not guarantee. That made an earlier version of
    ///   this test pass 20/20 runs with the resolver's `!entry.is_alive()` check deleted, for a
    ///   different reason than the one below.
    /// - A single manifest's `entries()` are iterated in a fixed, sequential order with no
    ///   concurrency involved, so putting the live entry before the tombstone makes the
    ///   overwrite-if-both-are-inserted order deterministic: if the resolver's live/dead skip
    ///   is ever removed, the tombstone (inserted second) unconditionally overwrites the live
    ///   entry (inserted first) in the result map, every single run, not just probabilistically.
    ///
    /// The live and tombstone `DataFile`s also carry *different* `record_count`s for the same
    /// `file_path`, so the final assertion can tell which one the resolver actually returned.
    /// A real `overwrite_files().delete_files(...)` commit cannot produce that distinction to
    /// test against: `ReplaceFilesOperation::delete_entries` (`transaction/replace_files.rs`)
    /// looks up the still-live entry by path and clones *its* `DataFile` verbatim into the
    /// tombstone (`old_entry.data_file().clone()`), so a genuine tombstone is always
    /// byte-for-byte identical to the entry it replaces. An earlier version of this test built
    /// both entries from a real delete commit and asserted only `file_path`, which is identical
    /// either way regardless of the resolver's correctness. The manifest here is therefore
    /// built directly with `ManifestWriterBuilder`, independent of any commit, so the two
    /// entries can be given distinguishable `DataFile`s.
    #[tokio::test]
    async fn test_resolve_data_files_by_path_prefers_live_entry_over_tombstone() {
        let env = create_test_env().await;
        let table = &env.table;
        let schema = table.metadata().current_schema().clone();
        let partition_spec = table.metadata().default_partition_spec().as_ref().clone();

        let shared_path = format!(
            "{}/data/shadowed-{}.parquet",
            env.warehouse_location,
            Uuid::new_v4()
        );
        let build_data_file = |record_count: u64| {
            iceberg::spec::DataFileBuilder::default()
                .content(iceberg::spec::DataContentType::Data)
                .file_path(shared_path.clone())
                .file_format(iceberg::spec::DataFileFormat::Parquet)
                .partition_spec_id(partition_spec.spec_id())
                .record_count(record_count)
                .file_size_in_bytes(1)
                .build()
                .unwrap()
        };
        // Same path, deliberately different `record_count`s -- see the doc comment above.
        let live_data_file = build_data_file(1);
        let tombstone_data_file = build_data_file(999);
        assert_ne!(
            live_data_file.record_count(),
            tombstone_data_file.record_count(),
            "the live and tombstone records must be distinguishable for this test to \
             mean anything"
        );

        let manifest_path = format!(
            "{}/metadata/shadow-{}.avro",
            env.warehouse_location,
            Uuid::new_v4()
        );
        let mut manifest_writer = iceberg::spec::ManifestWriterBuilder::new(
            table.file_io().new_output(&manifest_path).unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v2_data();
        // Live first, tombstone second -- see the doc comment above for why the order
        // matters to this test's determinism.
        manifest_writer
            .add_existing_file(live_data_file.clone(), 1, 1, Some(1))
            .unwrap();
        manifest_writer
            .add_delete_file(tombstone_data_file.clone(), 1, Some(1))
            .unwrap();
        let mut manifest = manifest_writer.write_manifest_file().await.unwrap();
        // Real commits assign these at commit time; stamp them explicitly since this
        // manifest is never actually committed. Must be non-negative or the manifest list
        // writer below rejects it as "unassigned".
        manifest.sequence_number = 1;
        manifest.min_sequence_number = 1;

        let manifest_list_path = format!(
            "{}/metadata/test-manifest-list-{}.avro",
            env.warehouse_location,
            Uuid::new_v4()
        );
        let output_file = table.file_io().new_output(&manifest_list_path).unwrap();
        let file_writer = output_file.writer().await.unwrap();
        let mut writer = iceberg::spec::ManifestListWriter::v2(file_writer, 1, None, 1);
        writer.add_manifests(std::iter::once(manifest)).unwrap();
        writer.close().await.unwrap();

        let snapshot = Arc::new(
            iceberg::spec::Snapshot::builder()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_timestamp_ms(0)
                .with_manifest_list(manifest_list_path)
                .with_summary(iceberg::spec::Summary {
                    operation: iceberg::spec::Operation::Overwrite,
                    additional_properties: HashMap::new(),
                })
                .build(),
        );

        // Guard the premise: the manifest must contain both a live entry and a tombstone
        // for the shared path, in that order, otherwise this test isn't exercising the
        // shadowing case at all.
        let manifest_list = table
            .object_cache()
            .get_manifest_list(&snapshot, &table.metadata_ref())
            .await
            .unwrap();
        assert_eq!(manifest_list.entries().len(), 1);
        let loaded_manifest = manifest_list.entries()[0]
            .load_manifest(table.file_io())
            .await
            .unwrap();
        let statuses: Vec<_> = loaded_manifest
            .entries()
            .iter()
            .filter(|entry| entry.data_file().file_path() == shared_path)
            .map(|entry| entry.is_alive())
            .collect();
        assert_eq!(
            statuses,
            vec![true, false],
            "expected exactly one live entry followed by one tombstone for the shared path, \
             got is_alive()={statuses:?}"
        );

        let wanted: HashSet<&str> = std::iter::once(shared_path.as_str()).collect();
        let resolved = resolve_data_files_by_path(&snapshot, table, &wanted)
            .await
            .unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(
            resolved.get(&shared_path).unwrap().record_count(),
            live_data_file.record_count(),
            "resolver must return the live entry's record, not the tombstone's"
        );
    }

    #[tokio::test]
    async fn test_full_compaction() {
        let env = create_test_env().await;

        let data_files = write_simple_files(&env.table, &env.warehouse_location, "test", 3).await;
        let initial_file_count = data_files.len();
        let updated_table = append_and_commit(&env.table, env.catalog.as_ref(), data_files).await;

        let snapshot_before = updated_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();

        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());
        let result = compaction.compact().await.unwrap().unwrap();

        assert_compaction_stats(&result.stats, initial_file_count, false);

        let final_table = result.table.unwrap();
        let snapshot_after = final_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();
        assert_ne!(snapshot_before.snapshot_id(), snapshot_after.snapshot_id());
    }

    async fn configure_v3_lineage_table<C: Catalog>(
        table: &Table,
        catalog: &C,
        sorted: bool,
    ) -> Table {
        let transaction = Transaction::new(table);
        let upgrade = transaction
            .upgrade_table_version()
            .set_format_version(FormatVersion::V3);
        let transaction = upgrade.apply(transaction).unwrap();
        let transaction = if sorted {
            let replace_sort_order = transaction.replace_sort_order().asc("id", NullOrder::First);
            replace_sort_order.apply(transaction).unwrap()
        } else {
            transaction
        };
        transaction.commit(catalog).await.unwrap()
    }

    async fn assert_v3_row_lineage_preserved(sorted: bool) {
        let env = create_test_env().await;
        let table = configure_v3_lineage_table(&env.table, env.catalog.as_ref(), sorted).await;

        let first_files =
            write_simple_files(&table, &env.warehouse_location, "lineage_first", 2).await;
        let table = append_and_commit(&table, env.catalog.as_ref(), first_files).await;
        let second_files =
            write_simple_files(&table, &env.warehouse_location, "lineage_second", 1).await;
        let table = append_and_commit(&table, env.catalog.as_ref(), second_files).await;

        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());
        let plans = compaction.plan_compaction().await.unwrap();
        assert_eq!(plans.len(), 1);

        let mut expected_lineage = plans[0]
            .file_group
            .data_files
            .iter()
            .flat_map(|task| {
                let first_row_id = task
                    .first_row_id
                    .expect("V3 data file must have first_row_id");
                let data_sequence_number = task
                    .data_sequence_number
                    .expect("V3 data file must have a data sequence number");
                [1, 2, 3].into_iter().enumerate().map(move |(pos, id)| {
                    (
                        id,
                        first_row_id + i64::try_from(pos).unwrap(),
                        data_sequence_number,
                    )
                })
            })
            .collect::<Vec<_>>();
        expected_lineage.sort_unstable();
        assert_eq!(expected_lineage.len(), 9);
        assert_eq!(
            expected_lineage
                .iter()
                .map(|(_, _, sequence_number)| *sequence_number)
                .collect::<HashSet<_>>()
                .len(),
            2
        );

        let result = compaction.compact().await.unwrap().unwrap();
        assert_eq!(result.data_files.len(), 1);

        let mut actual_lineage = Vec::new();
        for output_file in &result.data_files {
            let input = table.file_io().new_input(output_file.file_path()).unwrap();
            let content = input.read().await.unwrap();
            let builder = ParquetRecordBatchReaderBuilder::try_new(content).unwrap();
            let schema = builder.schema();
            let id_index = schema.index_of("id").unwrap();
            let row_id_index = schema.index_of(RESERVED_COL_NAME_ROW_ID).unwrap();
            let sequence_number_index = schema
                .index_of(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
                .unwrap();
            assert_eq!(
                schema.field(row_id_index).metadata()[PARQUET_FIELD_ID_META_KEY],
                RESERVED_FIELD_ID_ROW_ID.to_string()
            );
            assert_eq!(
                schema.field(sequence_number_index).metadata()[PARQUET_FIELD_ID_META_KEY],
                RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER.to_string()
            );

            for batch in builder.build().unwrap() {
                let batch = batch.unwrap();
                let ids = batch
                    .column(id_index)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let row_ids = batch
                    .column(row_id_index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let sequence_numbers = batch
                    .column(sequence_number_index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                actual_lineage.extend((0..batch.num_rows()).map(|row| {
                    (
                        ids.value(row),
                        row_ids.value(row),
                        sequence_numbers.value(row),
                    )
                }));
            }
        }

        if sorted {
            assert_eq!(
                actual_lineage
                    .iter()
                    .map(|(id, _, _)| *id)
                    .collect::<Vec<_>>(),
                vec![1, 1, 1, 2, 2, 2, 3, 3, 3]
            );
        }
        actual_lineage.sort_unstable();
        assert_eq!(actual_lineage, expected_lineage);

        let final_table = result.table.as_ref().unwrap();
        let batches = final_table
            .scan()
            .select([
                "id",
                RESERVED_COL_NAME_ROW_ID,
                RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
            ])
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut scanned_lineage = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let row_ids = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let sequence_numbers = cast(batch.column(2), &DataType::Int64).unwrap();
                let sequence_numbers = sequence_numbers
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| {
                        (
                            ids.value(row),
                            row_ids.value(row),
                            sequence_numbers.value(row),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        scanned_lineage.sort_unstable();
        assert_eq!(scanned_lineage, expected_lineage);
    }

    #[tokio::test]
    async fn test_binpack_compaction_preserves_v3_row_lineage() {
        assert_v3_row_lineage_preserved(false).await;
    }

    #[tokio::test]
    async fn test_sorted_compaction_preserves_v3_row_lineage() {
        assert_v3_row_lineage_preserved(true).await;
    }

    /// Schema for a table with a genuine user-defined column literally named
    /// `_row_id`: field id 3, a real schema field rather than the reserved
    /// sentinel (`RESERVED_FIELD_ID_ROW_ID`) that V3 row lineage uses for the
    /// same name. The column is `String`, not `Int64`, so a match on name alone
    /// would attempt an invalid cast.
    fn schema_with_colliding_row_id_column() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(
                    3,
                    RESERVED_COL_NAME_ROW_ID,
                    Type::Primitive(PrimitiveType::String),
                )
                .into(),
            ])
            .build()
            .unwrap()
    }

    fn create_test_record_batch_with_colliding_row_id(iceberg_schema: &Schema) -> RecordBatch {
        let id_array = Int32Array::from(vec![1, 2, 3]);
        let name_array = StringArray::from(vec!["Alice", "Bob", "Charlie"]);
        // A genuine user-defined `_row_id` value, unrelated to row lineage.
        let user_row_id_array = StringArray::from(vec!["user-a", "user-b", "user-c"]);

        let arrow_schema = schema_to_arrow_schema(iceberg_schema).unwrap();

        RecordBatch::try_new(Arc::new(arrow_schema), vec![
            Arc::new(id_array),
            Arc::new(name_array),
            Arc::new(user_row_id_array),
        ])
        .unwrap()
    }

    async fn create_test_env_with_colliding_row_id_column() -> TestEnv {
        let temp_dir = TempDir::new().unwrap();
        let warehouse_location = temp_dir.path().to_str().unwrap().to_owned();
        let catalog = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        warehouse_location.clone(),
                    )]),
                )
                .await
                .unwrap(),
        );

        let namespace_ident = NamespaceIdent::new("test_namespace".into());
        create_namespace(catalog.as_ref(), &namespace_ident).await;

        let table_ident = TableIdent::new(namespace_ident.clone(), "test_table".into());
        let _ = catalog
            .create_table(
                &table_ident.namespace,
                TableCreation::builder()
                    .name(table_ident.name().into())
                    .schema(schema_with_colliding_row_id_column())
                    .build(),
            )
            .await
            .unwrap();

        let table = catalog.load_table(&table_ident).await.unwrap();

        TestEnv {
            temp_dir,
            warehouse_location,
            catalog,
            table_ident,
            table,
        }
    }

    async fn write_colliding_row_id_files(
        table: &Table,
        warehouse_location: &str,
        suffix_prefix: &str,
        count: usize,
    ) -> Vec<DataFile> {
        let mut all = Vec::new();
        for i in 0..count {
            let mut writer = build_simple_data_writer(
                table,
                warehouse_location.to_owned(),
                &format!("{suffix_prefix}_{i}"),
            )
            .await;
            let batch = create_test_record_batch_with_colliding_row_id(
                &schema_with_colliding_row_id_column(),
            );
            writer.write(batch).await.unwrap();
            let files = writer.close().await.unwrap();
            all.extend(files);
        }
        all
    }

    /// A V2 table with a genuine user-defined column literally named `_row_id`
    /// (field id 3, type `String`) must compact normally: the projection-field-id
    /// mapping in `IcebergFileTaskScan::new` must resolve `_row_id` via the
    /// table's real schema (field id 3), not the reserved V3 metadata sentinel,
    /// and `normalize_row_lineage_columns` must not try to cast it to `Int64`.
    #[tokio::test]
    async fn test_v2_compaction_preserves_user_defined_row_id_column() {
        let env = create_test_env_with_colliding_row_id_column().await;

        let data_files =
            write_colliding_row_id_files(&env.table, &env.warehouse_location, "collide", 2).await;
        let initial_file_count = data_files.len();
        let _table = append_and_commit(&env.table, env.catalog.as_ref(), data_files).await;

        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());
        let result = compaction.compact().await.unwrap().unwrap();
        assert_compaction_stats(&result.stats, initial_file_count, false);

        let final_table = result.table.as_ref().unwrap();

        // Read the compacted output files directly rather than through
        // `Table::scan()`: `TableScan::select` resolves `_row_id` by name to the
        // reserved metadata column regardless of the table's actual schema, which
        // is separate upstream `iceberg-rust` behavior. Reading the raw file
        // isolates what the writer here controls: the field id assigned to the
        // column and the type it round-trips.
        let mut rows = Vec::new();
        for output_file in &result.data_files {
            let input = final_table
                .file_io()
                .new_input(output_file.file_path())
                .unwrap();
            let content = input.read().await.unwrap();
            let builder = ParquetRecordBatchReaderBuilder::try_new(content).unwrap();
            let schema = builder.schema();
            let id_index = schema.index_of("id").unwrap();
            let row_id_index = schema.index_of(RESERVED_COL_NAME_ROW_ID).unwrap();
            assert_eq!(
                schema.field(row_id_index).metadata()[PARQUET_FIELD_ID_META_KEY],
                "3",
                "user-defined _row_id column must keep its real field id, not the reserved \
                 V3 row-lineage sentinel"
            );
            assert_eq!(
                schema.field(row_id_index).data_type(),
                &DataType::Utf8,
                "user-defined _row_id column must keep its real type"
            );

            for batch in builder.build().unwrap() {
                let batch = batch.unwrap();
                let ids = batch
                    .column(id_index)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let row_ids = batch
                    .column(row_id_index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                rows.extend(
                    (0..batch.num_rows())
                        .map(|row| (ids.value(row), row_ids.value(row).to_owned())),
                );
            }
        }
        rows.sort_unstable();
        assert_eq!(rows, vec![
            (1, "user-a".to_owned()),
            (1, "user-a".to_owned()),
            (2, "user-b".to_owned()),
            (2, "user-b".to_owned()),
            (3, "user-c".to_owned()),
            (3, "user-c".to_owned()),
        ]);
    }

    /// A V3 table whose schema collides a genuine user-defined column with the
    /// reserved `_row_id` lineage column name must fail compaction with a clear
    /// error naming the collision, not a confusing internal error or silent data
    /// corruption.
    #[tokio::test]
    async fn test_v3_compaction_errors_on_colliding_row_id_column() {
        let env = create_test_env_with_colliding_row_id_column().await;

        let data_files =
            write_colliding_row_id_files(&env.table, &env.warehouse_location, "collide", 2).await;
        let table = append_and_commit(&env.table, env.catalog.as_ref(), data_files).await;
        let _table = configure_v3_lineage_table(&table, env.catalog.as_ref(), false).await;

        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());
        let message = match compaction.compact().await {
            Err(err) => err.to_string(),
            Ok(result) => panic!(
                "compaction must reject a V3 table with a colliding _row_id column, got: {:?}",
                result.map(|r| r.stats)
            ),
        };
        assert!(
            message.contains("_row_id") && message.contains("multiple fields"),
            "error must clearly name the _row_id collision, got: {message}"
        );
    }

    #[tokio::test]
    async fn test_small_files_compaction_with_validation() {
        let env = create_test_env().await;

        let batch = create_test_record_batch(&simple_table_schema());
        let small_files1 =
            write_simple_files(&env.table, &env.warehouse_location, "small1", 1).await;
        let small_files2 =
            write_simple_files(&env.table, &env.warehouse_location, "small2", 1).await;

        let mut large_writer =
            build_simple_data_writer(&env.table, env.warehouse_location.clone(), "large").await;
        for _ in 0..10 {
            large_writer.write(batch.clone()).await.unwrap();
        }
        let large_files = large_writer.close().await.unwrap();

        let mut all_data_files = Vec::new();
        all_data_files.extend(small_files1);
        all_data_files.extend(small_files2);
        all_data_files.extend(large_files);

        let updated_table =
            append_and_commit(&env.table, env.catalog.as_ref(), all_data_files).await;

        let data_files_before = load_data_files_from_snapshot(&updated_table, MAIN_BRANCH).await;

        let small_file_threshold = 10_000;

        let compaction_config = CompactionConfigBuilder::default()
            .planning(CompactionPlanningConfig::SmallFiles(
                SmallFilesConfigBuilder::default()
                    .small_file_threshold_bytes(small_file_threshold)
                    .build()
                    .unwrap(),
            ))
            .build()
            .unwrap();

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(compaction_config))
            .build();

        let planner = CompactionPlanner::new(compaction.config.as_ref().unwrap().planning.clone());
        let snapshot_before = updated_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();

        let (files_to_compact, _) = planner
            .group_files_for_compaction(&updated_table, snapshot_before.snapshot_id())
            .await
            .unwrap();

        let selected_file_paths: std::collections::HashSet<&str> = files_to_compact
            .iter()
            .flat_map(|group| &group.data_files)
            .map(|task| task.data_file_path())
            .collect();

        let small_files_count = data_files_before
            .iter()
            .filter(|file| file.file_size_in_bytes() < small_file_threshold)
            .count();

        let large_files_count = data_files_before
            .iter()
            .filter(|file| file.file_size_in_bytes() >= small_file_threshold)
            .count();

        for data_file in &data_files_before {
            if data_file.file_size_in_bytes() < small_file_threshold {
                assert!(selected_file_paths.contains(data_file.file_path()));
            } else {
                assert!(!selected_file_paths.contains(data_file.file_path()));
            }
        }

        assert!(small_files_count > 0);

        let result = compaction.compact().await.unwrap().unwrap();
        assert_eq!(result.stats.input_files_count, small_files_count);
        assert!(result.stats.output_files_count <= small_files_count);
        assert!(result.stats.output_files_count > 0);

        let final_data_files = load_data_files_from_snapshot(
            &env.catalog.load_table(&env.table_ident).await.unwrap(),
            MAIN_BRANCH,
        )
        .await;

        let expected_final_count = large_files_count + result.stats.output_files_count as usize;
        assert_eq!(final_data_files.len(), expected_final_count);

        let final_file_paths: std::collections::HashSet<&str> = final_data_files
            .iter()
            .map(|file| file.file_path())
            .collect();

        for data_file in &data_files_before {
            if data_file.file_size_in_bytes() >= small_file_threshold {
                assert!(final_file_paths.contains(data_file.file_path()));
            }
        }
    }

    /// Test empty input scenarios (table, plan, results)
    #[tokio::test]
    async fn test_empty_input_scenarios() {
        use crate::file_selection::FileGroup;

        let env = create_test_env().await;

        let planner = CompactionPlanner::new(CompactionPlanningConfig::default());
        let plan = planner.plan_compaction(&env.table).await.unwrap();
        assert!(plan.is_empty());

        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());
        let result = compaction.compact().await.unwrap();
        assert!(result.is_none());

        let empty_plan =
            CompactionPlan::new(FileGroup::empty(), MAIN_BRANCH, UNASSIGNED_SNAPSHOT_ID);
        let result = compaction
            .compact_with_plan(empty_plan, &compaction.config.as_ref().unwrap().execution)
            .await
            .unwrap();
        assert!(result.is_none());
    }

    /// Test compaction with sort order to verify data is sorted correctly
    #[tokio::test]
    async fn test_compaction_with_sort_order() {
        let env = create_test_env().await;
        let namespace_ident = NamespaceIdent::new("test_namespace2".into());
        create_namespace(env.catalog.as_ref(), &namespace_ident).await;
        let table_ident = TableIdent::new(namespace_ident.clone(), "test_table_order".into());

        let sort_order = iceberg::spec::SortOrder::builder()
            .with_sort_field(iceberg::spec::SortField {
                source_id: 1,
                transform: iceberg::spec::Transform::Identity,
                direction: iceberg::spec::SortDirection::Ascending,
                null_order: iceberg::spec::NullOrder::First,
            })
            .build(&simple_table_schema())
            .unwrap();
        let _ = env
            .catalog
            .create_table(
                &table_ident.namespace,
                TableCreation::builder()
                    .name(table_ident.name().into())
                    .sort_order(sort_order)
                    .schema(simple_table_schema())
                    .build(),
            )
            .await
            .unwrap();

        let table = env.catalog.load_table(&table_ident).await.unwrap();

        let data_files = write_simple_files(&env.table, &env.warehouse_location, "test", 3).await;
        let _updated_table = append_and_commit(&table, env.catalog.as_ref(), data_files).await;

        let compaction = create_default_compaction(env.catalog.clone(), table_ident.clone());
        let result = compaction.compact().await.unwrap().unwrap();

        assert_eq!(result.data_files.len(), 1);
        assert_eq!(result.data_files[0].sort_order_id(), Some(1));

        // Read the compacted Parquet file directly so the assertion validates the
        // physical row order produced by compaction rather than a query-side ORDER BY.
        let output_file = &result.data_files[0];
        let input_file = table.file_io().new_input(output_file.file_path()).unwrap();
        let input_content = input_file.read().await.unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(input_content)
            .unwrap()
            .build()
            .unwrap();
        let batches = reader.map(|batch| batch.unwrap()).collect::<Vec<_>>();

        let target_ids = [1, 1, 1, 2, 2, 2, 3, 3, 3];
        let actual_ids: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .map(|value| value.unwrap())
            })
            .collect();
        assert_eq!(actual_ids, target_ids);
    }

    /// Test the `plan_compaction` functionality
    #[tokio::test]
    async fn test_plan_compaction() {
        let env = create_test_env().await;

        let data_files = write_simple_files(&env.table, &env.warehouse_location, "test", 2).await;
        let expected_file_count = data_files.len();

        let updated_table = append_and_commit(&env.table, env.catalog.as_ref(), data_files).await;

        let planner = CompactionPlanner::new(CompactionPlanningConfig::Full(
            crate::config::FullCompactionConfig::default(),
        ));

        let plans = planner.plan_compaction(&updated_table).await.unwrap();

        assert!(!plans.is_empty());
        let plan = &plans[0];
        assert_eq!(plan.file_count(), expected_file_count);
        assert!(plan.total_bytes() > 0);
        assert!(plan.recommended_executor_parallelism() > 0);
        assert!(plan.recommended_output_parallelism() > 0);
        assert_eq!(plan.to_branch, MAIN_BRANCH);
        assert!(plan.has_files(), "Plan should have files");
    }

    /// Test `plan_compaction` with non-existent branch
    #[tokio::test]
    async fn test_plan_compaction_invalid_branch() {
        let env = create_test_env().await;
        let table = &env.table;

        let planner = CompactionPlanner::new(CompactionPlanningConfig::default());

        // Test with non-existent branch - should return error or empty plan
        let result = planner
            .plan_compaction_with_branch(table, "non-existent-branch")
            .await;

        // The current implementation returns an error for non-existent branch
        // If it changes to return empty plan in the future, both are acceptable
        match result {
            Err(e) => {
                let error_msg = e.to_string();
                assert!(
                    error_msg.contains("non-existent-branch")
                        || error_msg.contains("not found")
                        || error_msg.contains("snapshot"),
                    "Error should mention the branch or snapshot issue, got: {}",
                    error_msg
                );
            }
            Ok(plans) => {
                // Alternative acceptable behavior: return empty plans
                assert!(
                    plans.is_empty(),
                    "Non-existent branch should produce empty plans or error"
                );
            }
        }
    }

    /// Test the `compact_with_plan` functionality
    #[tokio::test]
    async fn test_compact_with_plan() {
        let env = create_test_env().await;

        let data_files = write_simple_files(&env.table, &env.warehouse_location, "test", 2).await;
        let initial_file_count = data_files.len();

        let updated_table = append_and_commit(&env.table, env.catalog.as_ref(), data_files).await;

        let full_compaction_config = CompactionConfigBuilder::default()
            .planning(CompactionPlanningConfig::Full(
                crate::config::FullCompactionConfig::default(),
            ))
            .build()
            .unwrap();
        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(full_compaction_config))
            .build();

        let planner = CompactionPlanner::new(compaction.config.as_ref().unwrap().planning.clone());
        let plans = planner.plan_compaction(&updated_table).await.unwrap();

        assert!(!plans.is_empty());

        let plan = &plans[0];
        let result = compaction
            .compact_with_plan(plan.clone(), &compaction.config.as_ref().unwrap().execution)
            .await
            .unwrap()
            .unwrap();

        assert_compaction_stats(&result.stats, initial_file_count, false);
    }

    /// Test `compact_with_plan` with empty plan (merged from `test_compact_with_plan_empty` an`test_compact_no_files`es)
    #[tokio::test]
    async fn test_compact_with_empty_plan() {
        use crate::file_selection::FileGroup;

        let env = create_test_env().await;

        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());

        let empty_plan =
            CompactionPlan::new(FileGroup::empty(), MAIN_BRANCH, UNASSIGNED_SNAPSHOT_ID);

        let result = compaction
            .compact_with_plan(empty_plan, &compaction.config.as_ref().unwrap().execution)
            .await
            .unwrap();

        assert!(result.is_none());
    }

    struct BranchTestEnv {
        _temp_dir: TempDir,
        warehouse_location: String,
        catalog: Arc<MemoryCatalog>,
        table_ident: TableIdent,
        table: Table,
    }

    async fn create_branch_test_env() -> BranchTestEnv {
        let temp_dir = TempDir::new().unwrap();
        let warehouse_location = temp_dir.path().to_str().unwrap().to_owned();
        let catalog = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        warehouse_location.clone(),
                    )]),
                )
                .await
                .unwrap(),
        );

        let namespace_ident = NamespaceIdent::new("test_namespace".into());
        create_namespace(catalog.as_ref(), &namespace_ident).await;

        let table_ident = TableIdent::new(namespace_ident.clone(), "test_table".into());
        create_table(catalog.as_ref(), &table_ident).await;

        let table = catalog.load_table(&table_ident).await.unwrap();

        BranchTestEnv {
            _temp_dir: temp_dir,
            warehouse_location,
            catalog,
            table_ident,
            table,
        }
    }

    /// Test `compact_with_plan` with branch functionality
    #[tokio::test]
    async fn test_compact_with_plan_with_branch() {
        let env = create_branch_test_env().await;

        let mut writer1 =
            build_simple_data_writer(&env.table, env.warehouse_location.clone(), "branch1").await;
        let batch = create_test_record_batch(&simple_table_schema());
        writer1.write(batch.clone()).await.unwrap();
        let branch_data_files1 = writer1.close().await.unwrap();

        let mut writer2 =
            build_simple_data_writer(&env.table, env.warehouse_location.clone(), "branch2").await;
        writer2.write(batch.clone()).await.unwrap();
        let branch_data_files2 = writer2.close().await.unwrap();

        let transaction = Transaction::new(&env.table);
        let branch_name = "feature/compaction-branch";
        let append_action = transaction
            .fast_append()
            .set_target_branch(branch_name.to_owned())
            .add_data_files(branch_data_files1)
            .add_data_files(branch_data_files2);
        let tx = append_action.apply(transaction).unwrap();
        let updated_table = tx.commit(env.catalog.as_ref()).await.unwrap();

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(
                CompactionConfigBuilder::default().build().unwrap(),
            ))
            .with_to_branch(branch_name.to_owned())
            .build();

        let planner = CompactionPlanner::new(CompactionPlanningConfig::default());
        let plans = planner
            .plan_compaction_with_branch(&updated_table, branch_name)
            .await
            .unwrap();

        assert!(!plans.is_empty());
        let plan = &plans[0];

        assert_eq!(plan.file_count(), 2);
        assert_eq!(plan.to_branch, branch_name);

        let result = compaction
            .compact_with_plan(plan.clone(), &compaction.config.as_ref().unwrap().execution)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(result.stats.input_files_count, 2);
        assert!(result.stats.output_files_count > 0);
        assert!(result.stats.output_files_count <= 2);
    }

    /// Test branch functionality with small files compaction
    #[tokio::test]
    async fn test_small_files_compaction_with_branch() {
        let env = create_branch_test_env().await;

        let new_branch = "feature/small-files-compaction";

        let mut small_writer1 =
            build_simple_data_writer(&env.table, env.warehouse_location.clone(), "small-branch")
                .await;
        let batch = create_test_record_batch(&simple_table_schema());
        small_writer1.write(batch.clone()).await.unwrap();
        let small_files1 = small_writer1.close().await.unwrap();

        let large_batch = create_test_record_batch_large(&simple_table_schema());
        let mut large_writer =
            build_simple_data_writer(&env.table, env.warehouse_location.clone(), "large-branch")
                .await;
        large_writer.write(large_batch).await.unwrap();
        let large_files = large_writer.close().await.unwrap();

        let mut all_branch_files = Vec::new();
        all_branch_files.extend(small_files1);
        all_branch_files.extend(large_files);

        let transaction = Transaction::new(&env.table);
        let append_action = transaction
            .fast_append()
            .set_target_branch(new_branch.to_owned())
            .add_data_files(all_branch_files);
        let tx = append_action.apply(transaction).unwrap();
        let updated_table = tx.commit(env.catalog.as_ref()).await.unwrap();

        let small_file_threshold = 10_000u64;
        let planning_config = CompactionPlanningConfig::SmallFiles(
            SmallFilesConfigBuilder::default()
                .small_file_threshold_bytes(small_file_threshold)
                .build()
                .unwrap(),
        );

        let branch_planner = CompactionPlanner::new(planning_config.clone());

        let branch_plans = branch_planner
            .plan_compaction_with_branch(&updated_table, new_branch)
            .await
            .unwrap();

        assert!(!branch_plans.is_empty());
        let branch_plan = &branch_plans[0];

        assert_eq!(branch_plan.file_count(), 1);
        assert_eq!(branch_plan.to_branch, new_branch);
        let input_file_path = branch_plan.file_group.data_files[0].data_file_path();
        assert!(input_file_path.contains("small-branch"));

        let branch_compaction =
            CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
                .with_to_branch(new_branch.to_owned())
                .build();

        let result = branch_compaction
            .compact_with_plan(
                branch_plan.clone(),
                &CompactionExecutionConfigBuilder::default().build().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(result.stats.input_files_count, 1);
        assert!(result.stats.output_files_count > 0);
    }

    /// Consolidated commit validation scenarios to avoid repeated init
    #[tokio::test]
    async fn test_commit_validations() {
        use crate::file_selection::FileGroup;

        // Shared environment
        let env = create_test_env().await;

        // Compaction configured for main branch for consistent checks
        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_to_branch(MAIN_BRANCH.to_owned())
            .build();

        // 1) Branch mismatch
        let plan1 = CompactionPlan::new(FileGroup::empty(), MAIN_BRANCH, 1);
        let plan2 = CompactionPlan::new(FileGroup::empty(), "feature-branch", 1);
        let r1 = RewriteResult {
            output_data_files: vec![],
            stats: RewriteFilesStat::default(),
            plan: plan1,
            validation_info: None,
        };
        let r2 = RewriteResult {
            output_data_files: vec![],
            stats: RewriteFilesStat::default(),
            plan: plan2,
            validation_info: None,
        };
        let err = compaction
            .commit_rewrite_results(vec![r1, r2])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("does not match configured branch"),
            "Branch mismatch message"
        );

        // 2) Snapshot mismatch (same branch)
        let plan1 = CompactionPlan::new(FileGroup::empty(), MAIN_BRANCH, 1);
        let plan2 = CompactionPlan::new(FileGroup::empty(), MAIN_BRANCH, 2);
        let r1 = RewriteResult {
            output_data_files: vec![],
            stats: RewriteFilesStat::default(),
            plan: plan1,
            validation_info: None,
        };
        let r2 = RewriteResult {
            output_data_files: vec![],
            stats: RewriteFilesStat::default(),
            plan: plan2,
            validation_info: None,
        };
        let err = compaction
            .commit_rewrite_results(vec![r1, r2])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("does not match other plans snapshot"),
            "Snapshot mismatch message"
        );

        // 3) Empty results rejection
        let err = compaction
            .commit_rewrite_results(vec![])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("No rewrite results to commit"),
            "Empty results message"
        );
    }

    /// Test branch validation in `rewrite_plan` method
    #[tokio::test]
    async fn test_rewrite_plan_branch_validation() {
        use crate::config::CompactionExecutionConfigBuilder;
        use crate::file_selection::FileGroup;

        // Reuse shared env
        let env = create_test_env().await;

        // Create compaction configured for "main" branch
        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_to_branch("main".to_owned())
            .build();

        // Create a plan for a different branch
        let plan = CompactionPlan::new(FileGroup::empty(), "feature-branch", 1);

        let execution_config = CompactionExecutionConfigBuilder::default().build().unwrap();
        let table = env.catalog.load_table(&env.table_ident).await.unwrap();

        // Test should fail due to branch mismatch
        let rewrite_result = compaction
            .rewrite_plan(plan, &execution_config, &table)
            .await;
        assert!(
            rewrite_result.is_err(),
            "Branch mismatch should cause error"
        );
        let error_msg = rewrite_result.unwrap_err().to_string();
        assert!(
            error_msg.contains("does not match configured branch"),
            "Error should mention branch mismatch, got: {}",
            error_msg
        );
    }

    /// Test `CompactionBuilder` configuration
    #[tokio::test]
    async fn test_compaction_builder() {
        let env = create_test_env().await;

        // Test builder with custom settings
        let custom_registry = Box::new(mixtrics::registry::noop::NoopMetricsRegistry);
        let retry_config = CommitManagerRetryConfig {
            max_retries: 5,
            retry_initial_delay: Duration::from_millis(100),
            retry_max_delay: Duration::from_secs(10),
        };

        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(
                CompactionConfigBuilder::default().build().unwrap(),
            ))
            .with_executor_type(ExecutorType::DataFusion)
            .with_catalog_name("test-catalog")
            .with_registry(custom_registry)
            .with_retry_config(retry_config.clone())
            .with_to_branch("custom-branch")
            .build();

        assert_eq!(compaction.to_branch, "custom-branch");
        assert_eq!(compaction.catalog_name, "test-catalog");
        assert_eq!(
            compaction.commit_retry_config.max_retries,
            retry_config.max_retries
        );
        assert!(compaction.config.is_some());
    }

    /// Test metrics are accessible
    #[tokio::test]
    async fn test_compaction_metrics() {
        let env = create_test_env().await;

        let compaction =
            CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone()).build();

        let metrics = compaction.metrics();
        assert!(
            Arc::ptr_eq(&metrics, &compaction.metrics),
            "Should return same metrics instance"
        );
    }

    /// Test `rewrite_plan` with invalid snapshot
    #[tokio::test]
    async fn test_rewrite_plan_invalid_snapshot() {
        let env = create_test_env().await;

        let compaction =
            CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone()).build();

        let table = env.catalog.load_table(&env.table_ident).await.unwrap();

        // Create a plan with non-existent snapshot ID
        let invalid_plan = CompactionPlan::new(
            crate::file_selection::FileGroup::empty(),
            MAIN_BRANCH,
            999999, // Non-existent snapshot ID
        );

        let execution_config = CompactionExecutionConfigBuilder::default().build().unwrap();

        let result = compaction
            .rewrite_plan(invalid_plan, &execution_config, &table)
            .await;

        assert!(result.is_err(), "Invalid snapshot should cause error");
        let error_msg = result.unwrap_err().to_string();
        assert!(
            error_msg.contains("not found") || error_msg.contains("999999"),
            "Error should mention snapshot issue, got: {}",
            error_msg
        );
    }

    /// Test compact without config should fail
    #[tokio::test]
    async fn test_compact_without_config() {
        let env = create_test_env().await;

        // Create compaction WITHOUT config
        let compaction =
            CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone()).build();

        assert!(compaction.config.is_none(), "Should not have config");

        let result = compaction.compact().await;

        assert!(result.is_err(), "compact() without config should fail");
        if let Err(e) = result {
            let error_msg = e.to_string();
            assert!(
                error_msg.contains("config") || error_msg.contains("required"),
                "Error should mention missing config, got: {}",
                error_msg
            );
        }
    }

    /// Test `plan_compaction` without config should fail
    #[tokio::test]
    async fn test_plan_compaction_without_config() {
        let env = create_test_env().await;

        // Create compaction WITHOUT config
        let compaction =
            CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone()).build();

        let result = compaction.plan_compaction().await;

        assert!(
            result.is_err(),
            "plan_compaction() without config should fail"
        );
    }

    /// Appends data files with custom snapshot properties set on the commit.
    async fn append_and_commit_with_properties<C: Catalog>(
        table: &Table,
        catalog: &C,
        data_files: Vec<DataFile>,
        properties: HashMap<String, String>,
    ) -> Table {
        let transaction = Transaction::new(table);
        let append_action = transaction
            .fast_append()
            .add_data_files(data_files)
            .set_snapshot_properties(properties);
        let tx = append_action.apply(transaction).unwrap();
        tx.commit(catalog).await.unwrap()
    }

    /// Custom snapshot metadata from the previous snapshot should get through compaction
    #[tokio::test]
    async fn test_custom_snapshot_metadata_preserved_after_compaction() {
        let env = create_test_env().await;

        let data_files = write_simple_files(&env.table, &env.warehouse_location, "test", 3).await;

        // Append with custom properties that simulate external system metadata
        let mut custom_props = HashMap::new();
        custom_props.insert("pipeline-id".to_owned(), "pipe-42".to_owned());
        custom_props.insert("bobsled.source-table".to_owned(), "events_raw".to_owned());
        custom_props.insert("custom.watermark-ms".to_owned(), "1700000000000".to_owned());

        let updated_table = append_and_commit_with_properties(
            &env.table,
            env.catalog.as_ref(),
            data_files,
            custom_props.clone(),
        )
        .await;

        // Verify custom properties exist on the pre-compaction snapshot
        let snapshot_before = updated_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();
        let summary_before = &snapshot_before.summary().additional_properties;
        for (key, value) in &custom_props {
            assert_eq!(
                summary_before.get(key).unwrap(),
                value,
                "Custom property '{key}' should be present before compaction"
            );
        }

        // Also record the total-records value before compaction
        let total_records_before = summary_before.get("total-records").cloned();

        // Run compaction
        let compaction = create_default_compaction(env.catalog.clone(), env.table_ident.clone());
        let result = compaction.compact().await.unwrap().unwrap();
        let final_table = result.table.unwrap();

        let snapshot_after = final_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();
        let summary_after = &snapshot_after.summary().additional_properties;

        // Custom properties must be preserved
        for (key, value) in &custom_props {
            assert_eq!(
                summary_after.get(key).unwrap(),
                value,
                "Custom property '{key}' must survive compaction"
            );
        }

        // total-records must still be correct (recalculated, not blindly copied)
        assert_eq!(
            summary_after.get("total-records"),
            total_records_before.as_ref(),
            "total-records must be preserved (no data was added or removed)"
        );

        // Snapshot operation should be "replace" for compaction
        assert_eq!(
            snapshot_after.summary().operation,
            iceberg::spec::Operation::Replace,
            "Compaction snapshot operation should be 'replace'"
        );
    }

    /// Configured snapshot properties are stamped on the compaction snapshot, merging
    /// over the config values and the parent's inherited custom properties.
    #[tokio::test]
    async fn test_configured_snapshot_properties_set_on_compaction_snapshot() {
        let env = create_test_env().await;
        let data_files = write_simple_files(&env.table, &env.warehouse_location, "test", 3).await;

        let mut parent_props = HashMap::new();
        parent_props.insert("pipeline-id".to_owned(), "pipe-42".to_owned());
        parent_props.insert("compaction.origin".to_owned(), "parent".to_owned());
        let updated_table = append_and_commit_with_properties(
            &env.table,
            env.catalog.as_ref(),
            data_files,
            parent_props,
        )
        .await;
        let total_records_before = updated_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap()
            .summary()
            .additional_properties
            .get("total-records")
            .cloned();

        let config = CompactionConfigBuilder::default()
            .execution(
                CompactionExecutionConfigBuilder::default()
                    .snapshot_properties(HashMap::from([
                        ("compaction.origin".to_owned(), "config".to_owned()),
                        ("compaction.job".to_owned(), "nightly".to_owned()),
                        // Standard summary keys are computed by snapshot production
                        // and must not be stampable.
                        ("total-records".to_owned(), "999".to_owned()),
                    ]))
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();
        let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
            .with_config(Arc::new(config))
            .with_snapshot_properties(HashMap::from([(
                "compaction.origin".to_owned(),
                "builder".to_owned(),
            )]))
            .build();

        let result = compaction.compact().await.unwrap().unwrap();
        let final_table = result.table.unwrap();
        let snapshot_after = final_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap();
        let summary_after = &snapshot_after.summary().additional_properties;

        assert_eq!(
            snapshot_after.summary().operation,
            iceberg::spec::Operation::Replace
        );
        // Builder value wins over config value, which wins over the inherited parent value.
        assert_eq!(summary_after.get("compaction.origin").unwrap(), "builder");
        assert_eq!(summary_after.get("compaction.job").unwrap(), "nightly");
        // Parent custom properties are still inherited.
        assert_eq!(summary_after.get("pipeline-id").unwrap(), "pipe-42");
        // Computed standard keys are not overridden by configured properties.
        assert_eq!(
            summary_after.get("total-records"),
            total_records_before.as_ref()
        );
    }

    /// A rewrite planned at one snapshot that commits after a newer append carries the
    /// append's custom properties: the append is its parent and its data is part of the result.
    #[tokio::test]
    async fn test_rewrite_files_inherits_properties_from_rebased_parent() {
        let env = create_test_env().await;
        let watermark =
            |value: &str| HashMap::from([("custom.watermark".to_owned(), value.to_owned())]);

        let planned_files =
            write_simple_files(&env.table, &env.warehouse_location, "planned", 2).await;
        let planned_table = append_and_commit_with_properties(
            &env.table,
            env.catalog.as_ref(),
            planned_files.clone(),
            watermark("41"),
        )
        .await;
        let planned_snapshot_id = planned_table
            .metadata()
            .snapshot_for_ref(MAIN_BRANCH)
            .unwrap()
            .snapshot_id();

        // A writer commits after the rewrite was planned.
        let appended_files =
            write_simple_files(&planned_table, &env.warehouse_location, "appended", 1).await;
        append_and_commit_with_properties(
            &planned_table,
            env.catalog.as_ref(),
            appended_files,
            watermark("42"),
        )
        .await;

        let compacted_files =
            write_simple_files(&planned_table, &env.warehouse_location, "compacted", 1).await;
        let commit_manager =
            create_default_compaction(env.catalog.clone(), env.table_ident.clone())
                .build_commit_manager(CommitConsistencyParams {
                    starting_snapshot_id: planned_snapshot_id,
                    use_starting_sequence_number: true,
                    basic_schema_id: planned_table.metadata().current_schema().schema_id(),
                });
        let table = commit_manager
            .rewrite_files(compacted_files, planned_files, MAIN_BRANCH)
            .await
            .unwrap();

        let head = table.metadata().snapshot_for_ref(MAIN_BRANCH).unwrap();
        assert_eq!(head.summary().operation, iceberg::spec::Operation::Replace);
        assert_eq!(
            head.summary()
                .additional_properties
                .get("custom.watermark")
                .map(String::as_str),
            Some("42")
        );
    }

    /// Verifies that `custom_snapshot_properties` correctly filters known keys.
    #[test]
    fn test_custom_snapshot_properties_filters_known_keys() {
        use iceberg::spec::{Operation, Snapshot, Summary};

        use super::{KNOWN_SNAPSHOT_SUMMARY_KEYS, custom_snapshot_properties};

        let mut all_properties = HashMap::new();

        // Add all known keys
        for key in KNOWN_SNAPSHOT_SUMMARY_KEYS {
            all_properties.insert(key.to_string(), "100".to_owned());
        }

        all_properties.insert(
            "partitions.date=2024-01-01".to_owned(),
            "added-data-files=1".to_owned(),
        );

        all_properties.insert("pipeline-id".to_owned(), "pipe-42".to_owned());
        all_properties.insert("bobsled.source-table".to_owned(), "events_raw".to_owned());

        let summary = Summary {
            operation: Operation::Append,
            additional_properties: all_properties,
        };

        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(1000)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("manifest-list.avro")
            .with_summary(summary)
            .build();

        let custom = custom_snapshot_properties(&snapshot);

        // Only custom keys should remain
        assert_eq!(custom.len(), 2);
        assert_eq!(custom.get("pipeline-id").unwrap(), "pipe-42");
        assert_eq!(custom.get("bobsled.source-table").unwrap(), "events_raw");

        // Known keys must NOT be present
        for key in KNOWN_SNAPSHOT_SUMMARY_KEYS {
            assert!(
                !custom.contains_key(*key),
                "Known key '{key}' must be filtered out"
            );
        }
        assert!(
            !custom.contains_key("partitions.date=2024-01-01"),
            "Partition keys must be filtered out"
        );
    }

    async fn append_to_branch<C: Catalog>(
        table: &Table,
        catalog: &C,
        branch: &str,
        data_files: Vec<DataFile>,
    ) -> Table {
        let transaction = Transaction::new(table);
        let tx = transaction
            .fast_append()
            .set_target_branch(branch.to_owned())
            .add_data_files(data_files)
            .apply(transaction)
            .unwrap();
        tx.commit(catalog).await.unwrap()
    }

    /// Compaction on a branch other than `main` (for example a copy-on-write rewrite on an
    /// ingestion branch) checks deletes on that branch only: a deletion vector committed to `main`
    /// for a planned input does not conflict, and the same deletion vector on the branch does.
    #[tokio::test]
    async fn test_commit_on_a_branch_validates_against_that_branch_only() {
        const BRANCH: &str = "ingestion";
        for delete_branch in [MAIN_BRANCH, BRANCH] {
            let env = create_v3_test_env().await;
            let files = write_simple_files(&env.table, &env.warehouse_location, "input", 2).await;
            let hit_path = files[1].file_path().to_owned();
            let table = append_to_branch(&env.table, env.catalog.as_ref(), BRANCH, files).await;

            let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
                .with_config(Arc::new(
                    CompactionConfigBuilder::default().build().unwrap(),
                ))
                .with_to_branch(BRANCH)
                .build();
            let plans = compaction.plan_compaction().await.unwrap();
            assert_eq!(plans.len(), 1);
            let execution_config = CompactionExecutionConfigBuilder::default().build().unwrap();
            let result = compaction
                .rewrite_plan(plans[0].clone(), &execution_config, &table)
                .await
                .unwrap();

            let deletes =
                write_shared_puffin_deletion_vectors(&table, &env.warehouse_location, &[(
                    hit_path.clone(),
                    0,
                )])
                .await;
            append_to_branch(&table, env.catalog.as_ref(), delete_branch, deletes).await;

            let outcome = compaction.commit_rewrite_results(vec![result]).await;
            if delete_branch == BRANCH {
                assert!(
                    matches!(&outcome, Err(CompactionError::Iceberg(err)) if err.kind() == iceberg::ErrorKind::PreconditionFailed),
                    "a deletion vector on the branch must conflict: {:?}",
                    outcome.map(|_| "committed")
                );
            } else {
                let committed = outcome.expect("a deletion vector on main must not conflict");
                assert_ne!(
                    committed
                        .metadata()
                        .snapshot_for_ref(BRANCH)
                        .unwrap()
                        .snapshot_id(),
                    plans[0].snapshot_id
                );
            }
        }
    }

    /// A deletion vector committed after planning for a rewritten input fails the commit on both
    /// commit paths, and the table keeps the delete.
    #[tokio::test]
    async fn test_commit_rejects_new_deletes_for_rewritten_inputs() {
        for use_starting_sequence_number in [true, false] {
            let env = create_v3_test_env().await;
            let files = write_simple_files(&env.table, &env.warehouse_location, "input", 2).await;
            let hit_path = files[1].file_path().to_owned();
            let table = append_and_commit(&env.table, env.catalog.as_ref(), files).await;

            let compaction = CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
                .with_config(Arc::new(
                    CompactionConfigBuilder::default().build().unwrap(),
                ))
                .build();
            let plans = compaction.plan_compaction().await.unwrap();
            assert_eq!(plans.len(), 1);
            let execution_config = CompactionExecutionConfigBuilder::default().build().unwrap();
            let result = compaction
                .rewrite_plan(plans[0].clone(), &execution_config, &table)
                .await
                .unwrap();

            // Another writer deletes the first row of a planned input after planning.
            let deletes =
                write_shared_puffin_deletion_vectors(&table, &env.warehouse_location, &[(
                    hit_path.clone(),
                    0,
                )])
                .await;
            let after_delete = append_and_commit(&table, env.catalog.as_ref(), deletes).await;
            let ids_after_delete = surviving_ids(&after_delete).await;

            let err = compaction
                .build_commit_manager(CommitConsistencyParams {
                    starting_snapshot_id: plans[0].snapshot_id,
                    use_starting_sequence_number,
                    basic_schema_id: table.metadata().current_schema().schema_id(),
                })
                .rewrite_files_from_results(vec![result], MAIN_BRANCH)
                .await
                .expect_err("the commit must reject the rewrite of a file with a new delete");
            assert!(
                matches!(&err, CompactionError::Iceberg(err) if err.kind() == iceberg::ErrorKind::PreconditionFailed),
                "use_starting_sequence_number={use_starting_sequence_number}: {err:?}"
            );

            let reloaded = env.catalog.load_table(&env.table_ident).await.unwrap();
            assert_eq!(
                reloaded.metadata().current_snapshot_id(),
                after_delete.metadata().current_snapshot_id()
            );
            assert_eq!(surviving_ids(&reloaded).await, ids_after_delete);
        }
    }
}
