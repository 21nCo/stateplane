// The package's public surface. The authority implementation lives in authority.ts. It is exported first, so its
// classes exist before the services below load.
export * from './authority.js';
export { CollectionRegistry } from './collections.js';
export { externalKey, validateDefinition, validateValue, compatible, derivedValues } from './schema.js';
export type { CollectionDefinition } from './schema.js';
export * from './spaces.js';
export * from './outbox.js';
export * from './cell-policy.js';
export * from './services.js';
// Only the sources service's public surface; claims.ts shares its internal helpers.
export { originalKey, PostgresSources, sourceBounds, SourceUploadReconciler } from './sources.js';
export type { DeletionErasure, ExtractionView, OriginalView, SourceCell, SourceDeletion, SourceView, UploadAttemptView,
  UploadGrantView } from './sources.js';
export * from './claims.js';
export * from './links.js';
// The retrieval module's helpers are shared with generations.ts; only these are public.
export { PostgresRetrievalWorker, RecordRetrievalProjector } from './retrieval.js';
export type { ProjectionGenerationStatus, ProjectionQueueStatus, ProjectionStatus, RetrievalOptions, RetrievalOutcome,
  RetrievalStep, RetrievalStepOptions } from './retrieval.js';
export * from './generations.js';
export * from './search.js';
export * from './bundles.js';
export { aggregationBounds, analyticalSlots, PostgresAggregations } from './aggregations.js';
export { analysisJobBounds, PostgresAnalysisJobs, PostgresAnalysisWorker } from './analysis-jobs.js';
export type { AnalysisBoundary, AnalysisFreshness, AnalysisJobKind, AnalysisJobState, AnalysisJobStatus, AnalysisManifest, AnalysisPage, AnalysisStep,
  AnalysisWorkerOptions } from './analysis-jobs.js';
export { reconcileIndexes, reconciliationBounds } from './index-reconciliation.js';
export type { IndexDrift, IndexReconciliation } from './index-reconciliation.js';
export type { AggregationCell, AggregationMetricValue, AggregationOperator, AggregationOptions, AggregationResult, AggregationUnit,
  GroupKey } from './aggregations.js';
