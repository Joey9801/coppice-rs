// Barrel for the shared app widgets (domain-aware building blocks).
// The vendored primitives under ./ui are imported shadcn-style, e.g.
// `@/components/ui/button`, and are intentionally NOT re-exported here.

export { PageHeader, type PageHeaderProps } from './page-header'
export { StatTile, type StatTileProps } from './stat-tile'
export {
  StatePill,
  outcomePill,
  preemptReasonLabel,
  type StatePillProps,
  type PillState,
} from './state-pill'
export { IdLink, RoutedIdLink, type IdLinkProps, type RoutedIdLinkProps } from './id-link'
export { JobLink, type JobLinkProps } from './job-link'
export {
  EntityBreadcrumb,
  EntityLabel,
  EntitySegment,
  type EntityBreadcrumbProps,
  type EntityLabelProps,
  type EntitySegmentProps,
} from './entity-label'
export { JobCost } from './job-cost'
export { CopyButton, type CopyButtonProps } from './copy-button'
export { TimeAgo, type TimeAgoProps } from './time-ago'
export {
  CapacityHistory,
  type CapacityHistoryProps,
  type CapacityHistorySample,
} from './capacity-history'
export { LogViewer, type LogViewerProps } from './log-viewer'
export { EmptyState, type EmptyStateProps } from './empty-state'
export { KeyValueGrid, type KeyValueGridProps } from './key-value-grid'
export { SparkLine, type SparkLineProps } from './spark-line'
