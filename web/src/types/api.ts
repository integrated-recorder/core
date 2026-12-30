export type ResourceRef = { resource_type: string; resource_id: string; parent?: ResourceRef }
export type Resource = ResourceRef & { display_name?: string; attributes?: Record<string, unknown> }
export type FieldControl = 'text' | 'secret' | 'number' | 'boolean' | 'select' | 'multi-select' | 'textarea' | 'action' | 'status'
export type Option = { value: unknown; label: string }
export type FieldPersistence = { mode: 'forbidden' | 'optional' | 'required'; target: { scope: 'plugin' | 'current_resource' | 'resource'; resource?: ResourceRef } }
export type SchemaField = {
  key: string; control: FieldControl; label: string; description?: string; required?: boolean; inherit?: boolean;
  default?: unknown; constraints?: { min?: number; max?: number; min_length?: number; max_length?: number; pattern?: string; min_items?: number; max_items?: number };
  options?: Option[]; visible_when?: unknown; persistence?: FieldPersistence
}
export type Schema = { fields: SchemaField[] }
export type AdapterDescriptor = {
  id: string; name: string; version: string; protocol_version: number; capabilities?: string[];
  branding?: { icon_url?: string }; input_schema: Schema; configuration_schema: Schema; resource_types?: { type: string; parent_types?: string[]; configuration_schema?: Schema }[]; media_types: string[]
}
export type AdapterStatus = { id: string; name?: string; version?: string; protocol_version?: number; state: string; error?: string; generation?: number; restart_attempts?: number }
export type PluginTrust = {
  provenance: 'bundled' | 'registry' | 'operator'
  authority: 'core_release' | 'official' | 'custom' | 'local'
  publisher: 'first_party' | 'third_party' | 'unknown'
  reviewed: boolean
}
export type Adapter = { descriptor?: AdapterDescriptor; status: AdapterStatus; trust?: PluginTrust }
export type AdapterReconcileResult = { state: 'unchanged' | 'activated' | 'rejected' | 'failed'; active_adapter_count: number; rejected_count: number; failure_code?: string; generation_id?: string }
export type PluginRegistryStatus = {
  state: 'ready' | 'unavailable' | 'not_configured'; failure_code?: 'plugin_registry_unavailable';
  automatic_update?: { enabled: boolean; state: 'idle' | 'checking' | 'updating' | 'deferred' | 'failed'; last_checked_at?: string; last_success_at?: string; last_failure_code?: string };
  plugins: { id: string; type: 'source' | 'storage'; name: string; available_version?: string; installed_version?: string; installed: boolean; update_available: boolean; storage_state?: 'artifact_installed' | 'configured' | 'active'; trust?: PluginTrust }[]
}
export type WatchState = 'disabled' | 'offline' | 'checking' | 'starting' | 'recording' | 'backoff' | 'attention_required' | 'suppressed'
export type WatchView = {
  id: string; adapter_id: string; adapter_name?: string; channel_name?: string; resource?: ResourceRef & { display_name?: string };
  input?: Record<string, unknown> | null; title?: string; enabled: boolean; preview_mode: PreviewMode;
  check_interval_seconds: number; state: WatchState; created_at: string; updated_at: string;
  last_checked_at?: string; next_check_at?: string; current_recording_id?: string;
  current_recording_state?: RecordingState; current_recording_preview?: PreviewSummary;
  input_secret_configured: Record<string, boolean>; last_error_code?: string
}
export type WatchEvent = { id: string; type: string; at: string; state?: WatchState; recording_id?: string; error_code?: string }
export const recordingStates = ['recording', 'stopped', 'completed', 'interrupted'] as const
export type RecordingState = typeof recordingStates[number]
export function isRecordingState(value: unknown): value is RecordingState { return typeof value === 'string' && (recordingStates as readonly string[]).includes(value) }
export type PreviewMode = 'disabled' | 'segment'
export type PreviewState = 'disabled' | 'unavailable' | 'queued' | 'processing' | 'partial' | 'ready' | 'failed'
export type PreviewSummary = {
  mode: PreviewMode; state: PreviewState; available: boolean; frame_count: number;
  image_archive_ordinal?: number; latest_archive_ordinal?: number; updated_at?: string
}
export type PreviewFrame = {
  archive_ordinal: number; track_id: string; source_epoch: number; sequence: number;
  segment_start_seconds: number; segment_duration_seconds: number; frame_time_seconds: number;
  segment_sha256: string; width: number; height: number; size: number; generated_at: string;
  state?: 'ready' | 'failed' | 'unsupported'; error_code?: string
}
export type PreviewFramesResponse = {
  recording_id: string; mode: PreviewMode; state: PreviewState; available: boolean;
  frame_count: number; items: PreviewFrame[]
}
export type Segment = { sequence?: number; source_sequence?: number; source_epoch?: number; archive_ordinal?: number; duration?: number; storage_path?: string; payload_size?: number; sha256?: string; discontinuity?: boolean; init_segment_id?: string; program_date_time?: string }
export type GapAcquisitionDiagnostic = {
  first_observed_at?: string; last_attempt_started_at?: string; last_attempt_ended_at?: string;
  attempts?: number; refresh_cycles?: number; failure_class?: string; http_status?: number; retryable?: boolean
}
export type Gap = {
  track_id?: string; source_epoch?: number; discontinuity_sequence?: number;
  from_sequence?: number; to_sequence?: number; detected_at?: string; duration_seconds?: number; reason?: string;
  live_presentation_ordinal?: number;
  acquisition?: GapAcquisitionDiagnostic; coverage_status?: 'present' | 'recovered' | 'partial' | 'unresolved' | 'unavailable';
  sequence_count?: number; present_sequence_count?: number; recovered_sequence_count?: number; historical_recovered_sequence_count?: number; unresolved_sequence_count?: number
}
export type GapCoverageSummary = {
  status: 'available' | 'unavailable'; gap_records: number; unique_sequence_count?: number;
  present_sequence_count?: number; recovered_sequence_count?: number; historical_recovered_sequence_count?: number; unresolved_sequence_count?: number
}
export type Track = { id?: string; name?: string; type?: string; segments?: Segment[]; init_segments?: Segment[]; [key: string]: unknown }
export type RecordingUnitKind = '' | 'byte_extent' | 'packet_batch' | 'mpegts_extent'
export type RecordingSummary = {
  unit_kind?: RecordingUnitKind
  watch_id?: string
  source?: RecordingSource
  id: string; title?: string; adapter_id?: string; adapter?: { id: string; name?: string; version?: string; protocol_version?: number; fingerprint?: string };
  resource?: ResourceRef & { display_name?: string }; state: RecordingState; created_at: string; started_at: string; stopped_at?: string | null;
  track_count?: number; segment_count?: number; duration_seconds?: number; gap_count?: number; archive_size_bytes?: number;
  media_payload_size_bytes?: number; manifest_size_bytes?: number; init_payload_size_bytes?: number; init_segment_count?: number;
  manifest_snapshot_count?: number; gap_segment_count?: number; gap_duration_seconds?: number | null; integrity?: IntegrityStatus; tags?: string[]; preview?: PreviewSummary
}
export type RecordingSource = { channel_key: string; channel_id: string; channel_name?: string; broadcast_key?: string; title?: string; category?: string; started_at?: string }
export type RecordingListItem = {
  unit_kind?: RecordingUnitKind
  watch_id?: string
  id: string; title?: string; adapter_id: string; adapter_name?: string; state: RecordingState;
  resource_type?: string; resource_id?: string; tags: string[]; created_at: string; started_at: string;
  duration_seconds: number; archive_size_bytes: number | null; media_payload_size_bytes: number;
  manifest_size_bytes: number; init_payload_size_bytes: number; segment_count: number;
  init_segment_count: number; manifest_snapshot_count: number; gap_count: number;
  gap_segment_count: number; gap_duration_seconds: number | null; integrity: IntegrityStatus; preview?: PreviewSummary;
  statistics_status?: 'complete' | 'partial'; unavailable_fields?: string[];
  source?: RecordingSource
}
export type RecordingChannel = { channel_key: string; channel_id: string; channel_name?: string; adapter_id: string; recording_count: number; broadcast_count: number; media_payload_size_bytes: number; last_started_at: string; partial?: boolean }
export type RecordingChannelsPage = { items: RecordingChannel[]; total: number; unclassified_count: number; next_cursor?: string; total_is_partial?: boolean }
export type RecordingDetail = {
  unit_kind?: RecordingUnitKind
  format_version?: number; id: string; title?: string; adapter_id?: string;
  adapter?: { id: string; name?: string; version: string; protocol_version: number; descriptor_fingerprint?: string };
  resource?: ResourceRef & { display_name?: string }; source_uri_classification?: string;
  source_url?: string; state: RecordingState; created_at: string; started_at: string; stopped_at?: string | null;
  tracks?: Record<string, Track>; gaps?: Gap[]; gap_coverage?: GapCoverageSummary;
  gap_history?: Gap[]; gap_history_status?: 'available' | 'unavailable'; gap_history_truncated?: boolean;
  manifest_snapshots?: { storage_path?: string; size?: number; sha256?: string; captured_at?: string }[];
  last_error?: string; segment_count?: number; duration_seconds?: number; statistics?: RecordingStatistics; integrity?: IntegrityStatus; preview?: PreviewSummary;
  archive_sealed?: boolean; archive_revision?: number; timeline_revision?: number
}
export type AcquisitionFlowSegment = {
  track_id: string; source_epoch: number; discontinuity_sequence: number; sequence: number;
  presentation_ordinal: number; duration_ms?: number; state: 'present' | 'pending' | 'unresolved'; attempt?: number;
  observed: boolean; inferred?: boolean; recovered?: boolean; retrying?: boolean
}
export type AcquisitionFlowActor = {
  received_bytes?: number; total_bytes?: number; attempt_id?: string;
  actor_id: string; node_id: string; node_label: string; worker_id: string; acquisition_class: 'live' | 'historical' | string;
  track_id: string; source_epoch: number; discontinuity_sequence: number; sequence: number;
  presentation_ordinal?: number; state: 'fetching' | 'retry_wait' | 'refreshing'; attempt?: number
}
export type AcquisitionFlowRecentWorker = {
  actor_id: string; node_id: string; node_label: string; worker_id: string; acquisition_class: 'live' | 'historical' | string;
  track_id: string; source_epoch: number; discontinuity_sequence: number; sequence: number; presentation_ordinal: number
}
export type AcquisitionFlowWindow = { track_id: string; source_epoch: number; discontinuity_sequence: number; first_sequence: number; last_sequence: number; first_ordinal?: number; last_ordinal?: number; segment_count: number; observed_at: string } & { id?: string; kind?: string; label?: string }
export type AcquisitionFlowSnapshot = {
  recording_id: string; capture_state: RecordingState; live: boolean; archive_revision: number; timeline_revision: number;
  first_ordinal: number; total_ordinals: number; start_ordinal: number; has_older: boolean;
  window?: AcquisitionFlowWindow; windows?: AcquisitionFlowWindow[]; flow_epoch?: string; flow_revision?: number; state_revision?: number;
  counts?: { present: number; pending: number; unresolved: number; fetching: number }
  segments: AcquisitionFlowSegment[]; actors: AcquisitionFlowActor[]; recent_workers?: AcquisitionFlowRecentWorker[]
}
export type RecordingLifecycle = {
  recording_id: string; capture_state: RecordingState; archive_sealed: boolean; repairable: boolean;
  recovery_state: 'active' | 'idle' | 'sealed' | 'running' | 'scheduled' | 'backoff'; archive_revision: number; timeline_revision: number
}
export type SourceMetadataRevision = { observed_at: string; source_updated_at?: string; title?: string | null; description?: string | null }
export type RecordingMetadata = { current?: SourceMetadataRevision; items: SourceMetadataRevision[]; truncated: boolean; source?: RecordingSource; source_unavailable?: boolean }
export type IntegrityStatus = 'unknown' | 'verifying' | 'verified' | 'degraded' | 'failed'
export type RecordingStatistics = {
  duration_seconds?: number; archive_size_bytes?: number | null; media_payload_size_bytes?: number;
  manifest_size_bytes?: number; init_payload_size_bytes?: number; segment_count?: number;
  init_segment_count?: number; manifest_snapshot_count?: number; gap_count?: number;
  gap_segment_count?: number; gap_duration_seconds?: number | null; integrity?: IntegrityStatus;
  status?: 'complete' | 'partial'; unavailable_fields?: string[]
}
export type RecordingPage = { items: RecordingListItem[]; next_cursor?: string; total: number; total_is_partial?: boolean; partial_errors?: string[] }
export type RevisionFreshness = 'unknown' | 'current' | 'stale'
export type JobProgress = {
  current: number
  total?: number
  percent?: number
  indeterminate: boolean
  phase: string
  unit: string
  updated_at?: string
}
export type DerivedJobState = 'queued' | 'running' | 'completed' | 'failed' | 'canceled'
export type IntegrityJobState = DerivedJobState
export type IntegrityResult = { status: IntegrityStatus; last_verified_at?: string; objects_total?: number; objects_verified?: number; objects_missing?: number; objects_corrupt?: number; issues?: { code: string; path?: string }[]; freshness?: RevisionFreshness; revision_known?: boolean; source_archive_revision?: number; source_timeline_revision?: number; current_archive_revision?: number; current_timeline_revision?: number; active_job?: Pick<IntegrityJob, 'id' | 'state' | 'progress' | 'freshness' | 'error_code'> }
export type IntegrityJob = { id: string; recording_id: string; state: IntegrityJobState; created_at: string; started_at?: string; finished_at?: string; error_code?: string; source_revision_known?: boolean; source_archive_revision?: number; source_timeline_revision?: number; current_archive_revision?: number; current_timeline_revision?: number; freshness?: RevisionFreshness; progress?: JobProgress; result?: IntegrityResult }
export type ExportJob = { id: string; recording_id: string; state: DerivedJobState; format?: string; output_name?: string; created_at?: string; started_at?: string; updated_at?: string; finished_at?: string; error_code?: string; source_revision_known?: boolean; source_archive_revision?: number; source_timeline_revision?: number; current_archive_revision?: number; current_timeline_revision?: number; freshness?: RevisionFreshness; progress?: JobProgress }
export type Notification = { id: string; type: string; at: string; read: boolean; object_id?: string }
export type WorkflowProgress = {
  workflow_id: string; adapter_id: string; state: string; resource?: ResourceRef;
  challenge?: { schema: Schema; prompt?: WorkflowPrompt; persistable?: boolean };
  adapter?: { id: string; version: string; protocol_version: number }
}
export type WorkflowPrompt = { type: 'action' | 'prompt' | 'secret_prompt' | 'navigate' | 'display' | 'status' | 'complete' | 'error' | string; title?: string; message?: string; fields?: SchemaField[]; data?: unknown }
export type WorkflowSummary = { workflow_id: string; adapter_id: string; state: string; resource?: ResourceRef; challenge?: { prompt_type?: string; field_count: number; has_secret_fields: boolean }; created_at: string; updated_at: string; expires_at: string; in_progress: boolean }
export type WorkflowHistoryEvent = { id: string; workflow_id: string; adapter_id: string; state: string; at: string; resource?: ResourceRef; challenge?: { title?: string; message?: string; field_count: number; has_secret_fields: boolean } }
export type ConfigView = { values: Record<string, unknown>; secrets: Record<string, { configured: boolean }> }
export type AdapterConfig = {
  schema: Schema; values: Record<string, unknown>; secrets: Record<string, { configured: boolean }>;
  stored: ConfigView; effective: ConfigView; value_sources: Record<string, string>; secret_sources: Record<string, string>; current_scope: string
}
export type Dashboard = {
  active_recordings_count: number; completed_last_24h: number; interrupted_last_24h: number; recordings_total: number;
  segments_total: number; gaps_total: number; archive_bytes: number; archive_bytes_known?: boolean; canonical_payload_bytes?: number; statistics_status?: 'complete' | 'partial'; unavailable_fields?: string[];
  capacity_known?: boolean; filesystem_total_bytes: number; filesystem_free_bytes: number; filesystem_used_bytes: number;
  integrity: Record<string, number>; adapters: Record<string, number>; export_available: boolean; recent_recordings: RecordingSummary[]; active_recordings: RecordingSummary[];
  watches?: { total: number; enabled: number; recording: number; offline: number; backoff: number; attention_required: number }
}
export type StorageInfo = { capacity_known?: boolean; archive_root: string; filesystem_total_bytes: number; filesystem_used_bytes: number; filesystem_available_bytes: number; recordings_bytes: number | null; recordings_bytes_known?: boolean; canonical_payload_bytes?: number; recording_count: number; segment_count: number; init_segment_count: number; manifest_count: number; statistics_status?: 'complete' | 'partial'; unavailable_fields?: string[] }
export type StoragePool = {
  id: string; display_name: string; kind: string; role: string; health: string;
  capacity_known: boolean;
  capacity: { total_bytes: number; used_bytes: number; available_bytes: number; usage_ratio: number };
  throughput: { read_bytes_per_second: number; write_bytes_per_second: number; read_bytes_total: number; write_bytes_total: number; read_latency_ms: number; write_latency_ms: number };
  estimated_ceiling: { read_bytes_per_second?: number; write_bytes_per_second?: number; source: 'observed' | 'unknown' | 'configured' | 'benchmarked' };
  buffer: { used_bytes: number; capacity_bytes: number; utilization: number };
  queue: { objects: number; bytes: number; oldest_age_seconds: number };
  writers: { active: number; limit: number };
  errors_total: number
}
export type StorageMetricSample = { at: string; read_bytes_per_second: number; write_bytes_per_second: number; buffer_used_bytes: number; persist_queue_bytes: number }
export type StoragePoolsResponse = { items: StoragePool[] }
export type StorageMetricsResponse = { pool_id: string; sample_interval_ms: number; sample_interval_seconds: number; items: StorageMetricSample[] }
export type StorageProviderHealth = 'ready' | 'unknown' | 'failed'
export type StoragePrimaryProvider = { kind: 'plugin'; provider_id: string; instance_id?: string; version: string; state: 'ready' | 'unavailable' }
export type StorageProviderSummary = {
  id: string; name: string; version: string; configured: boolean; active: boolean;
  health: StorageProviderHealth; configuration_schema: Schema;
  distribution: 'bundled' | 'registry'; configuration_managed: boolean; uninstallable: boolean
}
export type StorageProviderStatus = { primary: StoragePrimaryProvider; providers: StorageProviderSummary[] }
export type StorageProviderConfig = { values: Record<string, unknown>; configured_secrets: string[] }
export type StorageProviderConfigBody = { values: Record<string, unknown>; secrets: Record<string, string>; clear_secrets?: string[] }
export type StorageInstanceSummary = { id: string; display_name: string; provider_id: string; provider_name: string; desired_set_id: string; active: boolean; adoption_available?: boolean; health: 'ready' | 'unknown' | 'unavailable' }
export type StorageInstanceCreateBody = { display_name: string; provider_id: string; values: Record<string, unknown>; secrets: Record<string, string> }
export type SystemInfo = { version: string; commit: string; go_version: string; goos: string; goarch: string; started_at: string; uptime_seconds: number; export_available: boolean }
export type RuntimeBuildIdentity = { version: string; commit: string; build_time: string; release_channel: string; runtime_protocol_version: number }
export type RuntimeGenerationSummary = { id: string; version: string; commit: string; installed_at: string; state: string; active_recordings: number }
export type RuntimeReleaseSummary = { version: string; commit: string; build_time: string; release_channel: string; notes_summary?: string }
export type RuntimeUpdateStatus = {
  development_updates?: boolean
  automatic_update?: {
    enabled: boolean
    state: 'idle' | 'checking' | 'updating' | 'deferred' | 'failed' | 'held'
    last_checked_at?: string
    last_success_at?: string
    last_failure_code?: string
  }
  host: RuntimeBuildIdentity
  application: RuntimeBuildIdentity
  active_control?: RuntimeGenerationSummary
  default_engine?: RuntimeGenerationSummary
  active_generations: RuntimeGenerationSummary[]
  draining_generations: RuntimeGenerationSummary[]
  staged_release?: RuntimeReleaseSummary
  previous_release?: RuntimeReleaseSummary
  available_release?: RuntimeReleaseSummary
  verification_state: 'unknown' | 'not_checked' | 'checking' | 'verified' | 'failed'
  last_failure_code?: string
  updates_available: boolean
  update_unavailable_reason?: string
  handover_diagnostic?: {
    recording_id: string
    phase: string
    reason_code: string
    source_generation_id: string
    target_generation_id: string
    target_version: string
    occurred_at: string
    reconcile_state: 'pending' | 'succeeded'
    retryable: boolean
    recoverable: boolean
    ownership_retained: boolean
    resolved_at?: string
  }
}
export type StorageSettings = {
  ingest_memory: { global_buffer_bytes: number; per_recording_buffer_bytes: number; max_payload_bytes: number }
  queue_writer: { pending_queue_capacity: number; writer_concurrency: number }
  failure_handling: { persist_attempts: number; retry_initial_backoff_ms: number; retry_max_backoff_ms: number }
  observability: { sampling_interval_ms: number; metrics_retention_ms: number }
}
export type ProviderReplicationSettings = { provider_capacity_bytes: string }
export type SystemSettings = {
  settings: {
    ui: { theme: 'system' | 'light' | 'dark' }
    integrity: { concurrency: number }
    retention: { enabled: boolean; completed_after_days: number }
    storage: StorageSettings
    replication: ProviderReplicationSettings
  }
  effective_replication?: ProviderReplicationSettings
  max_provider_capacity_bytes?: string
  effective_storage: StorageSettings
  restart_required: string[]
}

export type RuntimeHTTPSSettings = { enabled: boolean; configured: boolean; listening: boolean; certificate_ready: boolean; issuance_failed: boolean; redirect_http: boolean; redirect_active: boolean; http_recovery_available: boolean; port: number; http_port: number; hosts: string[]; self_signed: boolean; acme: boolean; expires_at?: string }
export type SearchResult = { type: 'recording' | 'adapter' | 'resource' | 'workflow'; id?: string; workflow_id?: string; adapter_id?: string; resource_type?: string; resource_id?: string; title?: string; name?: string; display_name?: string; state?: string; resource?: ResourceRef }
export type ArchiveEntry = { kind: string; path: string; size: number; sha256?: string }
export type ArchiveIndexPage = { recording_id: string; entries: ArchiveEntry[]; next_cursor?: string; has_more: boolean }
export type ArchiveSnapshotIdentity = { recording_id: string; archive_id: string; snapshot_id: string; sequence: number; object_count: number; coverage_count: number }
export type RemoteArchiveCoordinate = {
  session_id: string; track_id: string; source_epoch: number; discontinuity_sequence: number; sequence: number
  kind?: 'media' | 'init'
  unit_kind?: 'byte_extent' | 'packet_batch' | 'mpegts_extent'
  stream_offset?: number
}
export type ReplicaManifest = {
  replica_manifest_version: string; archive_id: string; snapshot_id: string; key_epoch: string;
  objects: Array<{ coordinate: RemoteArchiveCoordinate & { kind: 'media' | 'init' }; object_id: string; ciphertext_size: string; ciphertext_sha256: string }>
}

export type ReplicaLeaseSummary = {
  lease_id: string
  archive_id: string
  snapshot_id: string
  key_epoch: string
  owner_subject_id: string
  grant_hash: string
  provider_node_id: string
  status: string
  revision: string
  expires_at: string
  reserved_bytes: string
  object_count: number
  completed_objects: number
}
export type ReplicaInboxOffer = {
  lease_id: string
  archive_id: string
  snapshot_id: string
  owner_subject_id: string
  offer_hash: string
  key_epoch: string
  expires_at: string
  reserved_bytes: string
  object_count: number
  grant_hash: string
}
export type ReplicaInbox = { source_identity_id: string; source_node_id: string; archive_id: string; offers: ReplicaInboxOffer[] }
export type ReplicaLeaseList = {
  leases: ReplicaLeaseSummary[]
  tombstones: Array<{
    archive_id: string
    deletion_epoch: string
    issued_at: string
    frozen: boolean
    acknowledged_nodes: string[]
  }>
}
export type ReplicaTombstoneResult = {
  archive_id: string
  deletion_epoch: string
  tombstone_hash: string
  frozen: boolean
  local_decision: 'durable'
  physical_deletion_performed: false
  peers: Array<{ node_id: string; status: 'durable_receipt' | 'pending' }>
}
export type RecordingEvent = { id: string; recording_id: string; type: string; at: string; count?: number; message?: string }
export type TimedEvent = {
  event_archive_ordinal: number
  event_timeline_ordinal: number
  event_type: string
  source_event_id?: string
  source_sequence?: number
  source_timestamp?: string
  observed_at: string
  presentation_offset_ms: number
  actor?: { source_id?: string; display_name?: string; badges?: string[] }
  message?: { text?: string; fragments?: { type: string; text: string }[] }
  reply_to?: { source_event_id?: string; actor?: { source_id?: string; display_name?: string; badges?: string[] }; text?: string }
  amount?: string
  currency?: string
  related_event_id?: string
  payload?: unknown
  extension?: unknown
}
export type TimedEventPage = { items: TimedEvent[]; next_cursor: string; has_more: boolean; archive_revision: number; timeline_revision: number }
export type LogEntry = { at: string; level: string; component: string; message: string }
export type AuditEvent = { id: string; type: string; at: string; object_id?: string; actor?: { type: 'user' | 'system' | 'local_admin'; user_id?: string } }
export type ApiSession = { auth_enabled: boolean; authenticated: boolean; needs_bootstrap: boolean; csrf_token?: string; expires_at?: string }
export type PermissionID = string
export type AccountRole = { id: string; name: string; built_in: boolean; permissions: PermissionID[]; created_at?: string }
export type AccountAuthorization = { user_id: string; login: string; roles: string[]; permissions: PermissionID[] }
export type GlobalIdentitySnapshot = { identity_id: string; sequence: string; head_hash: string; recovery_encryption_public_key: string; created_at: string; credential_count: number; credential_ids: string[]; frozen: boolean; fork_count: number; node_ids: string[] }
export type GlobalIdentityStatus = { initialized: boolean; identity: GlobalIdentitySnapshot | null }
export type GlobalIdentitySession = { authenticated: boolean; identity_id?: string; global_csrf_token?: string; playback_key_bound?: boolean }
export type NodeIdentityInfo = { node_id: string; public_key: string }
export type NodeIdentityStatus = { created: boolean; node: NodeIdentityInfo | null }
export type PeerSessionInfo = { ice_route?: 'direct' | 'relay'; identity_id: string; node_id: string; connected_at: string }
export type PeerSessions = { sessions: PeerSessionInfo[] }
export type PeerArchiveHead = {
  node_id: string
  snapshot: ArchiveSnapshot
}
export type ArchiveSnapshot = {
  schema_version: number
  sequence: number
  previous_snapshot_id?: string
  snapshot_id: string
  content_hash: string
  provenance_hash: string
  content: {
    archive_id: string
    session: { id: string; adapter_id: string; resource_hash?: string; session_hash?: string }
    capture_state: 'open' | 'closed'
    archive_state: 'repairable' | 'sealed'
    objects: Array<{
      timeline_ordinal: number
      duration: number
      init_identity?: string
      discontinuity?: boolean
      program_date_time?: string
      byte_range?: { length: number; offset: number }
      state: 'present' | 'conflict'
      plaintext_size: number
      plaintext_sha256: string
      coordinate: RemoteArchiveCoordinate
    }>
    coverage: unknown[]
  }
  provenance: unknown[]
}
export type PeerReplicaManifest = ReplicaManifest
export type PeerArchiveCapabilities = {
  local_node_id: string
  sessions: PeerSessionInfo[]
  capabilities: { supplier_node_ids?: string[]; supplier_valid_until?: Record<string, string>; owner_subject_id: string; archive_id: string; snapshot_id?: string; grant_hash: string; expires_at: string }[]
  restore_capabilities?: { owner_subject_id: string; archive_id: string; snapshot_id?: string; grant_hash: string; expires_at: string }[]
}
export type RestoredArchiveCopy = {
  recording_id: string
  archive_id: string
  snapshot_id: string
  sequence?: number
  previous_snapshot_id?: string
  read_only: true
  playlist_url?: string
  original_url?: string
}
export type RestoredArchiveCopies = { restored_archives: RestoredArchiveCopy[]; next_cursor?: string }
export type NodeEnrollmentProof = { identity_id: string; previous_event_hash: string; node_id: string; node_public_key: string; enrollment_nonce: string; node_proof: string; expires_at: string }
export type OwnerSubjectReplicationPolicy = { minimum_replicas: string; grace_period_seconds: string; capacity_limit_bytes: string; relocate_after_grace: boolean }
export type OwnerAuthoritySubject = { subject: { subject_id: string; subject_type: 'person'; controller: { kind: 'identity' | 'node'; id: string }; controller_policy: string; policy_epoch: string; created_at: string }; replication_policy: OwnerSubjectReplicationPolicy; archive_ids: string[]; rekey_required_archives?: string[]; rekey_required_since_event_hash?: string; rekey_source_identity_id?: string; sequence: string; head_hash: string; frozen: boolean; fork_count: number; grants: { grant_hash: string; issuer: { kind: 'identity' | 'node'; id: string }; audience: { kind: 'identity' | 'node'; id: string }; archive_id: string; snapshot_id?: string; actions: string[]; expires_at: string; revoked: boolean; delegation_depth: string }[] }
export type OwnerAuthoritySubjects = { subjects: OwnerAuthoritySubject[] }
export type GlobalIdentityHistoryEvent = { canonical_event: string; signature: string }
export type GlobalIdentityForkChoice = {
  fork_id: string
  previous_event_hash: string
  first_head_hash: string
  second_head_hash: string
  first_sequence: string
  second_sequence: string
  resolution_conflict?: boolean
  resolution_fork_id?: string
  resolution_parent_hash?: string
  first_resolution_event_hash?: string
  second_resolution_event_hash?: string
}
export type GlobalIdentityHistoryBundle = { format: 'ir.identity.history/1'; identity_id: string; events: GlobalIdentityHistoryEvent[]; fork_evidence?: { previous_event_hash: string; first_event: GlobalIdentityHistoryEvent; second_event: GlobalIdentityHistoryEvent; first_branch?: GlobalIdentityHistoryEvent[]; second_branch?: GlobalIdentityHistoryEvent[] }[] }
export type RegisteredGlobalIdentity = { identity_id: string; sequence: string; head_hash: string; frozen: boolean; fork_count: number; node_ids: string[]; verified_at: string }
export type VerifiedGlobalIdentityRecipient = { identity_id: string; head_hash: string; verified_at: string; fresh_until: string; frozen: boolean; identity_signing_public_key: string; recovery_encryption_public_key: string }
export type AccountUser = { user_id: string; login: string; roles: string[]; role?: string; status: 'active' | 'disabled'; created_at: string }
export type AccountSession = { id: string; expires_at: string; current: boolean }
export type UserPreferences = { locale: 'system' | 'ko-KR' | 'en-US'; theme: 'system' | 'light' | 'dark'; timezone: string }
export type InstallationState = 'uninitialized' | 'setup_in_progress' | 'ready' | 'recovery_required'
export type InstallationStatus = {
  state: InstallationState
  administrator_configured: boolean
  recovery_required: boolean
  auth_disabled: boolean
  version: string
  release_channel: string
  diagnostic_code?: string
}
export type SetupStorageTest = {
  status: 'ready' | 'warning' | 'error'
  capacity_known: boolean
  total_bytes?: number
  used_bytes?: number
  free_bytes?: number
  write_test: 'passed' | 'failed'
  durability_test: 'passed' | 'failed'
  diagnostic_code?: string
}
