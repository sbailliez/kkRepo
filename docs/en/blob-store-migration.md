# Migrating a File Blob Store to S3

kkRepo supports online migration from a **File** blob store to an **S3-compatible** (or **OSS Native**) blob store without requiring the original Nexus instance. Repository URLs, artifact metadata, security scan results, download history, and checksums are preserved.

## How it works

1. **In-place `asset_blob` relocation:** Each `asset_blob` row owns its own `blob_store_id`, and all format download paths resolve storage from the blob row. Keeping `asset_blob.id` immutable preserves every foreign key (`asset`, `blob_reference`, `security_sbom`, `security_scan_run`, `security_scan_candidate`, `artifact_change_event`, and `npm_release_index_v2_*`).
2. **Store-level scope:** A migration operates on an entire File blob store because repositories share deduplicated blobs and security scanning stores non-asset blobs (SBOMs and raw reports) directly in the store.
3. **Zero-loss staging:** Source files stay on disk during copy, sweep, verification, and the rollback window. Deletion happens only in a separate **Cleanup** step after the cooldown period (default **7 days**) and a fresh target `stat` verification.

## Prerequisites

- Upgrade **every** kkRepo replica to this version (schema `V81`) before starting a migration.
- Configure and verify connectivity to the target S3/OSS blob store from every replica.
- Confirm that source File store storage is shared across any replicas participating in the migration worker pool.

## Migration lifecycle

### 1. Preflight (dry run)

Run `POST /internal/blob-stores/migrations/preflight` (or **Run preflight** in **Migration > Blob Store Migration**). Preflight makes no mutations and checks:

- Source is a File store, target is an S3/OSS store, and neither store is locked by another migration.
- Target write/read/verify/delete probe succeeds.
- Every live source blob exists on disk with matching size, valid lowercase SHA-256 (or `backfillMissingSha256` enabled), and size within `VerifiedBlobReader.MAX_BYTES` (~78.125 GiB).
- Soft-deleted blobs awaiting GC, non-asset blobs (SBOM/reports), active upload sessions, `download_offload_settings` references, and active migration-capable nodes vs. Quartz schedulers.

### 2. Cutover & parallel copy

Starting a migration (`POST /internal/blob-stores/migrations`) atomically:

1. Acquires `blob_store_migration_lock` rows on both stores (blocking concurrent migrations, store deletions, store config edits, and repository deletions).
2. Switches all repositories from the source File store to the target S3 store and broadcasts an unconditional repository catalog refresh across replicas.
3. Prunes the source store from `download_offload_settings` if present.
4. Enqueues all live `asset_blob` rows (including shared blobs and non-asset blobs).

Workers on all replicas claim small batches with DB-side lease timestamps (`FOR UPDATE SKIP LOCKED`), pin each blob via `blob_reference` to fence garbage collection without holding DB locks during upload, stream through `BandwidthLimiter` + `uploadVerified`, relocate `asset_blob` in place, and evict `AssetMetadataCache` for every referencing repository (including Maven groups).

Crashed attempts persist `(target_blob_ref, target_object_key, target_multipart_id)` so lease reclaimers discard orphaned S3 objects and incomplete multipart uploads via `discardVerifiedUpload`.

### 3. Sweep & verification

Because sibling replicas may cache repository runtime snapshots for up to 30 seconds, the sweep phase re-enqueues late writes to the source File store until `sweepGraceSeconds` (default **35s**) has elapsed, zero live blobs remain in the source store, and zero active upload sessions remain. Verification then reads target objects back (100% or configured sample percentage), checks size and SHA-256, writes the report, and marks the job `COMPLETED` only when zero failures, zero remaining live source blobs, and zero active source uploads remain.

### 4. Rollback (before cleanup)

Before cleanup begins, `POST /internal/blob-stores/migrations/{id}/rollback` switches repositories back to the source File store, checks that each source file still exists with matching size, reverts migrated `asset_blob` rows still pointing to the job's target keys, evicts metadata caches, and releases store locks. Blobs newly uploaded after cutover stay readable in S3 and are counted as `s3OnlyBlobsRemaining` in the rollback report.

### 5. Cleanup (after 7-day cooldown)

> **Warning:** After cleanup runs, quick rollback is no longer possible and **database backups taken before the migration are no longer usable** because old File objects have been deleted.

`POST /internal/blob-stores/migrations/{id}/cleanup` requires `status = COMPLETED` and `completed_at + kkrepo.blob-migration.cleanup-min-age-seconds` (default `604800`, 7 days). For every item, cleanup re-verifies that no `asset_blob` row (live or soft-deleted) references the source key and that the target object still exists in S3 with matching size before deleting the source file. Once all items are cleaned, store locks are released and the empty File store can be deleted.

## REST API (requires `nexus:*`)

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/internal/blob-stores/migrations/preflight` | Dry-run validation and probe |
| `GET` | `/internal/blob-stores/migrations` | List migration jobs |
| `GET` | `/internal/blob-stores/migrations/{id}` | Job details |
| `GET` | `/internal/blob-stores/migrations/{id}/report` | Detailed report and live remaining counts |
| `GET` | `/internal/blob-stores/migrations/{id}/items` | Paginated items (`status`, `afterId`, `limit`) |
| `POST` | `/internal/blob-stores/migrations` | Cut over writes and start copy |
| `POST` | `/internal/blob-stores/migrations/{id}/pause` | Pause running job |
| `POST` | `/internal/blob-stores/migrations/{id}/resume` | Resume paused/failed job |
| `POST` | `/internal/blob-stores/migrations/{id}/retry` | Re-queue failed items |
| `PATCH` | `/internal/blob-stores/migrations/{id}/limits` | Adjust `concurrency` and `bandwidthLimitBytesPerSec` |
| `POST` | `/internal/blob-stores/migrations/{id}/verify` | Run target object verification |
| `POST` | `/internal/blob-stores/migrations/{id}/rollback` | Roll back before cleanup |
| `POST` | `/internal/blob-stores/migrations/{id}/cleanup` | Delete verified source files after cooldown |

## Configuration

| Property | Default | Description |
| --- | --- | --- |
| `kkrepo.blob-migration.enabled` | `true` | Enable background worker and heartbeats |
| `kkrepo.blob-migration.poll-interval-ms` | `2000` | Job polling interval |
| `kkrepo.blob-migration.lease-seconds` | `300` | Item claim lease duration |
| `kkrepo.blob-migration.batch-size` | `16` | Max items claimed per poll |
| `kkrepo.blob-migration.default-concurrency` | `4` | Default per-job worker concurrency |
| `kkrepo.blob-migration.max-concurrency` | `32` | Max allowed concurrency |
| `kkrepo.blob-migration.sweep-grace-seconds` | `35` | Wait after cutover before completing sweep |
| `kkrepo.blob-migration.cleanup-min-age-seconds` | `604800` | Minimum cooldown after completion before cleanup (7 days) |
| `kkrepo.blob-migration.heartbeat-interval-ms` | `15000` | Node readiness heartbeat interval |
| `kkrepo.blob-migration.node-stale-seconds` | `60` | Node heartbeat staleness threshold |
