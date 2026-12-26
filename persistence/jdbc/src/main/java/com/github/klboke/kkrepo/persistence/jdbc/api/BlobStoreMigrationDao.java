package com.github.klboke.kkrepo.persistence.jdbc.api;

import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationNodeRecord;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public interface BlobStoreMigrationDao {
  // Job statuses
  String STATUS_RUNNING = "RUNNING";
  String STATUS_PAUSED = "PAUSED";
  String STATUS_VERIFYING = "VERIFYING";
  String STATUS_COMPLETED = "COMPLETED";
  String STATUS_ROLLING_BACK = "ROLLING_BACK";
  String STATUS_ROLLED_BACK = "ROLLED_BACK";
  String STATUS_CLEANING_UP = "CLEANING_UP";
  String STATUS_CLEANED_UP = "CLEANED_UP";
  String STATUS_FAILED = "FAILED";

  // Job phases
  String PHASE_COPYING = "COPYING";
  String PHASE_SWEEPING = "SWEEPING";
  String PHASE_VERIFYING = "VERIFYING";
  String PHASE_COMPLETED = "COMPLETED";
  String PHASE_ROLLBACK = "ROLLBACK";
  String PHASE_CLEANUP = "CLEANUP";

  // Item statuses
  String ITEM_PENDING = "PENDING";
  String ITEM_COPYING = "COPYING";
  String ITEM_COPIED = "COPIED";
  String ITEM_FAILED = "FAILED";
  String ITEM_SKIPPED = "SKIPPED";
  String ITEM_VERIFIED = "VERIFIED";
  String ITEM_ROLLED_BACK = "ROLLED_BACK";
  String ITEM_CLEANED_UP = "CLEANED_UP";

  // Lock roles
  String ROLE_SOURCE = "SOURCE";
  String ROLE_TARGET = "TARGET";

  long insertJob(BlobStoreMigrationJobRecord job);

  Optional<BlobStoreMigrationJobRecord> findJobById(long jobId);

  Optional<BlobStoreMigrationJobRecord> lockJobById(long jobId);

  List<BlobStoreMigrationJobRecord> listJobs(int limit);

  List<BlobStoreMigrationJobRecord> listActiveJobs();

  void updateJobState(long jobId, String status, String phase, String lastError);

  void markJobSwitched(long jobId, List<Long> switchedRepositoryIds);

  void markJobCompleted(long jobId, Map<String, Object> report);

  void markJobRolledBack(long jobId, Map<String, Object> report);

  void markJobCleanedUp(long jobId, Map<String, Object> report);

  void updateJobReport(long jobId, Map<String, Object> report);

  void updateJobLimits(long jobId, int concurrency, long bandwidthLimitBytesPerSec);

  void refreshJobCounters(long jobId);

  /** Locks source and target blob stores for a job. Throws DataIntegrityViolationException if already locked. */
  void acquireStoreLocks(long jobId, long sourceStoreId, long targetStoreId);

  void releaseStoreLocks(long jobId);

  boolean isStoreLocked(long blobStoreId);

  Optional<Long> findActiveJobIdForStore(long blobStoreId);

  /** Enqueues all currently live blobs from sourceStoreId into jobId idempotently. Returns inserted row count. */
  int enqueueLiveBlobs(long jobId, long sourceStoreId, long targetStoreId, int pageSize);

  List<BlobStoreMigrationItemRecord> claimItemsForCopy(
      long jobId, String owner, int leaseSeconds, int batchSize);

  boolean renewItemLease(long itemId, String owner, int leaseSeconds);

  void recordItemTargetAttempt(
      long itemId,
      String owner,
      String targetBlobRef,
      String targetObjectKey,
      byte[] targetObjectKeyHash);

  void recordItemMultipartId(long itemId, String owner, String multipartId);

  void markItemCopied(long itemId, String owner, String resolvedSha256);

  void markItemSkipped(long itemId, String owner, String reason);

  void markItemFailed(long itemId, String owner, String error);

  /** Releases a claimed item back to PENDING without counting as failed (used on cooperative pause/shutdown). */
  void releaseItemClaim(long itemId, String owner);

  void markItemVerified(long itemId);

  void markItemVerificationFailed(long itemId, String error);

  void markItemRolledBack(long itemId);

  void markItemCleanedUp(long itemId);

  int retryFailedItems(long jobId);

  List<BlobStoreMigrationItemRecord> listItemsByJob(long jobId, String status, long afterId, int limit);

  List<BlobStoreMigrationItemRecord> listCopiedItemsPage(long jobId, long afterId, int limit);

  List<BlobStoreMigrationItemRecord> listItemsPendingCleanupPage(long jobId, long afterId, int limit);

  List<BlobStoreMigrationItemRecord> listItemsForVerificationPage(long jobId, long afterId, int limit);

  MigrationItemCounts countItems(long jobId);

  long countActiveUploadSessionsForStore(long blobStoreId);

  Instant currentDbTime();

  void upsertNodeHeartbeat(
      String nodeId,
      String appVersion,
      String schemaVersion,
      Map<String, Object> probeResults);

  List<BlobStoreMigrationNodeRecord> listActiveNodes(int maxAgeSeconds);

  List<String> listActiveQuartzSchedulers();

  record MigrationItemCounts(
      long totalBlobs,
      long totalBytes,
      long pendingBlobs,
      long copyingBlobs,
      long copiedBlobs,
      long copiedBytes,
      long verifiedBlobs,
      long failedBlobs,
      long skippedBlobs,
      long rolledBackBlobs,
      long cleanedBlobs,
      long cleanedBytes) {
    public long migratedBlobs() {
      return copiedBlobs + verifiedBlobs + cleanedBlobs;
    }

    public long migratedBytes() {
      return copiedBytes;
    }
  }
}
