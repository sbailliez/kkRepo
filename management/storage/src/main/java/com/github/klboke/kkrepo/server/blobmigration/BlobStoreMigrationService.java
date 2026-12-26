package com.github.klboke.kkrepo.server.blobmigration;

import com.github.klboke.kkrepo.core.BlobObjectMetadata;
import com.github.klboke.kkrepo.core.BlobReference;
import com.github.klboke.kkrepo.core.BlobStorage;
import com.github.klboke.kkrepo.core.VerifiedBlobReader;
import com.github.klboke.kkrepo.core.blobstore.BlobStoreTypes;
import com.github.klboke.kkrepo.persistence.jdbc.api.AssetDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.AssetDao.BlobStoreBlobStats;
import com.github.klboke.kkrepo.persistence.jdbc.api.BlobReferenceDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao.MigrationItemCounts;
import com.github.klboke.kkrepo.persistence.jdbc.api.DownloadOffloadSettingsDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.PersistenceHashes;
import com.github.klboke.kkrepo.persistence.jdbc.api.RepositoryDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.SecurityAuditDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.SecurityAuditDao.AuditLogRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.AssetBlobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationNodeRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreRecord;
import com.github.klboke.kkrepo.server.blob.BlobReferenceCodec;
import com.github.klboke.kkrepo.server.cache.AssetMetadataCache;
import com.github.klboke.kkrepo.server.cache.VersionWatermark;
import com.github.klboke.kkrepo.server.catalog.RepositoryCatalogCache;
import com.github.klboke.kkrepo.server.runtime.BlobStorageRegistry;
import com.github.klboke.kkrepo.server.runtime.RepositoryRuntimeRegistry;
import com.github.klboke.kkrepo.storage.file.FileBlobStoreConfig;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
public class BlobStoreMigrationService {
  public static final String OWNER_TYPE = "blob_store_migration";
  static final String DOWNLOAD_OFFLOAD_VERSION = "settings.download-offload";
  private static final int SAMPLE_ANOMALY_LIMIT = 20;
  private static final int PAGE_SIZE = 500;

  private static final Logger log = LoggerFactory.getLogger(BlobStoreMigrationService.class);

  private final BlobStoreMigrationDao migrationDao;
  private final BlobStoreDao blobStoreDao;
  private final AssetDao assetDao;
  private final BlobReferenceDao blobReferenceDao;
  private final RepositoryDao repositoryDao;
  private final BlobStorageRegistry blobStorageRegistry;
  private final AssetMetadataCache assetMetadataCache;
  private final RepositoryRuntimeRegistry runtimeRegistry;
  private final RepositoryCatalogCache repositoryCatalogCache;
  private final DownloadOffloadSettingsDao downloadOffloadSettingsDao;
  private final VersionWatermark versionWatermark;
  private final SecurityAuditDao securityAuditDao;
  private final TransactionTemplate transactions;
  private final BlobStoreMigrationProperties properties;
  private final ConcurrentHashMap<String, Map<String, Object>> localProbeResults = new ConcurrentHashMap<>();
  private final String localNodeId = defaultNodeId();

  @Autowired
  public BlobStoreMigrationService(
      BlobStoreMigrationDao migrationDao,
      BlobStoreDao blobStoreDao,
      AssetDao assetDao,
      BlobReferenceDao blobReferenceDao,
      RepositoryDao repositoryDao,
      BlobStorageRegistry blobStorageRegistry,
      AssetMetadataCache assetMetadataCache,
      RepositoryRuntimeRegistry runtimeRegistry,
      RepositoryCatalogCache repositoryCatalogCache,
      DownloadOffloadSettingsDao downloadOffloadSettingsDao,
      VersionWatermark versionWatermark,
      SecurityAuditDao securityAuditDao,
      PlatformTransactionManager transactionManager,
      BlobStoreMigrationProperties properties) {
    this.migrationDao = migrationDao;
    this.blobStoreDao = blobStoreDao;
    this.assetDao = assetDao;
    this.blobReferenceDao = blobReferenceDao;
    this.repositoryDao = repositoryDao;
    this.blobStorageRegistry = blobStorageRegistry;
    this.assetMetadataCache = assetMetadataCache;
    this.runtimeRegistry = runtimeRegistry;
    this.repositoryCatalogCache = repositoryCatalogCache;
    this.downloadOffloadSettingsDao = downloadOffloadSettingsDao;
    this.versionWatermark = versionWatermark;
    this.securityAuditDao = securityAuditDao;
    this.transactions = new TransactionTemplate(transactionManager);
    this.properties = properties;
  }

  public String localNodeId() {
    return localNodeId;
  }

  public Map<String, Object> localProbeResults() {
    return Map.copyOf(localProbeResults);
  }

  public PreflightReport preflight(PreflightRequest request) {
    if (request == null || request.sourceBlobStoreId() == null || request.targetBlobStoreId() == null) {
      throw new IllegalArgumentException("sourceBlobStoreId and targetBlobStoreId are required");
    }
    long sourceId = request.sourceBlobStoreId();
    long targetId = request.targetBlobStoreId();
    boolean backfillSha256 = Boolean.TRUE.equals(request.backfillMissingSha256());

    List<String> blockers = new ArrayList<>();
    List<String> warnings = new ArrayList<>();

    if (sourceId == targetId) {
      blockers.add("Source and target blob stores must be different");
    }
    BlobStoreRecord source = blobStoreDao.findById(sourceId)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Source blob store not found"));
    BlobStoreRecord target = blobStoreDao.findById(targetId)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Target blob store not found"));

    if (!isFileStore(source)) {
      blockers.add("Source blob store '" + source.name() + "' must be a File blob store (found '" + source.type() + "')");
    }
    if (!isS3Target(target)) {
      blockers.add("Target blob store '" + target.name() + "' must be an S3 or OSS blob store (found '" + target.type() + "')");
    }
    if (migrationDao.isStoreLocked(sourceId)) {
      blockers.add("Source blob store '" + source.name() + "' is locked by an active migration");
    }
    if (migrationDao.isStoreLocked(targetId)) {
      blockers.add("Target blob store '" + target.name() + "' is locked by an active migration");
    }

    boolean targetProbeOk = false;
    String targetProbeError = null;
    if (isS3Target(target)) {
      try {
        probeTargetStore(target);
        targetProbeOk = true;
        localProbeResults.put(String.valueOf(targetId), Map.of("ok", true, "storeName", target.name()));
      } catch (RuntimeException e) {
        targetProbeError = safeMessage(e);
        blockers.add("Target blob store probe failed: " + targetProbeError);
        localProbeResults.put(String.valueOf(targetId),
            Map.of("ok", false, "storeName", target.name(), "error", targetProbeError));
      }
    }

    BlobStoreBlobStats stats = assetDao.summarizeBlobsByStore(sourceId, VerifiedBlobReader.MAX_BYTES);
    long scannedBlobs = 0;
    long scannedBytes = 0;
    long missingFiles = 0;
    long sizeMismatches = 0;
    long missingSha256Blobs = 0;
    long oversizedBlobs = 0;
    List<Map<String, Object>> sampleAnomalies = new ArrayList<>();

    if (isFileStore(source)) {
      BlobStorage sourceStorage = blobStorageRegistry.forBlobStoreId(sourceId);
      long afterId = 0L;
      while (true) {
        List<AssetBlobRecord> page = assetDao.listLiveBlobsPageByStore(sourceId, afterId, PAGE_SIZE);
        if (page.isEmpty()) {
          break;
        }
        for (AssetBlobRecord blob : page) {
          scannedBlobs++;
          scannedBytes += Math.max(0L, blob.size());
          if (!isValidSha256(blob.sha256())) {
            missingSha256Blobs++;
            addAnomaly(sampleAnomalies, blob, "MISSING_OR_INVALID_SHA256",
                "sha256=" + blob.sha256());
          }
          if (blob.size() > VerifiedBlobReader.MAX_BYTES) {
            oversizedBlobs++;
            addAnomaly(sampleAnomalies, blob, "OVERSIZED_BLOB",
                "size=" + blob.size() + " exceeds max=" + VerifiedBlobReader.MAX_BYTES);
          }
          BlobReference ref = BlobReferenceCodec.reference(
              blob.blobRef(), blob.objectKey(), blob.sha256(), blob.size());
          Optional<BlobObjectMetadata> meta = sourceStorage.stat(ref);
          if (meta.isEmpty()) {
            missingFiles++;
            addAnomaly(sampleAnomalies, blob, "MISSING_FILE", blob.objectKey());
          } else if (meta.get().reference().size() != blob.size()) {
            sizeMismatches++;
            addAnomaly(sampleAnomalies, blob, "SIZE_MISMATCH",
                "db=" + blob.size() + ", file=" + meta.get().reference().size());
          }
        }
        afterId = page.getLast().id();
        if (page.size() < PAGE_SIZE) {
          break;
        }
      }
    }

    if (missingFiles > 0) {
      blockers.add(missingFiles + " source file(s) are missing on disk");
    }
    if (sizeMismatches > 0) {
      blockers.add(sizeMismatches + " source file(s) have size mismatches");
    }
    if (oversizedBlobs > 0) {
      blockers.add(oversizedBlobs + " blob(s) exceed VerifiedBlobReader.MAX_BYTES (" + VerifiedBlobReader.MAX_BYTES + ")");
    }
    if (missingSha256Blobs > 0) {
      if (backfillSha256) {
        warnings.add(missingSha256Blobs + " blob(s) have missing/invalid SHA-256 and will be backfilled during copy");
      } else {
        blockers.add(missingSha256Blobs + " blob(s) have missing/invalid SHA-256 (enable backfillMissingSha256 to compute)");
      }
    }

    List<String> repoNames = repositoryDao.findNamesUsingBlobStore(sourceId);
    long activeUploads = migrationDao.countActiveUploadSessionsForStore(sourceId);
    if (activeUploads > 0) {
      warnings.add(activeUploads + " active upload session(s) currently reference the source store");
    }
    if (stats.deletedBlobs() > 0) {
      warnings.add(stats.deletedBlobs() + " soft-deleted blob(s) await garbage collection before source store deletion");
    }
    if (stats.nonAssetBlobs() > 0) {
      warnings.add(stats.nonAssetBlobs() + " non-asset blob(s) (e.g., scan SBOM/reports) will also be migrated");
    }

    boolean offloadConfigured = isDownloadOffloadReferencingStore(sourceId);
    if (offloadConfigured) {
      warnings.add("Source store is enabled in download_offload_settings; it will be pruned on migration cutover");
    }

    List<BlobStoreMigrationNodeRecord> activeNodes = migrationDao.listActiveNodes(properties.getNodeStaleSeconds());
    List<String> quartzSchedulers = migrationDao.listActiveQuartzSchedulers();
    if (!quartzSchedulers.isEmpty() && activeNodes.size() < quartzSchedulers.size()) {
      warnings.add("Active Quartz schedulers (" + quartzSchedulers.size()
          + ") outnumber migration-capable nodes (" + activeNodes.size()
          + "); ensure all replicas run the new version");
    }
    for (BlobStoreMigrationNodeRecord node : activeNodes) {
      Object probe = node.probeResults() == null ? null : node.probeResults().get(String.valueOf(targetId));
      if (probe instanceof Map<?, ?> map && Boolean.FALSE.equals(map.get("ok"))) {
        warnings.add("Node '" + node.nodeId() + "' reported a failed probe for target store: " + map.get("error"));
      }
    }

    return new PreflightReport(
        blockers.isEmpty(),
        sourceId,
        source.name(),
        targetId,
        target.name(),
        targetProbeOk,
        targetProbeError,
        scannedBlobs,
        scannedBytes,
        stats.deletedBlobs(),
        stats.nonAssetBlobs(),
        missingFiles,
        sizeMismatches,
        missingSha256Blobs,
        oversizedBlobs,
        activeUploads,
        repoNames.size(),
        repoNames,
        offloadConfigured,
        activeNodes.size(),
        quartzSchedulers.size(),
        List.copyOf(blockers),
        List.copyOf(warnings),
        List.copyOf(sampleAnomalies));
  }

  public BlobStoreMigrationJobRecord start(StartRequest request, String actor) {
    if (request == null || request.sourceBlobStoreId() == null || request.targetBlobStoreId() == null) {
      throw new IllegalArgumentException("sourceBlobStoreId and targetBlobStoreId are required");
    }
    long sourceId = request.sourceBlobStoreId();
    long targetId = request.targetBlobStoreId();
    if (sourceId == targetId) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Source and target blob stores must be different");
    }
    BlobStoreRecord source = blobStoreDao.findById(sourceId)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Source blob store not found"));
    BlobStoreRecord target = blobStoreDao.findById(targetId)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Target blob store not found"));
    if (!isFileStore(source)) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Source blob store must be a File blob store");
    }
    if (!isS3Target(target)) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Target blob store must be an S3 or OSS blob store");
    }

    probeTargetStore(target);
    localProbeResults.put(String.valueOf(targetId), Map.of("ok", true, "storeName", target.name()));

    int concurrency = clampConcurrency(request.concurrency());
    long bandwidthLimit = request.bandwidthLimitBytesPerSec() == null
        ? 0L : Math.max(0L, request.bandwidthLimitBytesPerSec());
    boolean backfillSha256 = Boolean.TRUE.equals(request.backfillMissingSha256());
    int samplePercent = normalizeSamplePercent(request.verifySamplePercent());

    BlobStoreBlobStats initialStats = assetDao.summarizeBlobsByStore(sourceId, VerifiedBlobReader.MAX_BYTES);
    Map<String, Object> preflightSummary = new LinkedHashMap<>();
    preflightSummary.put("initialLiveBlobs", initialStats.liveBlobs());
    preflightSummary.put("initialLiveBytes", initialStats.liveBytes());
    preflightSummary.put("initialDeletedBlobs", initialStats.deletedBlobs());
    preflightSummary.put("initialMissingSha256Blobs", initialStats.missingOrInvalidSha256Blobs());
    preflightSummary.put("initialOversizedBlobs", initialStats.oversizedBlobs());
    preflightSummary.put("initialNonAssetBlobs", initialStats.nonAssetBlobs());

    long jobId;
    boolean prunedOffload;
    List<Long> switchedRepoIds;
    try {
      StartResult result = transactions.execute(status -> {
        blobStoreDao.lockById(Math.min(sourceId, targetId));
        blobStoreDao.lockById(Math.max(sourceId, targetId));
        long id = migrationDao.insertJob(new BlobStoreMigrationJobRecord(
            null,
            sourceId,
            source.name(),
            targetId,
            target.name(),
            BlobStoreMigrationDao.STATUS_RUNNING,
            BlobStoreMigrationDao.PHASE_COPYING,
            concurrency,
            bandwidthLimit,
            backfillSha256,
            samplePercent,
            initialStats.liveBlobs(),
            initialStats.liveBytes(),
            0, 0, 0, 0, 0, 0, 0,
            null, null, null, null,
            actor,
            null,
            preflightSummary,
            Map.of(),
            List.of(),
            null, null));
        migrationDao.acquireStoreLocks(id, sourceId, targetId);
        List<Long> switched = repositoryDao.switchBlobStore(sourceId, targetId);
        migrationDao.markJobSwitched(id, switched);
        boolean offloadChanged = pruneDownloadOffloadStore(sourceId);
        migrationDao.enqueueLiveBlobs(id, sourceId, targetId, PAGE_SIZE);
        migrationDao.refreshJobCounters(id);
        repositoryCatalogCache.broadcastRefreshAfterCommit();
        return new StartResult(id, switched, offloadChanged);
      });
      jobId = Objects.requireNonNull(result).jobId();
      switchedRepoIds = result.switchedRepoIds();
      prunedOffload = result.prunedOffload();
    } catch (DataIntegrityViolationException conflict) {
      throw new ResponseStatusException(HttpStatus.CONFLICT,
          "One of the blob stores is already locked by an active migration", conflict);
    }

    runtimeRegistry.invalidateAll();
    if (prunedOffload) {
      versionWatermark.bump(DOWNLOAD_OFFLOAD_VERSION);
    }
    recordAudit(actor, "blob_migration.start", "POST", "/internal/blob-stores/migrations", 200, "SUCCESS", Map.of(
        "jobId", jobId,
        "sourceBlobStoreId", sourceId,
        "targetBlobStoreId", targetId,
        "switchedRepositories", switchedRepoIds.size(),
        "downloadOffloadPruned", prunedOffload));
    return requireJob(jobId);
  }

  public List<BlobStoreMigrationJobRecord> listJobs(int limit) {
    return migrationDao.listJobs(limit);
  }

  public BlobStoreMigrationJobRecord getJob(long jobId) {
    return requireJob(jobId);
  }

  public MigrationReportView getReport(long jobId) {
    BlobStoreMigrationJobRecord job = requireJob(jobId);
    MigrationItemCounts counts = migrationDao.countItems(jobId);
    long remainingSourceLive = job.sourceBlobStoreId() == null
        ? 0L : assetDao.summarizeBlobsByStore(job.sourceBlobStoreId(), VerifiedBlobReader.MAX_BYTES).liveBlobs();
    long activeUploads = job.sourceBlobStoreId() == null
        ? 0L : migrationDao.countActiveUploadSessionsForStore(job.sourceBlobStoreId());
    return new MigrationReportView(job, counts, remainingSourceLive, activeUploads);
  }

  public List<BlobStoreMigrationItemRecord> listItems(long jobId, String status, long afterId, int limit) {
    requireJob(jobId);
    return migrationDao.listItemsByJob(jobId, status, afterId, Math.min(200, Math.max(1, limit)));
  }

  public BlobStoreMigrationJobRecord pause(long jobId, String actor) {
    transactions.executeWithoutResult(status -> {
      BlobStoreMigrationJobRecord job = lockJob(jobId);
      if (!BlobStoreMigrationDao.STATUS_RUNNING.equals(job.status())) {
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Only RUNNING migrations can be paused (current: " + job.status() + ")");
      }
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_PAUSED, job.phase(), job.lastError());
    });
    recordAudit(actor, "blob_migration.pause", "POST", "/internal/blob-stores/migrations/" + jobId + "/pause",
        200, "SUCCESS", Map.of("jobId", jobId));
    return requireJob(jobId);
  }

  public BlobStoreMigrationJobRecord resume(long jobId, String actor) {
    transactions.executeWithoutResult(status -> {
      BlobStoreMigrationJobRecord job = lockJob(jobId);
      if (!BlobStoreMigrationDao.STATUS_PAUSED.equals(job.status())
          && !BlobStoreMigrationDao.STATUS_FAILED.equals(job.status())) {
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Only PAUSED or FAILED migrations can be resumed (current: " + job.status() + ")");
      }
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING, null);
    });
    recordAudit(actor, "blob_migration.resume", "POST", "/internal/blob-stores/migrations/" + jobId + "/resume",
        200, "SUCCESS", Map.of("jobId", jobId));
    return requireJob(jobId);
  }

  public BlobStoreMigrationJobRecord retryFailed(long jobId, String actor) {
    int retried = transactions.execute(status -> {
      BlobStoreMigrationJobRecord job = lockJob(jobId);
      if (BlobStoreMigrationDao.STATUS_CLEANING_UP.equals(job.status())
          || BlobStoreMigrationDao.STATUS_CLEANED_UP.equals(job.status())
          || BlobStoreMigrationDao.STATUS_ROLLED_BACK.equals(job.status())) {
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Cannot retry failed items in state " + job.status());
      }
      int count = migrationDao.retryFailedItems(jobId);
      migrationDao.refreshJobCounters(jobId);
      if (count > 0 && !BlobStoreMigrationDao.STATUS_PAUSED.equals(job.status())) {
        migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING, null);
      }
      return count;
    });
    recordAudit(actor, "blob_migration.retry", "POST", "/internal/blob-stores/migrations/" + jobId + "/retry",
        200, "SUCCESS", Map.of("jobId", jobId, "retriedItems", retried));
    return requireJob(jobId);
  }

  public BlobStoreMigrationJobRecord updateLimits(
      long jobId, int concurrency, long bandwidthLimitBytesPerSec, String actor) {
    int clamped = clampConcurrency(concurrency);
    long clampedBandwidth = Math.max(0L, bandwidthLimitBytesPerSec);
    transactions.executeWithoutResult(status -> {
      lockJob(jobId);
      migrationDao.updateJobLimits(jobId, clamped, clampedBandwidth);
    });
    recordAudit(actor, "blob_migration.limits", "PATCH", "/internal/blob-stores/migrations/" + jobId + "/limits",
        200, "SUCCESS", Map.of("jobId", jobId, "concurrency", clamped, "bandwidthLimitBytesPerSec", clampedBandwidth));
    return requireJob(jobId);
  }

  public BlobStoreMigrationJobRecord verify(long jobId, Integer requestedSamplePercent, String actor) {
    BlobStoreMigrationJobRecord job = transactions.execute(status -> {
      BlobStoreMigrationJobRecord locked = lockJob(jobId);
      if (BlobStoreMigrationDao.STATUS_ROLLED_BACK.equals(locked.status())
          || BlobStoreMigrationDao.STATUS_CLEANING_UP.equals(locked.status())
          || BlobStoreMigrationDao.STATUS_CLEANED_UP.equals(locked.status())) {
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Cannot verify migration in state " + locked.status());
      }
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_VERIFYING, BlobStoreMigrationDao.PHASE_VERIFYING, null);
      return locked;
    });

    int samplePercent = requestedSamplePercent == null
        ? normalizeSamplePercent(job.verifySamplePercent())
        : normalizeSamplePercent(requestedSamplePercent);
    BlobStorage targetStorage = blobStorageRegistry.forBlobStoreId(job.targetBlobStoreId());
    long checked = 0;
    long passed = 0;
    long failed = 0;
    long afterId = 0L;

    while (true) {
      List<BlobStoreMigrationItemRecord> page = migrationDao.listItemsForVerificationPage(jobId, afterId, PAGE_SIZE);
      if (page.isEmpty()) {
        break;
      }
      for (BlobStoreMigrationItemRecord item : page) {
        if (samplePercent < 100 && Math.floorMod(item.assetBlobId(), 100L) >= samplePercent) {
          continue;
        }
        checked++;
        String failure = verifyOneItem(targetStorage, item);
        if (failure == null) {
          migrationDao.markItemVerified(item.id());
          passed++;
        } else {
          migrationDao.markItemVerificationFailed(item.id(), failure);
          failed++;
        }
      }
      afterId = page.getLast().id();
      if (page.size() < PAGE_SIZE) {
        break;
      }
    }

    migrationDao.refreshJobCounters(jobId);
    MigrationItemCounts counts = migrationDao.countItems(jobId);
    BlobStoreBlobStats remainingSource = assetDao.summarizeBlobsByStore(job.sourceBlobStoreId(), VerifiedBlobReader.MAX_BYTES);
    long activeUploads = migrationDao.countActiveUploadSessionsForStore(job.sourceBlobStoreId());

    Map<String, Object> report = new LinkedHashMap<>();
    report.put("verifiedAt", Instant.now().toString());
    report.put("samplePercent", samplePercent);
    report.put("checkedBlobs", checked);
    report.put("passedBlobs", passed);
    report.put("failedVerificationBlobs", failed);
    report.put("totalBlobs", counts.totalBlobs());
    report.put("totalBytes", counts.totalBytes());
    report.put("migratedBlobs", counts.migratedBlobs());
    report.put("migratedBytes", counts.migratedBytes());
    report.put("failedBlobs", counts.failedBlobs());
    report.put("skippedBlobs", counts.skippedBlobs());
    report.put("remainingSourceLiveBlobs", remainingSource.liveBlobs());
    report.put("remainingSourceDeletedBlobs", remainingSource.deletedBlobs());
    report.put("activeSourceUploadSessions", activeUploads);

    boolean canComplete = failed == 0
        && counts.failedBlobs() == 0
        && counts.pendingBlobs() == 0
        && counts.copyingBlobs() == 0
        && remainingSource.liveBlobs() == 0
        && activeUploads == 0;

    if (canComplete) {
      migrationDao.markJobCompleted(jobId, report);
      recordAudit(actor, "blob_migration.complete", "POST", "/internal/blob-stores/migrations/" + jobId + "/verify",
          200, "SUCCESS", report);
    } else {
      String reason = "Verification incomplete: failed=" + (failed + counts.failedBlobs())
          + ", remainingSourceLive=" + remainingSource.liveBlobs()
          + ", activeUploads=" + activeUploads;
      migrationDao.updateJobReport(jobId, report);
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_FAILED, BlobStoreMigrationDao.PHASE_VERIFYING, reason);
      recordAudit(actor, "blob_migration.verify_failed", "POST", "/internal/blob-stores/migrations/" + jobId + "/verify",
          409, "FAILURE", report);
    }
    return requireJob(jobId);
  }

  public BlobStoreMigrationJobRecord rollback(long jobId, String actor) {
    BlobStoreMigrationJobRecord job = transactions.execute(status -> {
      BlobStoreMigrationJobRecord locked = lockJob(jobId);
      if (BlobStoreMigrationDao.STATUS_CLEANING_UP.equals(locked.status())
          || BlobStoreMigrationDao.STATUS_CLEANED_UP.equals(locked.status())
          || BlobStoreMigrationDao.STATUS_ROLLED_BACK.equals(locked.status())
          || BlobStoreMigrationDao.STATUS_ROLLING_BACK.equals(locked.status())) {
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Rollback is not permitted in state " + locked.status());
      }
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_ROLLING_BACK, BlobStoreMigrationDao.PHASE_ROLLBACK, null);
      if (locked.switchedRepositoryIds() != null && !locked.switchedRepositoryIds().isEmpty()
          && locked.sourceBlobStoreId() != null && locked.targetBlobStoreId() != null) {
        repositoryDao.switchBlobStoreForIds(
            locked.switchedRepositoryIds(), locked.targetBlobStoreId(), locked.sourceBlobStoreId());
        repositoryCatalogCache.broadcastRefreshAfterCommit();
      }
      return locked;
    });
    runtimeRegistry.invalidateAll();

    long sourceId = job.sourceBlobStoreId();
    long targetId = job.targetBlobStoreId();
    BlobStorage sourceStorage = blobStorageRegistry.forBlobStoreId(sourceId);
    long reverted = 0;
    long missingSource = 0;
    long afterId = 0L;

    while (true) {
      List<BlobStoreMigrationItemRecord> page = migrationDao.listCopiedItemsPage(jobId, afterId, PAGE_SIZE);
      if (page.isEmpty()) {
        break;
      }
      for (BlobStoreMigrationItemRecord item : page) {
        BlobReference sourceRef = BlobReferenceCodec.reference(
            item.sourceBlobRef(), item.sourceObjectKey(), item.sha256(), item.size());
        Optional<BlobObjectMetadata> meta = sourceStorage.stat(sourceRef);
        if (meta.isEmpty() || meta.get().reference().size() != item.size()) {
          missingSource++;
          log.warn("Rollback skipped blobId={} because source file is missing or size changed: {}",
              item.assetBlobId(), item.sourceObjectKey());
          continue;
        }
        CommitResult revertResult = transactions.execute(status -> {
          boolean ok = assetDao.relocateLiveBlob(
              item.assetBlobId(),
              targetId,
              item.targetObjectKeyHash(),
              sourceId,
              item.sourceBlobRef(),
              PersistenceHashes.blobRefHash(item.sourceBlobRef()),
              item.sourceObjectKey(),
              item.sourceObjectKeyHash(),
              null);
          if (!ok) {
            return new CommitResult(false, List.of());
          }
          migrationDao.markItemRolledBack(item.id());
          return new CommitResult(true, assetDao.findRepositoryIdsReferencingBlob(item.assetBlobId()));
        });
        if (revertResult != null && revertResult.relocated()) {
          evictRepositories(revertResult.repositoryIds());
          reverted++;
        }
      }
      afterId = page.getLast().id();
      if (page.size() < PAGE_SIZE) {
        break;
      }
    }

    long s3OnlyRemaining = assetDao.summarizeBlobsByStore(targetId, VerifiedBlobReader.MAX_BYTES).liveBlobs();
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("rolledBackAt", Instant.now().toString());
    report.put("revertedBlobs", reverted);
    report.put("missingSourceBlobs", missingSource);
    report.put("s3OnlyBlobsRemaining", s3OnlyRemaining);

    migrationDao.refreshJobCounters(jobId);
    migrationDao.markJobRolledBack(jobId, report);
    migrationDao.releaseStoreLocks(jobId);
    recordAudit(actor, "blob_migration.rollback", "POST", "/internal/blob-stores/migrations/" + jobId + "/rollback",
        200, "SUCCESS", report);
    return requireJob(jobId);
  }

  public BlobStoreMigrationJobRecord cleanup(long jobId, String actor) {
    BlobStoreMigrationJobRecord job = transactions.execute(status -> {
      BlobStoreMigrationJobRecord locked = lockJob(jobId);
      if (!BlobStoreMigrationDao.STATUS_COMPLETED.equals(locked.status())
          && !BlobStoreMigrationDao.STATUS_CLEANING_UP.equals(locked.status())) {
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Cleanup requires a COMPLETED migration (current: " + locked.status() + ")");
      }
      Instant dbNow = migrationDao.currentDbTime();
      long minAge = Math.max(0L, properties.getCleanupMinAgeSeconds());
      Instant earliest = locked.completedAt() == null ? dbNow : locked.completedAt().plusSeconds(minAge);
      if (dbNow.isBefore(earliest)) {
        long remainingSeconds = Duration.between(dbNow, earliest).toSeconds();
        throw new ResponseStatusException(HttpStatus.CONFLICT,
            "Source cleanup cooldown has not elapsed yet; retry in " + remainingSeconds + " seconds");
      }
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_CLEANING_UP, BlobStoreMigrationDao.PHASE_CLEANUP, null);
      return locked;
    });

    long sourceId = job.sourceBlobStoreId();
    BlobStorage sourceStorage = blobStorageRegistry.forBlobStoreId(sourceId);
    BlobStorage targetStorage = blobStorageRegistry.forBlobStoreId(job.targetBlobStoreId());
    long deleted = 0;
    long retained = 0;
    long failed = 0;
    long afterId = 0L;

    while (true) {
      List<BlobStoreMigrationItemRecord> page = migrationDao.listItemsPendingCleanupPage(jobId, afterId, PAGE_SIZE);
      if (page.isEmpty()) {
        break;
      }
      for (BlobStoreMigrationItemRecord item : page) {
        if (assetDao.hasAnyBlobForObjectKeyHash(sourceId, item.sourceObjectKeyHash())) {
          retained++;
          continue;
        }
        BlobReference targetRef = BlobReferenceCodec.reference(
            item.targetBlobRef(), item.targetObjectKey(), item.sha256(), item.size());
        Optional<BlobObjectMetadata> targetMeta = targetStorage.stat(targetRef);
        if (targetMeta.isEmpty() || targetMeta.get().reference().size() != item.size()) {
          failed++;
          log.error("Refusing to delete source file for blobId={} because target object check failed: {}",
              item.assetBlobId(), item.targetObjectKey());
          continue;
        }
        BlobReference sourceRef = BlobReferenceCodec.reference(
            item.sourceBlobRef(), item.sourceObjectKey(), item.sha256(), item.size());
        sourceStorage.delete(sourceRef);
        migrationDao.markItemCleanedUp(item.id());
        deleted++;
      }
      afterId = page.getLast().id();
      if (page.size() < PAGE_SIZE) {
        break;
      }
    }

    migrationDao.refreshJobCounters(jobId);
    Map<String, Object> report = new LinkedHashMap<>();
    if (job.report() != null) {
      report.putAll(job.report());
    }
    report.put("cleanupAt", Instant.now().toString());
    report.put("cleanedFiles", deleted);
    report.put("retainedFilesStillReferenced", retained);
    report.put("failedCleanupChecks", failed);

    if (failed == 0 && retained == 0) {
      migrationDao.markJobCleanedUp(jobId, report);
      migrationDao.releaseStoreLocks(jobId);
      recordAudit(actor, "blob_migration.cleanup", "POST", "/internal/blob-stores/migrations/" + jobId + "/cleanup",
          200, "SUCCESS", report);
    } else {
      migrationDao.updateJobReport(jobId, report);
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_COMPLETED, BlobStoreMigrationDao.PHASE_CLEANUP,
          "Cleanup incomplete: retained=" + retained + ", failedChecks=" + failed);
      recordAudit(actor, "blob_migration.cleanup_incomplete", "POST",
          "/internal/blob-stores/migrations/" + jobId + "/cleanup", 409, "FAILURE", report);
    }
    return requireJob(jobId);
  }

  /**
   * Executes one claimed migration item without holding database locks during object I/O.
   * Package/public for both {@link BlobStoreMigrationWorker} and direct unit/integration tests.
   */
  public void executeItemCopy(
      BlobStoreMigrationJobRecord job,
      BlobStoreMigrationItemRecord item,
      String owner,
      BandwidthLimiter limiter,
      BooleanSupplier shouldAbort) {
    BlobStorage sourceStorage = blobStorageRegistry.forBlobStoreId(item.sourceBlobStoreId());
    BlobStorage targetStorage = blobStorageRegistry.forBlobStoreId(item.targetBlobStoreId());

    // Recover orphaned object or multipart state left by a previously crashed lease holder.
    if (item.targetObjectKey() != null && item.targetBlobRef() != null) {
      BlobReference previousTarget = BlobReferenceCodec.reference(
          item.targetBlobRef(), item.targetObjectKey(), item.sha256(), item.size());
      try {
        targetStorage.discardVerifiedUpload(previousTarget, item.targetMultipartId());
      } catch (RuntimeException cleanupError) {
        migrationDao.markItemFailed(item.id(), owner, "Failed cleaning prior attempt: " + safeMessage(cleanupError));
        return;
      }
    }

    boolean retained = false;
    BlobReference targetRef = null;
    try {
      AcquireResult acquire = transactions.execute(status -> {
        boolean ok = blobReferenceDao.retain(OWNER_TYPE, job.id(), item.assetBlobId());
        if (!ok) {
          return new AcquireResult(false, null, "Blob missing or already soft-deleted");
        }
        Optional<AssetBlobRecord> locked = assetDao.lockLiveBlobById(item.assetBlobId());
        if (locked.isEmpty()) {
          blobReferenceDao.release(OWNER_TYPE, job.id(), item.assetBlobId());
          return new AcquireResult(false, null, "Blob no longer live");
        }
        AssetBlobRecord blob = locked.get();
        if (blob.blobStoreId() != item.sourceBlobStoreId()) {
          blobReferenceDao.release(OWNER_TYPE, job.id(), item.assetBlobId());
          return new AcquireResult(false, null, "Blob already moved out of source store");
        }
        return new AcquireResult(true, blob, null);
      });

      if (acquire == null || !acquire.retained()) {
        migrationDao.markItemSkipped(item.id(), owner, acquire == null ? "Blob unavailable" : acquire.skipReason());
        return;
      }
      retained = true;
      AssetBlobRecord blob = acquire.blob();
      if (blob.size() > VerifiedBlobReader.MAX_BYTES) {
        migrationDao.markItemFailed(item.id(), owner, "Blob exceeds VerifiedBlobReader.MAX_BYTES: " + blob.size());
        return;
      }

      BlobReference sourceRef = BlobReferenceCodec.reference(
          blob.blobRef(), blob.objectKey(), blob.sha256(), blob.size());
      String resolvedSha256 = blob.sha256();
      String backfilledSha256 = null;
      if (!isValidSha256(resolvedSha256)) {
        if (!job.backfillMissingSha256()) {
          migrationDao.markItemFailed(item.id(), owner,
              "Missing or invalid sha256; enable backfillMissingSha256 to compute");
          return;
        }
        resolvedSha256 = computeAndVerifyBackfillSha256(sourceStorage, sourceRef, blob, limiter, shouldAbort);
        backfilledSha256 = resolvedSha256;
      }

      if (shouldAbort != null && shouldAbort.getAsBoolean()) {
        migrationDao.releaseItemClaim(item.id(), owner);
        return;
      }

      targetRef = targetStorage.prepareVerifiedUpload("migration-" + job.id(), resolvedSha256, blob.size());
      String targetBlobRef = BlobReferenceCodec.format(targetRef);
      byte[] targetKeyHash = PersistenceHashes.objectKeyHash(targetRef.objectKey());
      migrationDao.recordItemTargetAttempt(item.id(), owner, targetBlobRef, targetRef.objectKey(), targetKeyHash);

      try (InputStream sourceStream = sourceStorage.get(sourceRef)
          .orElseThrow(() -> new IllegalStateException("Source file missing: " + blob.objectKey()));
          InputStream throttled = new ThrottledInputStream(sourceStream, limiter, shouldAbort)) {
        targetStorage.uploadVerified(
            targetRef,
            throttled,
            multipartId -> migrationDao.recordItemMultipartId(item.id(), owner, multipartId));
      }

      final BlobReference committedTargetRef = targetRef;
      final String finalSha256 = backfilledSha256;
      CommitResult committed = transactions.execute(status -> {
        boolean relocated = assetDao.relocateLiveBlob(
            blob.id(),
            item.sourceBlobStoreId(),
            blob.objectKeyHash(),
            item.targetBlobStoreId(),
            targetBlobRef,
            PersistenceHashes.blobRefHash(targetBlobRef),
            committedTargetRef.objectKey(),
            targetKeyHash,
            finalSha256);
        blobReferenceDao.release(OWNER_TYPE, job.id(), blob.id());
        if (!relocated) {
          migrationDao.markItemSkipped(item.id(), owner, "Blob deleted or modified during copy");
          return new CommitResult(false, List.of());
        }
        List<Long> repoIds = assetDao.findRepositoryIdsReferencingBlob(blob.id());
        migrationDao.markItemCopied(item.id(), owner, finalSha256);
        return new CommitResult(true, repoIds);
      });
      retained = false;

      if (committed != null && committed.relocated()) {
        evictRepositories(committed.repositoryIds());
      } else {
        deleteTargetQuietly(targetStorage, targetRef);
      }
    } catch (MigrationPausedException paused) {
      log.debug("Migration job {} item {} interrupted for pause/shutdown", job.id(), item.id());
      migrationDao.releaseItemClaim(item.id(), owner);
      if (targetRef != null) {
        deleteTargetQuietly(targetStorage, targetRef);
      }
    } catch (RuntimeException | IOException error) {
      log.warn("Migration job {} item {} blobId={} failed: {}", job.id(), item.id(), item.assetBlobId(),
          safeMessage(error));
      migrationDao.markItemFailed(item.id(), owner, safeMessage(error));
    } finally {
      if (retained) {
        try {
          transactions.executeWithoutResult(status ->
              blobReferenceDao.release(OWNER_TYPE, job.id(), item.assetBlobId()));
        } catch (RuntimeException releaseError) {
          log.warn("Failed releasing migration blob_reference jobId={} blobId={}",
              job.id(), item.assetBlobId(), releaseError);
        }
      }
    }
  }

  private String verifyOneItem(BlobStorage targetStorage, BlobStoreMigrationItemRecord item) {
    if (item.targetBlobRef() == null || item.targetObjectKey() == null) {
      return "Missing target object metadata";
    }
    BlobReference targetRef = BlobReferenceCodec.reference(
        item.targetBlobRef(), item.targetObjectKey(), item.sha256(), item.size());
    try (InputStream stream = targetStorage.get(targetRef).orElse(null)) {
      if (stream == null) {
        return "Target object not found: " + item.targetObjectKey();
      }
      MessageDigest sha256 = shaDigest("SHA-256");
      byte[] buffer = new byte[64 * 1024];
      long total = 0;
      int read;
      while ((read = stream.read(buffer)) >= 0) {
        sha256.update(buffer, 0, read);
        total += read;
      }
      if (total != item.size()) {
        return "Target size mismatch: expected=" + item.size() + ", actual=" + total;
      }
      String actualSha = HexFormat.of().formatHex(sha256.digest());
      if (isValidSha256(item.sha256()) && !item.sha256().equalsIgnoreCase(actualSha)) {
        return "Target SHA-256 mismatch: expected=" + item.sha256() + ", actual=" + actualSha;
      }
      return null;
    } catch (IOException | RuntimeException e) {
      return "Verification read error: " + safeMessage(e);
    }
  }

  private String computeAndVerifyBackfillSha256(
      BlobStorage sourceStorage,
      BlobReference sourceRef,
      AssetBlobRecord blob,
      BandwidthLimiter limiter,
      BooleanSupplier shouldAbort) throws IOException {
    MessageDigest sha256 = shaDigest("SHA-256");
    MessageDigest sha1 = shaDigest("SHA-1");
    MessageDigest md5 = shaDigest("MD5");
    long total = 0;
    try (InputStream in = sourceStorage.get(sourceRef)
        .orElseThrow(() -> new IllegalStateException("Source file missing: " + blob.objectKey()));
        InputStream throttled = new ThrottledInputStream(in, limiter, shouldAbort)) {
      byte[] buffer = new byte[64 * 1024];
      int read;
      while ((read = throttled.read(buffer)) >= 0) {
        sha256.update(buffer, 0, read);
        sha1.update(buffer, 0, read);
        md5.update(buffer, 0, read);
        total += read;
      }
    }
    if (total != blob.size()) {
      throw new IllegalStateException("Source size mismatch while backfilling SHA-256: expected="
          + blob.size() + ", actual=" + total);
    }
    if (blob.sha1() != null && !blob.sha1().isBlank()) {
      String actualSha1 = HexFormat.of().formatHex(sha1.digest());
      if (!blob.sha1().equalsIgnoreCase(actualSha1)) {
        throw new IllegalStateException("Source SHA-1 mismatch while backfilling SHA-256");
      }
    }
    if (blob.md5() != null && !blob.md5().isBlank()) {
      String actualMd5 = HexFormat.of().formatHex(md5.digest());
      if (!blob.md5().equalsIgnoreCase(actualMd5)) {
        throw new IllegalStateException("Source MD5 mismatch while backfilling SHA-256");
      }
    }
    return HexFormat.of().formatHex(sha256.digest());
  }

  public void probeTargetStore(BlobStoreRecord target) {
    BlobStorage storage = blobStorageRegistry.forBlobStoreId(target.id());
    byte[] payload = ("kkrepo-migration-probe-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
    String sha256 = HexFormat.of().formatHex(shaDigest("SHA-256").digest(payload));
    String probePath = "migration-preflight-" + UUID.randomUUID();
    BlobReference ref = storage.put("_system", probePath, new ByteArrayInputStream(payload), payload.length, sha256);
    try {
      byte[] readBack;
      try (InputStream in = storage.get(ref)
          .orElseThrow(() -> new IllegalStateException("Probe object could not be read back"))) {
        readBack = in.readAllBytes();
      }
      if (!Arrays.equals(payload, readBack)) {
        throw new IllegalStateException("Probe object content mismatch");
      }
    } catch (IOException e) {
      throw new IllegalStateException("Probe read failed: " + e.getMessage(), e);
    } finally {
      try {
        storage.delete(ref);
      } catch (RuntimeException deleteError) {
        log.warn("Failed deleting migration probe object {}", ref.objectKey(), deleteError);
      }
    }
  }

  private boolean isDownloadOffloadReferencingStore(long sourceStoreId) {
    if (downloadOffloadSettingsDao == null) {
      return false;
    }
    DownloadOffloadSettingsDao.Settings settings = downloadOffloadSettingsDao.read();
    return settings != null && settings.storeIds().contains(sourceStoreId);
  }

  private boolean pruneDownloadOffloadStore(long sourceStoreId) {
    if (downloadOffloadSettingsDao == null) {
      return false;
    }
    DownloadOffloadSettingsDao.Settings settings = downloadOffloadSettingsDao.read();
    if (settings == null || !settings.storeIds().contains(sourceStoreId)) {
      return false;
    }
    List<Long> remaining = settings.storeIds().stream().filter(id -> id != sourceStoreId).toList();
    boolean enabled = settings.enabled() && !remaining.isEmpty();
    return downloadOffloadSettingsDao.replace(new DownloadOffloadSettingsDao.Settings(
        settings.revision(), enabled, settings.method(), settings.customHeader(), settings.customTarget(), remaining));
  }

  private void evictRepositories(List<Long> repositoryIds) {
    if (assetMetadataCache == null || repositoryIds == null) {
      return;
    }
    Set<Long> unique = new LinkedHashSet<>(repositoryIds);
    for (Long repoId : unique) {
      try {
        assetMetadataCache.evictRepository(repoId);
      } catch (RuntimeException e) {
        log.warn("Failed evicting asset metadata cache for repository {}", repoId, e);
      }
    }
  }

  private static void deleteTargetQuietly(BlobStorage targetStorage, BlobReference targetRef) {
    try {
      targetStorage.delete(targetRef);
    } catch (RuntimeException e) {
      log.warn("Failed deleting unused migration target object {}", targetRef.objectKey(), e);
    }
  }

  void recordSystemAudit(String action, long jobId, String outcome, Map<String, Object> details) {
    recordAudit(null, action, "SCHEDULED", "/internal/blob-stores/migrations/" + jobId,
        "SUCCESS".equals(outcome) ? 200 : 500, outcome, details);
  }

  private void recordAudit(
      String actor, String action, String method, String path, int status, String outcome, Map<String, Object> details) {
    if (securityAuditDao == null) {
      return;
    }
    try {
      Map<String, Object> payload = new LinkedHashMap<>();
      payload.put("action", action);
      if (details != null) {
        payload.putAll(details);
      }
      boolean system = actor == null || actor.isBlank();
      securityAuditDao.insert(new AuditLogRecord(
          LocalDateTime.now(ZoneOffset.UTC),
          system ? "system" : "admin",
          system ? "blob-store-migration" : actor,
          system ? "system" : "local",
          null,
          null,
          method,
          path,
          "nexus:*",
          status,
          outcome,
          payload));
    } catch (RuntimeException e) {
      log.warn("Failed writing migration audit event {}", action, e);
    }
  }

  private BlobStoreMigrationJobRecord requireJob(long jobId) {
    return migrationDao.findJobById(jobId)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Blob-store migration job not found"));
  }

  private BlobStoreMigrationJobRecord lockJob(long jobId) {
    return migrationDao.lockJobById(jobId)
        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Blob-store migration job not found"));
  }

  private int clampConcurrency(Integer requested) {
    int max = Math.max(1, properties.getMaxConcurrency());
    int value = requested == null || requested <= 0 ? properties.getDefaultConcurrency() : requested;
    return Math.max(1, Math.min(max, value));
  }

  private static int normalizeSamplePercent(Integer requested) {
    if (requested == null) return 100;
    return Math.max(1, Math.min(100, requested));
  }

  static boolean isFileStore(BlobStoreRecord store) {
    return store != null && FileBlobStoreConfig.isFileStore(store.type(), store.attributes());
  }

  static boolean isS3Target(BlobStoreRecord store) {
    if (store == null) return false;
    if (FileBlobStoreConfig.isFileStore(store.type(), store.attributes())) return false;
    if (BlobStoreTypes.AZURE.equalsIgnoreCase(store.type())) return false;
    String lower = store.type() == null ? "" : store.type().trim().toLowerCase(Locale.ROOT);
    return "s3".equals(lower) || "aws-s3".equals(lower) || "oss-native".equals(lower);
  }

  static boolean isValidSha256(String value) {
    if (value == null || value.length() != 64) return false;
    for (int i = 0; i < 64; i++) {
      char c = value.charAt(i);
      if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
        return false;
      }
    }
    return true;
  }

  private static void addAnomaly(
      List<Map<String, Object>> samples, AssetBlobRecord blob, String code, String detail) {
    if (samples.size() >= SAMPLE_ANOMALY_LIMIT) {
      return;
    }
    Map<String, Object> entry = new LinkedHashMap<>();
    entry.put("blobId", blob.id());
    entry.put("objectKey", blob.objectKey());
    entry.put("size", blob.size());
    entry.put("code", code);
    entry.put("detail", detail);
    samples.add(entry);
  }

  private static MessageDigest shaDigest(String algorithm) {
    try {
      return MessageDigest.getInstance(algorithm);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String safeMessage(Throwable t) {
    String msg = t.getMessage();
    return msg == null || msg.isBlank() ? t.getClass().getSimpleName() : msg;
  }

  private static String defaultNodeId() {
    return java.lang.management.ManagementFactory.getRuntimeMXBean().getName();
  }

  private record StartResult(long jobId, List<Long> switchedRepoIds, boolean prunedOffload) {}

  private record AcquireResult(boolean retained, AssetBlobRecord blob, String skipReason) {}

  private record CommitResult(boolean relocated, List<Long> repositoryIds) {}

  public record PreflightRequest(
      Long sourceBlobStoreId,
      Long targetBlobStoreId,
      Boolean backfillMissingSha256) {}

  public record StartRequest(
      Long sourceBlobStoreId,
      Long targetBlobStoreId,
      Integer concurrency,
      Long bandwidthLimitBytesPerSec,
      Boolean backfillMissingSha256,
      Integer verifySamplePercent) {}

  public record PreflightReport(
      boolean ready,
      long sourceBlobStoreId,
      String sourceBlobStoreName,
      long targetBlobStoreId,
      String targetBlobStoreName,
      boolean targetProbeOk,
      String targetProbeError,
      long totalBlobs,
      long totalBytes,
      long deletedBlobs,
      long nonAssetBlobs,
      long missingFiles,
      long sizeMismatches,
      long missingSha256Blobs,
      long oversizedBlobs,
      long activeUploadSessions,
      int repositoryCount,
      List<String> repositories,
      boolean downloadOffloadConfigured,
      int activeMigrationNodes,
      int activeQuartzSchedulers,
      List<String> blockers,
      List<String> warnings,
      List<Map<String, Object>> sampleAnomalies) {}

  public record MigrationReportView(
      BlobStoreMigrationJobRecord job,
      MigrationItemCounts counts,
      long remainingSourceLiveBlobs,
      long activeSourceUploadSessions) {}
}
