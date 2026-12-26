package com.github.klboke.kkrepo.server.blobmigration;

import com.github.klboke.kkrepo.core.VerifiedBlobReader;
import com.github.klboke.kkrepo.persistence.jdbc.api.AssetDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.AssetDao.BlobStoreBlobStats;
import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao.MigrationItemCounts;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class BlobStoreMigrationWorker {
  private static final Logger log = LoggerFactory.getLogger(BlobStoreMigrationWorker.class);
  private static final int SWEEP_ENQUEUE_PAGE_SIZE = 500;

  private final BlobStoreMigrationDao migrationDao;
  private final AssetDao assetDao;
  private final BlobStoreMigrationService migrationService;
  private final BlobStoreMigrationProperties properties;
  private final TransactionTemplate transactions;
  private final ExecutorService executor;
  private final ScheduledExecutorService heartbeatExecutor;
  private final ConcurrentHashMap<Long, BandwidthLimiter> limiters = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Long, AtomicInteger> inflightByJob = new ConcurrentHashMap<>();
  private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
  private final String workerOwner;
  private final String appVersion;

  public BlobStoreMigrationWorker(
      BlobStoreMigrationDao migrationDao,
      AssetDao assetDao,
      BlobStoreMigrationService migrationService,
      BlobStoreMigrationProperties properties,
      PlatformTransactionManager transactionManager) {
    this.migrationDao = migrationDao;
    this.assetDao = assetDao;
    this.migrationService = migrationService;
    this.properties = properties;
    this.transactions = new TransactionTemplate(transactionManager);
    int poolSize = Math.max(2, properties.getMaxConcurrency());
    this.executor = Executors.newFixedThreadPool(poolSize, runnable -> {
      Thread thread = new Thread(runnable, "blob-migration-worker");
      thread.setDaemon(true);
      return thread;
    });
    this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
      Thread thread = new Thread(runnable, "blob-migration-heartbeat");
      thread.setDaemon(true);
      return thread;
    });
    this.workerOwner = migrationService.localNodeId() + ":" + UUID.randomUUID();
    String pkgVersion = BlobStoreMigrationWorker.class.getPackage().getImplementationVersion();
    this.appVersion = pkgVersion == null ? "dev" : pkgVersion;
  }

  @Scheduled(fixedDelayString = "${kkrepo.blob-migration.heartbeat-interval-ms:15000}")
  public void publishHeartbeat() {
    if (!properties.isEnabled() || shuttingDown.get()) {
      return;
    }
    try {
      migrationDao.upsertNodeHeartbeat(
          migrationService.localNodeId(),
          appVersion,
          "V81",
          migrationService.localProbeResults());
    } catch (RuntimeException e) {
      log.debug("Failed publishing blob-store migration node heartbeat", e);
    }
  }

  @Scheduled(fixedDelayString = "${kkrepo.blob-migration.poll-interval-ms:2000}")
  public void poll() {
    if (!properties.isEnabled() || shuttingDown.get()) {
      return;
    }
    List<BlobStoreMigrationJobRecord> active;
    try {
      active = migrationDao.listActiveJobs();
    } catch (RuntimeException e) {
      log.debug("Failed polling active blob-store migration jobs", e);
      return;
    }
    for (BlobStoreMigrationJobRecord job : active) {
      if (BlobStoreMigrationDao.STATUS_RUNNING.equals(job.status())) {
        driveRunningJob(job);
      }
    }
  }

  private void driveRunningJob(BlobStoreMigrationJobRecord job) {
    long jobId = job.id();
    BandwidthLimiter limiter = limiters.computeIfAbsent(jobId,
        ignored -> new BandwidthLimiter(job.bandwidthLimitBytesPerSec()));
    limiter.setBytesPerSecond(job.bandwidthLimitBytesPerSec());

    AtomicInteger inflight = inflightByJob.computeIfAbsent(jobId, ignored -> new AtomicInteger());
    int available = Math.max(0, Math.min(job.concurrency(), properties.getMaxConcurrency()) - inflight.get());
    if (available > 0) {
      int claimSize = Math.min(available, Math.max(1, properties.getBatchSize()));
      List<BlobStoreMigrationItemRecord> claimed = transactions.execute(status ->
          migrationDao.claimItemsForCopy(jobId, workerOwner, properties.getLeaseSeconds(), claimSize));
      if (claimed != null && !claimed.isEmpty()) {
        for (BlobStoreMigrationItemRecord item : claimed) {
          inflight.incrementAndGet();
          executor.submit(() -> runClaimedItem(jobId, item, limiter, inflight));
        }
        return;
      }
    }

    if (inflight.get() > 0) {
      return;
    }
    advanceSweepIfReady(job);
  }

  private void runClaimedItem(
      long jobId, BlobStoreMigrationItemRecord item, BandwidthLimiter limiter, AtomicInteger inflight) {
    int renewIntervalSec = Math.max(5, properties.getLeaseSeconds() / 3);
    ScheduledFuture<?> leaseTask = heartbeatExecutor.scheduleAtFixedRate(() -> {
      try {
        migrationDao.renewItemLease(item.id(), workerOwner, properties.getLeaseSeconds());
      } catch (RuntimeException e) {
        log.debug("Failed renewing migration item lease itemId={}", item.id(), e);
      }
    }, renewIntervalSec, renewIntervalSec, TimeUnit.SECONDS);

    try {
      BlobStoreMigrationJobRecord latest = migrationDao.findJobById(jobId).orElse(null);
      if (latest == null || !BlobStoreMigrationDao.STATUS_RUNNING.equals(latest.status())) {
        migrationDao.releaseItemClaim(item.id(), workerOwner);
        return;
      }
      migrationService.executeItemCopy(latest, item, workerOwner, limiter, () -> {
        if (shuttingDown.get()) {
          return true;
        }
        BlobStoreMigrationJobRecord current = migrationDao.findJobById(jobId).orElse(null);
        return current == null || !BlobStoreMigrationDao.STATUS_RUNNING.equals(current.status());
      });
    } finally {
      leaseTask.cancel(false);
      inflight.decrementAndGet();
      try {
        migrationDao.refreshJobCounters(jobId);
      } catch (RuntimeException e) {
        log.debug("Failed refreshing migration job counters jobId={}", jobId, e);
      }
    }
  }

  private void advanceSweepIfReady(BlobStoreMigrationJobRecord job) {
    long jobId = job.id();
    migrationDao.refreshJobCounters(jobId);
    MigrationItemCounts counts = migrationDao.countItems(jobId);
    if (counts.pendingBlobs() > 0 || counts.copyingBlobs() > 0) {
      return;
    }
    if (counts.failedBlobs() > 0) {
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_FAILED, job.phase(),
          counts.failedBlobs() + " blob(s) failed; retry failed items to continue");
      migrationService.recordSystemAudit("blob_migration.failed", jobId, "FAILURE", Map.of(
          "jobId", jobId, "failedBlobs", counts.failedBlobs()));
      return;
    }
    if (!BlobStoreMigrationDao.PHASE_SWEEPING.equals(job.phase())) {
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_RUNNING,
          BlobStoreMigrationDao.PHASE_SWEEPING, null);
    }

    int newlyEnqueued = migrationDao.enqueueLiveBlobs(
        jobId, job.sourceBlobStoreId(), job.targetBlobStoreId(), SWEEP_ENQUEUE_PAGE_SIZE);
    if (newlyEnqueued > 0) {
      migrationDao.refreshJobCounters(jobId);
      return;
    }

    Instant dbNow = migrationDao.currentDbTime();
    Instant graceEnd = job.switchedAt() == null
        ? dbNow
        : job.switchedAt().plusSeconds(Math.max(0, properties.getSweepGraceSeconds()));
    if (dbNow.isBefore(graceEnd)) {
      log.debug("Migration job {} waiting {}s for replica cutover sweep grace",
          jobId, Duration.between(dbNow, graceEnd).toSeconds());
      return;
    }

    BlobStoreBlobStats remaining = assetDao.summarizeBlobsByStore(
        job.sourceBlobStoreId(), VerifiedBlobReader.MAX_BYTES);
    long activeUploads = migrationDao.countActiveUploadSessionsForStore(job.sourceBlobStoreId());
    if (remaining.liveBlobs() > 0 || activeUploads > 0) {
      log.debug("Migration job {} waiting for sweep drain: remainingLive={}, activeUploads={}",
          jobId, remaining.liveBlobs(), activeUploads);
      return;
    }

    try {
      migrationService.verify(jobId, job.verifySamplePercent(), null);
    } catch (RuntimeException e) {
      log.warn("Automatic verification failed for migration job {}", jobId, e);
      migrationDao.updateJobState(jobId, BlobStoreMigrationDao.STATUS_FAILED,
          BlobStoreMigrationDao.PHASE_VERIFYING, e.getMessage());
      migrationService.recordSystemAudit("blob_migration.verify_error", jobId, "FAILURE", Map.of(
          "jobId", jobId, "error", String.valueOf(e.getMessage())));
    }
  }

  @PreDestroy
  public void shutdown() {
    shuttingDown.set(true);
    executor.shutdown();
    heartbeatExecutor.shutdown();
    try {
      if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
      if (!heartbeatExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
        heartbeatExecutor.shutdownNow();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
      heartbeatExecutor.shutdownNow();
    }
  }
}
