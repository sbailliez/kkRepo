package com.github.klboke.kkrepo.server.blobmigration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.klboke.kkrepo.core.BlobObjectMetadata;
import com.github.klboke.kkrepo.core.BlobReference;
import com.github.klboke.kkrepo.core.BlobStorage;
import com.github.klboke.kkrepo.core.VerifiedBlobDigests;
import com.github.klboke.kkrepo.core.VerifiedBlobReader;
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
import com.github.klboke.kkrepo.persistence.jdbc.api.model.AssetBlobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreRecord;
import com.github.klboke.kkrepo.server.blob.BlobReferenceCodec;
import com.github.klboke.kkrepo.server.cache.AssetMetadataCache;
import com.github.klboke.kkrepo.server.cache.VersionWatermark;
import com.github.klboke.kkrepo.server.catalog.RepositoryCatalogCache;
import com.github.klboke.kkrepo.server.runtime.BlobStorageRegistry;
import com.github.klboke.kkrepo.server.runtime.RepositoryRuntimeRegistry;
import com.github.klboke.kkrepo.storage.file.FileBlobStorage;
import com.github.klboke.kkrepo.storage.file.FileBlobStoreConfig;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.web.server.ResponseStatusException;

class BlobStoreMigrationServiceTest {
  @TempDir
  Path tempDir;

  private Fixture newFixture() {
    BlobStoreMigrationDao migrationDao = mock(BlobStoreMigrationDao.class);
    BlobStoreDao blobStoreDao = mock(BlobStoreDao.class);
    AssetDao assetDao = mock(AssetDao.class);
    BlobReferenceDao blobReferenceDao = mock(BlobReferenceDao.class);
    RepositoryDao repositoryDao = mock(RepositoryDao.class);
    BlobStorageRegistry blobStorageRegistry = mock(BlobStorageRegistry.class);
    AssetMetadataCache assetMetadataCache = mock(AssetMetadataCache.class);
    RepositoryRuntimeRegistry runtimeRegistry = mock(RepositoryRuntimeRegistry.class);
    RepositoryCatalogCache catalogCache = mock(RepositoryCatalogCache.class);
    DownloadOffloadSettingsDao offloadDao = mock(DownloadOffloadSettingsDao.class);
    VersionWatermark watermark = mock(VersionWatermark.class);
    SecurityAuditDao auditDao = mock(SecurityAuditDao.class);
    PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
    when(txManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));

    BlobStoreMigrationProperties props = new BlobStoreMigrationProperties();
    props.setCleanupMinAgeSeconds(604800L);

    FileBlobStorage fileStorage = new FileBlobStorage(
        new FileBlobStoreConfig(1L, "local-files", "local-files", tempDir.resolve("files")));
    InMemoryS3Storage s3Storage = new InMemoryS3Storage("target-bucket");

    BlobStoreRecord sourceStore = new BlobStoreRecord(
        1L, "local-files", "file", null, null, null, "", Map.of("path", tempDir.resolve("files").toString()));
    BlobStoreRecord targetStore = new BlobStoreRecord(
        2L, "target-s3", "s3", "http://127.0.0.1:9000", "us-east-1", "target-bucket", "", Map.of("engine", "aws-s3"));

    when(blobStoreDao.findById(1L)).thenReturn(Optional.of(sourceStore));
    when(blobStoreDao.findById(2L)).thenReturn(Optional.of(targetStore));
    when(blobStoreDao.lockById(1L)).thenReturn(Optional.of(sourceStore));
    when(blobStoreDao.lockById(2L)).thenReturn(Optional.of(targetStore));
    when(blobStorageRegistry.forBlobStoreId(1L)).thenReturn(fileStorage);
    when(blobStorageRegistry.forBlobStoreId(2L)).thenReturn(s3Storage);
    when(migrationDao.currentDbTime()).thenReturn(Instant.parse("2026-12-25T12:00:00Z"));
    when(offloadDao.read()).thenReturn(
        new DownloadOffloadSettingsDao.Settings(0, false, "nginx", "X-Accel", "internal-uri", List.of()));

    BlobStoreMigrationService service = new BlobStoreMigrationService(
        migrationDao, blobStoreDao, assetDao, blobReferenceDao, repositoryDao, blobStorageRegistry,
        assetMetadataCache, runtimeRegistry, catalogCache, offloadDao, watermark, auditDao, txManager, props);
    return new Fixture(service, migrationDao, blobStoreDao, assetDao, blobReferenceDao, repositoryDao,
        assetMetadataCache, runtimeRegistry, catalogCache, offloadDao, watermark, auditDao, fileStorage, s3Storage, props);
  }

  @Test
  void preflightReportsMissingFileMissingSha256AndDownloadOffloadWarning() {
    Fixture f = newFixture();
    byte[] goodBytes = "hello world".getBytes(StandardCharsets.UTF_8);
    String goodSha = sha256(goodBytes);
    BlobReference goodRef = f.fileStorage.put("maven", "a/b.jar", new ByteArrayInputStream(goodBytes), goodBytes.length, goodSha);

    AssetBlobRecord missingSha = blob(10L, 1L, goodRef, null, goodBytes.length);
    AssetBlobRecord missingFile = blob(11L, 1L,
        new BlobReference("local-files", "repositories/maven/blobs/v2/aa/bb/missing", "a".repeat(64), 12), "a".repeat(64), 12);

    when(f.assetDao.summarizeBlobsByStore(eq(1L), anyLong()))
        .thenReturn(new BlobStoreBlobStats(2, goodBytes.length + 12, 1, 1, 0, 1));
    when(f.assetDao.listLiveBlobsPageByStore(eq(1L), eq(0L), anyInt()))
        .thenReturn(List.of(missingSha, missingFile));
    when(f.repositoryDao.findNamesUsingBlobStore(1L)).thenReturn(List.of("maven-hosted"));
    when(f.offloadDao.read()).thenReturn(
        new DownloadOffloadSettingsDao.Settings(3, true, "nginx", "X-Accel", "internal-uri", List.of(1L)));
    when(f.migrationDao.listActiveNodes(anyInt())).thenReturn(List.of());
    when(f.migrationDao.listActiveQuartzSchedulers()).thenReturn(List.of("node-a"));

    var report = f.service.preflight(new BlobStoreMigrationService.PreflightRequest(1L, 2L, false));

    assertFalse(report.ready());
    assertEquals(1, report.missingFiles());
    assertEquals(1, report.missingSha256Blobs());
    assertEquals(1, report.nonAssetBlobs());
    assertTrue(report.downloadOffloadConfigured());
    assertTrue(report.warnings().stream().anyMatch(w -> w.contains("download_offload_settings")));
    assertTrue(report.warnings().stream().anyMatch(w -> w.contains("Quartz")));

    // Re-run with backfill enabled: missingSha256 becomes warning, missingFile stays blocker.
    var withBackfill = f.service.preflight(new BlobStoreMigrationService.PreflightRequest(1L, 2L, true));
    assertFalse(withBackfill.ready());
    assertTrue(withBackfill.warnings().stream().anyMatch(w -> w.contains("backfilled")));
  }

  @Test
  void startSwitchesRepositoriesPrunesOffloadAndBroadcastsRefresh() {
    Fixture f = newFixture();
    when(f.assetDao.summarizeBlobsByStore(eq(1L), anyLong()))
        .thenReturn(new BlobStoreBlobStats(5, 500, 0, 0, 0, 0));
    when(f.migrationDao.insertJob(any())).thenReturn(99L);
    when(f.repositoryDao.switchBlobStore(1L, 2L)).thenReturn(List.of(100L, 101L));
    when(f.offloadDao.read()).thenReturn(
        new DownloadOffloadSettingsDao.Settings(4, true, "nginx", "X-Accel", "internal-uri", List.of(1L, 9L)));
    when(f.offloadDao.replace(any())).thenReturn(true);
    when(f.migrationDao.findJobById(99L)).thenReturn(Optional.of(job(99L, BlobStoreMigrationDao.STATUS_RUNNING,
        BlobStoreMigrationDao.PHASE_COPYING, List.of(100L, 101L), false, null)));

    var created = f.service.start(new BlobStoreMigrationService.StartRequest(1L, 2L, 8, 1024L, false, 100), "admin");

    assertEquals(99L, created.id());
    verify(f.migrationDao).acquireStoreLocks(99L, 1L, 2L);
    verify(f.repositoryDao).switchBlobStore(1L, 2L);
    verify(f.migrationDao).markJobSwitched(99L, List.of(100L, 101L));
    verify(f.offloadDao).replace(new DownloadOffloadSettingsDao.Settings(
        4, true, "nginx", "X-Accel", "internal-uri", List.of(9L)));
    verify(f.watermark).bump(BlobStoreMigrationService.DOWNLOAD_OFFLOAD_VERSION);
    verify(f.migrationDao).enqueueLiveBlobs(eq(99L), eq(1L), eq(2L), anyInt());
    verify(f.catalogCache).broadcastRefreshAfterCommit();
    verify(f.runtimeRegistry).invalidateAll();
    verify(f.auditDao).insert(any());
  }

  @Test
  void executeItemCopyRetainsReferenceRelocatesInPlaceEvictsCachesAndReclaimsPriorAttempt() {
    Fixture f = newFixture();
    byte[] data = "artifact-payload-bytes".getBytes(StandardCharsets.UTF_8);
    String sha = sha256(data);
    BlobReference srcRef = f.fileStorage.put("maven", "g/a/1.jar", new ByteArrayInputStream(data), data.length, sha);
    AssetBlobRecord srcBlob = blob(42L, 1L, srcRef, sha, data.length);
    String prevTargetKey = "repositories/migration-7/blobs/v2/stale/attempt";
    BlobStoreMigrationItemRecord item = new BlobStoreMigrationItemRecord(
        500L, 7L, 42L, 1L, BlobReferenceCodec.format(srcRef), srcRef.objectKey(),
        PersistenceHashes.objectKeyHash(srcRef.objectKey()),
        2L, "blob://target-bucket/" + prevTargetKey, prevTargetKey,
        PersistenceHashes.objectKeyHash(prevTargetKey), "stale-mp-id",
        sha, data.length, BlobStoreMigrationDao.ITEM_COPYING, 2, "w1", Instant.now().plusSeconds(300),
        null, null, null, null, null, null);
    f.s3Storage.objects.put(prevTargetKey, new byte[]{1, 2, 3});

    when(f.blobReferenceDao.retain(BlobStoreMigrationService.OWNER_TYPE, 7L, 42L)).thenReturn(true);
    when(f.assetDao.lockLiveBlobById(42L)).thenReturn(Optional.of(srcBlob));
    when(f.assetDao.relocateLiveBlob(eq(42L), eq(1L), any(), eq(2L), anyString(), any(), anyString(), any(), any()))
        .thenReturn(true);
    when(f.assetDao.findRepositoryIdsReferencingBlob(42L)).thenReturn(List.of(100L, 200L));

    f.service.executeItemCopy(
        job(7L, BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING, List.of(100L), false, null),
        item, "w1", new BandwidthLimiter(0), () -> false);

    assertFalse(f.s3Storage.objects.containsKey(prevTargetKey), "Orphan from prior attempt must be discarded");
    assertEquals(1, f.s3Storage.objects.size(), "Target S3 object must be uploaded");
    assertTrue(f.fileStorage.exists(srcRef), "Source file must stay intact until cleanup");
    verify(f.blobReferenceDao).retain(BlobStoreMigrationService.OWNER_TYPE, 7L, 42L);
    verify(f.blobReferenceDao).release(BlobStoreMigrationService.OWNER_TYPE, 7L, 42L);
    verify(f.migrationDao).recordItemTargetAttempt(eq(500L), eq("w1"), anyString(), anyString(), any());
    verify(f.migrationDao).markItemCopied(500L, "w1", null);
    verify(f.assetMetadataCache).evictRepository(100L);
    verify(f.assetMetadataCache).evictRepository(200L);
  }

  @Test
  void executeItemCopyBackfillsMissingSha256AndCleansTargetOnConcurrentDelete() {
    Fixture f = newFixture();
    byte[] data = "legacy-no-sha256".getBytes(StandardCharsets.UTF_8);
    String expectedSha = sha256(data);
    BlobReference srcRef = f.fileStorage.put("raw", "old.bin", new ByteArrayInputStream(data), data.length, expectedSha);
    AssetBlobRecord srcBlob = blob(43L, 1L, srcRef, null, data.length);
    BlobStoreMigrationItemRecord item = new BlobStoreMigrationItemRecord(
        501L, 8L, 43L, 1L, BlobReferenceCodec.format(srcRef), srcRef.objectKey(),
        PersistenceHashes.objectKeyHash(srcRef.objectKey()),
        2L, null, null, null, null,
        null, data.length, BlobStoreMigrationDao.ITEM_COPYING, 1, "w1", Instant.now().plusSeconds(300),
        null, null, null, null, null, null);

    when(f.blobReferenceDao.retain(BlobStoreMigrationService.OWNER_TYPE, 8L, 43L)).thenReturn(true);
    when(f.assetDao.lockLiveBlobById(43L)).thenReturn(Optional.of(srcBlob));
    // Simulate concurrent delete/modification during copy.
    when(f.assetDao.relocateLiveBlob(eq(43L), eq(1L), any(), eq(2L), anyString(), any(), anyString(), any(), eq(expectedSha)))
        .thenReturn(false);

    f.service.executeItemCopy(
        job(8L, BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING, List.of(100L), true, null),
        item, "w1", new BandwidthLimiter(0), () -> false);

    assertTrue(f.s3Storage.objects.isEmpty(), "Unused target object must be deleted when relocate returns false");
    verify(f.migrationDao).markItemSkipped(eq(501L), eq("w1"), anyString());
    verify(f.blobReferenceDao).release(BlobStoreMigrationService.OWNER_TYPE, 8L, 43L);
  }

  @Test
  void executeItemCopyReleasesClaimWithoutFailingWhenPaused() {
    Fixture f = newFixture();
    byte[] data = "pause-me".getBytes(StandardCharsets.UTF_8);
    String sha = sha256(data);
    BlobReference srcRef = f.fileStorage.put("raw", "pause.bin", new ByteArrayInputStream(data), data.length, sha);
    AssetBlobRecord srcBlob = blob(44L, 1L, srcRef, sha, data.length);
    BlobStoreMigrationItemRecord item = new BlobStoreMigrationItemRecord(
        502L, 9L, 44L, 1L, BlobReferenceCodec.format(srcRef), srcRef.objectKey(),
        PersistenceHashes.objectKeyHash(srcRef.objectKey()),
        2L, null, null, null, null,
        sha, data.length, BlobStoreMigrationDao.ITEM_COPYING, 1, "w1", Instant.now().plusSeconds(300),
        null, null, null, null, null, null);
    when(f.blobReferenceDao.retain(BlobStoreMigrationService.OWNER_TYPE, 9L, 44L)).thenReturn(true);
    when(f.assetDao.lockLiveBlobById(44L)).thenReturn(Optional.of(srcBlob));

    f.service.executeItemCopy(
        job(9L, BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING, List.of(100L), false, null),
        item, "w1", new BandwidthLimiter(0), () -> true);

    verify(f.migrationDao).releaseItemClaim(502L, "w1");
    verify(f.migrationDao, never()).markItemFailed(anyLong(), anyString(), anyString());
    verify(f.blobReferenceDao).release(BlobStoreMigrationService.OWNER_TYPE, 9L, 44L);
  }

  @Test
  void verifyFailsWhenTargetObjectIsTamperedAndSucceedsWhenValid() {
    Fixture f = newFixture();
    byte[] data = "good-data".getBytes(StandardCharsets.UTF_8);
    String sha = sha256(data);
    String targetKey = "repositories/migration-10/blobs/v2/good";
    BlobStoreMigrationItemRecord item = new BlobStoreMigrationItemRecord(
        600L, 10L, 50L, 1L, "blob://local-files/old", "old", PersistenceHashes.objectKeyHash("old"),
        2L, "blob://target-bucket/" + targetKey, targetKey, PersistenceHashes.objectKeyHash(targetKey), null,
        sha, data.length, BlobStoreMigrationDao.ITEM_COPIED, 1, null, null, null, Instant.now(), null, null, null, null);

    when(f.migrationDao.lockJobById(10L)).thenReturn(Optional.of(
        job(10L, BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_SWEEPING, List.of(100L), false, null)));
    when(f.migrationDao.findJobById(10L)).thenReturn(Optional.of(
        job(10L, BlobStoreMigrationDao.STATUS_COMPLETED, BlobStoreMigrationDao.PHASE_COMPLETED, List.of(100L), false, Instant.now())));
    when(f.migrationDao.listItemsForVerificationPage(eq(10L), eq(0L), anyInt())).thenReturn(List.of(item));
    when(f.migrationDao.countItems(10L)).thenReturn(new MigrationItemCounts(1, data.length, 0, 0, 0, data.length, 1, 0, 0, 0, 0, 0));
    when(f.assetDao.summarizeBlobsByStore(eq(1L), anyLong())).thenReturn(new BlobStoreBlobStats(0, 0, 0, 0, 0, 0));
    when(f.migrationDao.countActiveUploadSessionsForStore(1L)).thenReturn(0L);

    // Tampered target bytes -> fails verification.
    f.s3Storage.objects.put(targetKey, "corrupted".getBytes(StandardCharsets.UTF_8));
    f.service.verify(10L, 100, "admin");
    verify(f.migrationDao).markItemVerificationFailed(eq(600L), anyString());
    verify(f.migrationDao, never()).markJobCompleted(eq(10L), any());

    // Restored valid bytes -> completes job.
    f.s3Storage.objects.put(targetKey, data);
    f.service.verify(10L, 100, "admin");
    verify(f.migrationDao).markItemVerified(600L);
    verify(f.migrationDao).markJobCompleted(eq(10L), any());
  }

  @Test
  void rollbackRevertsBeforeCleanupAndRefusesAfterCleanup() {
    Fixture f = newFixture();
    byte[] data = "rollback-blob".getBytes(StandardCharsets.UTF_8);
    String sha = sha256(data);
    BlobReference srcRef = f.fileStorage.put("maven", "r.jar", new ByteArrayInputStream(data), data.length, sha);
    String targetKey = "repositories/migration-11/blobs/v2/r";
    BlobStoreMigrationItemRecord item = new BlobStoreMigrationItemRecord(
        700L, 11L, 60L, 1L, BlobReferenceCodec.format(srcRef), srcRef.objectKey(),
        PersistenceHashes.objectKeyHash(srcRef.objectKey()),
        2L, "blob://target-bucket/" + targetKey, targetKey, PersistenceHashes.objectKeyHash(targetKey), null,
        sha, data.length, BlobStoreMigrationDao.ITEM_COPIED, 1, null, null, null, Instant.now(), null, null, null, null);

    when(f.migrationDao.lockJobById(11L)).thenReturn(Optional.of(
        job(11L, BlobStoreMigrationDao.STATUS_COMPLETED, BlobStoreMigrationDao.PHASE_COMPLETED, List.of(100L), false, Instant.now())));
    when(f.migrationDao.findJobById(11L)).thenReturn(Optional.of(
        job(11L, BlobStoreMigrationDao.STATUS_ROLLED_BACK, BlobStoreMigrationDao.PHASE_ROLLBACK, List.of(100L), false, Instant.now())));
    when(f.migrationDao.listCopiedItemsPage(eq(11L), eq(0L), anyInt())).thenReturn(List.of(item));
    when(f.assetDao.relocateLiveBlob(eq(60L), eq(2L), any(), eq(1L), anyString(), any(), anyString(), any(), eq(null)))
        .thenReturn(true);
    when(f.assetDao.findRepositoryIdsReferencingBlob(60L)).thenReturn(List.of(100L));
    when(f.assetDao.summarizeBlobsByStore(eq(2L), anyLong())).thenReturn(new BlobStoreBlobStats(2, 50, 0, 0, 0, 0));

    f.service.rollback(11L, "admin");
    verify(f.repositoryDao).switchBlobStoreForIds(List.of(100L), 2L, 1L);
    verify(f.migrationDao).markItemRolledBack(700L);
    verify(f.migrationDao).releaseStoreLocks(11L);
    verify(f.assetMetadataCache).evictRepository(100L);

    when(f.migrationDao.lockJobById(12L)).thenReturn(Optional.of(
        job(12L, BlobStoreMigrationDao.STATUS_CLEANED_UP, BlobStoreMigrationDao.PHASE_CLEANUP, List.of(100L), false, Instant.now())));
    ResponseStatusException conflict = assertThrows(ResponseStatusException.class, () -> f.service.rollback(12L, "admin"));
    assertEquals(HttpStatus.CONFLICT, conflict.getStatusCode());
  }

  @Test
  void cleanupEnforcesCooldownVerifiesTargetAndDeletesSourceOnlyWhenUnreferenced() {
    Fixture f = newFixture();
    byte[] data = "cleanup-blob".getBytes(StandardCharsets.UTF_8);
    String sha = sha256(data);
    BlobReference srcRef = f.fileStorage.put("maven", "c.jar", new ByteArrayInputStream(data), data.length, sha);
    String targetKey = "repositories/migration-13/blobs/v2/c";
    f.s3Storage.objects.put(targetKey, data);
    BlobStoreMigrationItemRecord item = new BlobStoreMigrationItemRecord(
        800L, 13L, 70L, 1L, BlobReferenceCodec.format(srcRef), srcRef.objectKey(),
        PersistenceHashes.objectKeyHash(srcRef.objectKey()),
        2L, "blob://target-bucket/" + targetKey, targetKey, PersistenceHashes.objectKeyHash(targetKey), null,
        sha, data.length, BlobStoreMigrationDao.ITEM_VERIFIED, 1, null, null, null, Instant.now(), Instant.now(), null, null, null);

    // Too early (only 1 hour elapsed, default cooldown is 7 days).
    Instant dbNow = Instant.parse("2026-12-25T12:00:00Z");
    when(f.migrationDao.currentDbTime()).thenReturn(dbNow);
    when(f.migrationDao.lockJobById(13L)).thenReturn(Optional.of(
        job(13L, BlobStoreMigrationDao.STATUS_COMPLETED, BlobStoreMigrationDao.PHASE_COMPLETED,
            List.of(100L), false, dbNow.minusSeconds(3600))));
    ResponseStatusException tooEarly = assertThrows(ResponseStatusException.class, () -> f.service.cleanup(13L, "admin"));
    assertEquals(HttpStatus.CONFLICT, tooEarly.getStatusCode());
    assertTrue(f.fileStorage.exists(srcRef));

    // Past cooldown: deletes source only after target stat check passes.
    when(f.migrationDao.lockJobById(13L)).thenReturn(Optional.of(
        job(13L, BlobStoreMigrationDao.STATUS_COMPLETED, BlobStoreMigrationDao.PHASE_COMPLETED,
            List.of(100L), false, dbNow.minusSeconds(604801))));
    when(f.migrationDao.findJobById(13L)).thenReturn(Optional.of(
        job(13L, BlobStoreMigrationDao.STATUS_CLEANED_UP, BlobStoreMigrationDao.PHASE_CLEANUP,
            List.of(100L), false, dbNow.minusSeconds(604801))));
    when(f.migrationDao.listItemsPendingCleanupPage(eq(13L), eq(0L), anyInt())).thenReturn(List.of(item));
    when(f.assetDao.hasAnyBlobForObjectKeyHash(eq(1L), any())).thenReturn(false);

    f.service.cleanup(13L, "admin");
    assertFalse(f.fileStorage.exists(srcRef));
    verify(f.migrationDao).markItemCleanedUp(800L);
    verify(f.migrationDao).markJobCleanedUp(eq(13L), any());
    verify(f.migrationDao).releaseStoreLocks(13L);
  }

  private static BlobStoreMigrationJobRecord job(
      long id, String status, String phase, List<Long> switched, boolean backfillSha256, Instant completedAt) {
    return new BlobStoreMigrationJobRecord(
        id, 1L, "local-files", 2L, "target-s3", status, phase, 4, 0L, backfillSha256, 100,
        1, 10, 0, 0, 0, 0, 0, 0, 0,
        Instant.parse("2026-12-20T00:00:00Z"), completedAt, null, null,
        "admin", null, Map.of(), Map.of(), switched, null, null);
  }

  private static AssetBlobRecord blob(long id, long storeId, BlobReference ref, String sha256, long size) {
    String blobRef = BlobReferenceCodec.format(ref);
    return new AssetBlobRecord(
        id, storeId, blobRef, PersistenceHashes.blobRefHash(blobRef),
        ref.objectKey(), PersistenceHashes.objectKeyHash(ref.objectKey()),
        null, sha256, null, size, "application/octet-stream",
        "admin", "127.0.0.1", Instant.now(), Instant.now(), Map.of());
  }

  private static String sha256(byte[] bytes) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private record Fixture(
      BlobStoreMigrationService service,
      BlobStoreMigrationDao migrationDao,
      BlobStoreDao blobStoreDao,
      AssetDao assetDao,
      BlobReferenceDao blobReferenceDao,
      RepositoryDao repositoryDao,
      AssetMetadataCache assetMetadataCache,
      RepositoryRuntimeRegistry runtimeRegistry,
      RepositoryCatalogCache catalogCache,
      DownloadOffloadSettingsDao offloadDao,
      VersionWatermark watermark,
      SecurityAuditDao auditDao,
      FileBlobStorage fileStorage,
      InMemoryS3Storage s3Storage,
      BlobStoreMigrationProperties props) {}

  static final class InMemoryS3Storage implements BlobStorage {
    final String bucket;
    final ConcurrentHashMap<String, byte[]> objects = new ConcurrentHashMap<>();

    InMemoryS3Storage(String bucket) {
      this.bucket = bucket;
    }

    @Override
    public BlobReference prepareVerifiedUpload(String repository, String sha256, long size) {
      return new BlobReference(bucket, "repositories/" + repository + "/blobs/v2/" + java.util.UUID.randomUUID(), sha256, size);
    }

    @Override
    public VerifiedBlobDigests uploadVerified(BlobReference target, InputStream content, Consumer<String> multipartStarted) {
      VerifiedBlobReader reader = new VerifiedBlobReader(target, content);
      java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
      byte[] next;
      while ((next = reader.nextPart()).length > 0) {
        out.writeBytes(next);
      }
      VerifiedBlobDigests digests = reader.finish();
      multipartStarted.accept("mp-" + target.objectKey());
      objects.put(target.objectKey(), out.toByteArray());
      return digests;
    }

    @Override
    public void discardVerifiedUpload(BlobReference target, String multipartId) {
      objects.remove(target.objectKey());
    }

    @Override
    public BlobReference put(String repository, String logicalPath, InputStream content, long size, String sha256) {
      try {
        String key = "repositories/" + repository + "/" + logicalPath;
        objects.put(key, content.readAllBytes());
        return new BlobReference(bucket, key, sha256, size);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public Optional<InputStream> get(BlobReference reference) {
      byte[] data = objects.get(reference.objectKey());
      return data == null ? Optional.empty() : Optional.of(new ByteArrayInputStream(data));
    }

    @Override
    public boolean exists(BlobReference reference) {
      return objects.containsKey(reference.objectKey());
    }

    @Override
    public Optional<BlobObjectMetadata> stat(BlobReference reference) {
      byte[] data = objects.get(reference.objectKey());
      return data == null ? Optional.empty() : Optional.of(new BlobObjectMetadata(
          new BlobReference(reference.bucket(), reference.objectKey(), reference.sha256(), data.length),
          null, "application/octet-stream", Instant.now()));
    }

    @Override
    public void delete(BlobReference reference) {
      objects.remove(reference.objectKey());
    }
  }
}
