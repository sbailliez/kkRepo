package com.github.klboke.kkrepo.persistence.mysql.dao;

import static com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreDao.DeleteResult.DELETED;
import static com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreDao.DeleteResult.MIGRATION_IN_PROGRESS;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.PersistenceHashes;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.AssetBlobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.persistence.mysql.support.MySqlIntegrationTestSupport;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

class BlobStoreMigrationDaoMySqlIntegrationTest extends MySqlIntegrationTestSupport {
  @Test
  void exercisesMigrationLocksEnqueueClaimRelocateHeartbeatAndDeletionGuards() {
    long source = insertBlobStore("mig-file-src");
    long target = insertBlobStore("mig-s3-dst");
    long repoId = insertRepoOnStore("mig-repo", source);
    AssetBlobRecord live = insertBlob(source, "blob://mig-file-src/k1", "k1", "a".repeat(64), 100L, false);
    insertBlob(source, "blob://mig-file-src/k2", "k2", "b".repeat(64), 200L, true);

    BlobStoreMigrationDao dao = stores().blobStoreMigrations();
    long jobId = dao.insertJob(new BlobStoreMigrationJobRecord(
        null, source, "mig-file-src", target, "mig-s3-dst",
        BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING,
        4, 0L, false, 100, 1, 100, 0, 0, 0, 0, 0, 0, 0,
        null, null, null, null, "admin", null, Map.of(), Map.of(), List.of(), null, null));

    inTransaction(() -> {
      dao.acquireStoreLocks(jobId, source, target);
      return null;
    });
    assertTrue(dao.isStoreLocked(source));
    assertTrue(dao.isStoreLocked(target));
    assertThrows(DataIntegrityViolationException.class, () -> inTransaction(() -> {
      dao.acquireStoreLocks(jobId, source, target);
      return null;
    }));
    assertEquals(MIGRATION_IN_PROGRESS, inTransaction(() -> stores().blobStores().deleteEmptyById(target)));

    List<Long> switched = inTransaction(() -> stores().repositories().switchBlobStore(source, target));
    assertEquals(List.of(repoId), switched);
    dao.markJobSwitched(jobId, switched);
    assertEquals(target, stores().repositories().findById(repoId).orElseThrow().blobStoreId());

    assertEquals(1, dao.enqueueLiveBlobs(jobId, source, target, 10));
    assertEquals(0, dao.enqueueLiveBlobs(jobId, source, target, 10));

    var claimed = inTransaction(() -> dao.claimItemsForCopy(jobId, "worker-1", 300, 10));
    assertEquals(1, claimed.size());
    assertEquals(live.id(), claimed.getFirst().assetBlobId());
    assertTrue(inTransaction(() -> dao.claimItemsForCopy(jobId, "worker-2", 300, 10)).isEmpty());

    String newRef = "blob://bucket/new-k1";
    byte[] newRefHash = PersistenceHashes.blobRefHash(newRef);
    byte[] newKeyHash = PersistenceHashes.objectKeyHash("new-k1");
    assertTrue(inTransaction(() -> stores().assets().relocateLiveBlob(
        live.id(), source, live.objectKeyHash(), target, newRef, newRefHash, "new-k1", newKeyHash, null)));
    dao.markItemCopied(claimed.getFirst().id(), "worker-1", null);
    dao.refreshJobCounters(jobId);

    var counts = dao.countItems(jobId);
    assertEquals(1, counts.totalBlobs());
    assertEquals(1, counts.copiedBlobs());
    assertFalse(stores().assets().hasAnyBlobForObjectKeyHash(source, live.objectKeyHash()));

    dao.upsertNodeHeartbeat("node-mysql-1", "1.8.1", "V81", Map.of(String.valueOf(target), Map.of("ok", true)));
    dao.upsertNodeHeartbeat("node-mysql-1", "1.8.1", "V81", Map.of(String.valueOf(target), Map.of("ok", true)));
    assertEquals(1, dao.listActiveNodes(60).size());

    // Active upload session check filters out terminal gitlfs and completed docker sessions.
    String sessionUuid = UUID.randomUUID().toString();
    jdbc().update("""
        INSERT INTO docker_upload_session
          (uuid, repository_id, image_name, image_name_hash, status, next_offset, expires_at, attributes_json)
        VALUES (?, ?, 'img', ?, 'STARTED', 0, CURRENT_TIMESTAMP(3) + INTERVAL 1 HOUR, JSON_OBJECT())
        """, sessionUuid, repoId, PersistenceHashes.sha256("img"));
    stores().dockerUploads().appendChunk(sessionUuid, source, 0, 0, 2, "blob://mig-file-src/c0", "c0", "c".repeat(64), 3, 3);
    assertEquals(1L, dao.countActiveUploadSessionsForStore(source));
    jdbc().update("UPDATE docker_upload_session SET status = 'COMPLETED' WHERE uuid = ?", sessionUuid);
    assertEquals(0L, dao.countActiveUploadSessionsForStore(source));

    // Release locks and confirm unlocked empty target store can be deleted only after removing repo.
    dao.releaseStoreLocks(jobId);
    assertFalse(dao.isStoreLocked(source));
    long empty = insertBlobStore("mig-empty");
    assertEquals(DELETED, inTransaction(() -> stores().blobStores().deleteEmptyById(empty)));
  }

  @Test
  void concurrentWorkersClaimDistinctItemsWithSkipLocked() throws Exception {
    long source = insertBlobStore("mig-skip-src");
    long target = insertBlobStore("mig-skip-dst");
    insertBlob(source, "blob://mig-skip-src/k1", "k1", "a".repeat(64), 100L, false);
    insertBlob(source, "blob://mig-skip-src/k2", "k2", "b".repeat(64), 200L, false);
    BlobStoreMigrationDao dao = stores().blobStoreMigrations();
    long jobId = insertRunningJob(dao, source, target);
    assertEquals(2, dao.enqueueLiveBlobs(jobId, source, target, 10));

    var executor = Executors.newFixedThreadPool(2);
    try {
      CountDownLatch worker1Claimed = new CountDownLatch(1);
      CountDownLatch releaseWorker1 = new CountDownLatch(1);
      Future<List<Long>> f1 = executor.submit(() -> inTransaction(() -> {
        var claimed = dao.claimItemsForCopy(jobId, "worker-1", 300, 1);
        worker1Claimed.countDown();
        try {
          assertTrue(releaseWorker1.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(e);
        }
        return claimed.stream().map(item -> item.id()).toList();
      }));
      assertTrue(worker1Claimed.await(5, TimeUnit.SECONDS));
      Future<List<Long>> f2 = executor.submit(() -> inTransaction(() ->
          dao.claimItemsForCopy(jobId, "worker-2", 300, 1).stream().map(item -> item.id()).toList()));

      List<Long> worker2Ids = f2.get(5, TimeUnit.SECONDS);
      releaseWorker1.countDown();
      List<Long> worker1Ids = f1.get(5, TimeUnit.SECONDS);

      assertEquals(1, worker1Ids.size());
      assertEquals(1, worker2Ids.size());
      assertEquals(2, Set.of(worker1Ids.getFirst(), worker2Ids.getFirst()).size());
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void leaseExpiryReclaimFencesStaleOwner() {
    long source = insertBlobStore("mig-lease-src");
    long target = insertBlobStore("mig-lease-dst");
    insertBlob(source, "blob://mig-lease-src/k1", "k1", "a".repeat(64), 100L, false);
    BlobStoreMigrationDao dao = stores().blobStoreMigrations();
    long jobId = insertRunningJob(dao, source, target);
    assertEquals(1, dao.enqueueLiveBlobs(jobId, source, target, 10));

    var first = inTransaction(() -> dao.claimItemsForCopy(jobId, "worker-1", 300, 1));
    assertEquals(1, first.size());
    long itemId = first.getFirst().id();

    // Expire by 1 full day so test is immune to server/session timezone differences (F09).
    jdbc().update(
        "UPDATE blob_store_migration_item SET lease_until = UTC_TIMESTAMP(3) - INTERVAL 1 DAY WHERE id = ?",
        itemId);

    var reclaimed = inTransaction(() -> dao.claimItemsForCopy(jobId, "worker-2", 300, 1));
    assertEquals(1, reclaimed.size());
    assertEquals(itemId, reclaimed.getFirst().id());

    assertFalse(dao.renewItemLease(itemId, "worker-1", 300));
    dao.markItemCopied(itemId, "worker-1", null);
    var persisted = dao.listItemsByJob(jobId, null, 0L, 10).getFirst();
    assertEquals(BlobStoreMigrationDao.ITEM_COPYING, persisted.status());
    assertEquals("worker-2", persisted.leaseOwner());
    assertTrue(dao.renewItemLease(itemId, "worker-2", 300));
  }

  @Test
  void claimItemsForCopyReturnsPostClaimState() {
    long source = insertBlobStore("mig-claim-src");
    long target = insertBlobStore("mig-claim-dst");
    insertBlob(source, "blob://mig-claim-src/k1", "k1", "a".repeat(64), 100L, false);
    BlobStoreMigrationDao dao = stores().blobStoreMigrations();
    long jobId = insertRunningJob(dao, source, target);
    assertEquals(1, dao.enqueueLiveBlobs(jobId, source, target, 10));

    var first = inTransaction(() -> dao.claimItemsForCopy(jobId, "worker-1", 300, 1)).getFirst();
    assertEquals(BlobStoreMigrationDao.ITEM_COPYING, first.status());
    assertEquals("worker-1", first.leaseOwner());
    assertEquals(1, first.attemptCount());

    jdbc().update(
        "UPDATE blob_store_migration_item SET lease_until = UTC_TIMESTAMP(3) - INTERVAL 1 DAY WHERE id = ?",
        first.id());
    var reclaimed = inTransaction(() -> dao.claimItemsForCopy(jobId, "worker-2", 300, 1)).getFirst();
    assertEquals(BlobStoreMigrationDao.ITEM_COPYING, reclaimed.status());
    assertEquals("worker-2", reclaimed.leaseOwner());
    assertEquals(2, reclaimed.attemptCount());
  }

  @Test
  void countActiveUploadSessionsForStoreCoversPubAndGitLfs() {
    long source = insertBlobStore("mig-pub-lfs-src");
    long repoId = insertRepoOnStore("mig-pub-lfs-repo", source);
    BlobStoreMigrationDao dao = stores().blobStoreMigrations();

    for (String status : List.of("NEW", "UPLOADED", "FINALIZED", "FAILED")) {
      jdbc().update("""
          INSERT INTO pub_upload_session
            (repository_id, session_id, field_token, status, expires_at, blob_store_id)
          VALUES (?, ?, ?, ?, UTC_TIMESTAMP(3) + INTERVAL 1 HOUR, ?)
          """, repoId, UUID.randomUUID().toString(), UUID.randomUUID().toString(), status, source);
    }
    for (String state : List.of("READY", "UPLOADING", "PUBLISHED", "GARBAGE", "REAPING")) {
      jdbc().update("""
          INSERT INTO gitlfs_upload
            (upload_id, repository_id, oid, expected_size, subject_key, blob_store_id,
             generation, fencing_token, repository_version, expires_at, state)
          VALUES (?, ?, ?, 10, 'sub', ?, 1, 1, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3) + INTERVAL 1 HOUR, ?)
          """, UUID.randomUUID().toString(), repoId, "d".repeat(64), source, state);
    }

    assertEquals(4L, dao.countActiveUploadSessionsForStore(source));
  }

  @Test
  void countActiveUploadSessionsForStoreCountsZeroChunkAndMultiChunkDockerSessionsDistinctly() {
    long source = insertBlobStore("mig-docker-src");
    long repoId = insertRepoOnStore("mig-docker-repo", source);
    BlobStoreMigrationDao dao = stores().blobStoreMigrations();

    String sessionUuid = UUID.randomUUID().toString();
    jdbc().update("""
        INSERT INTO docker_upload_session
          (uuid, repository_id, image_name, image_name_hash, status, next_offset, expires_at, attributes_json)
        VALUES (?, ?, 'img', ?, 'STARTED', 0, UTC_TIMESTAMP(3) + INTERVAL 1 HOUR, JSON_OBJECT())
        """, sessionUuid, repoId, PersistenceHashes.sha256("img"));
    long zeroChunkCount = dao.countActiveUploadSessionsForStore(source);

    inTransaction(() -> {
      stores().dockerUploads().appendChunk(sessionUuid, source, 0, 0, 2, "blob://mig-docker-src/c0", "c0", "c".repeat(64), 3, 6);
      stores().dockerUploads().appendChunk(sessionUuid, source, 1, 3, 5, "blob://mig-docker-src/c1", "c1", "e".repeat(64), 3, 6);
      return null;
    });
    long multiChunkCount = dao.countActiveUploadSessionsForStore(source);

    assertAll(
        () -> assertEquals(1L, zeroChunkCount,
            "Active 0-chunk Docker upload session on repository store must be counted"),
        () -> assertEquals(1L, multiChunkCount,
            "Multiple chunks belonging to one Docker upload session must count as one session"));
  }

  private static long insertRunningJob(BlobStoreMigrationDao dao, long source, long target) {
    return dao.insertJob(new BlobStoreMigrationJobRecord(
        null, source, "src", target, "dst",
        BlobStoreMigrationDao.STATUS_RUNNING, BlobStoreMigrationDao.PHASE_COPYING,
        4, 0L, false, 100, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        null, null, null, null, "admin", null, Map.of(), Map.of(), List.of(), null, null));
  }

  private AssetBlobRecord insertBlob(
      long storeId, String blobRef, String key, String sha256, long size, boolean deleted) {
    long id = stores().assets().insertBlob(new AssetBlobRecord(
        null, storeId, blobRef, PersistenceHashes.blobRefHash(blobRef),
        key, PersistenceHashes.objectKeyHash(key), null, sha256, null, size,
        "application/octet-stream", "u", "127.0.0.1", Instant.now(), Instant.now(), Map.of()));
    if (deleted) {
      stores().assets().markBlobDeletedById(id, "test");
    }
    return stores().assets().findBlobById(id).orElseThrow();
  }

  private long insertRepoOnStore(String name, long blobStoreId) {
    jdbc().update("""
        INSERT INTO repository (name, format, type, recipe_name, blob_store_id, attributes_json)
        VALUES (?, 'raw', 'hosted', 'raw-hosted', ?, JSON_OBJECT())
        """, name, blobStoreId);
    return jdbc().queryForObject("SELECT id FROM repository WHERE name = ?", Long.class, name);
  }
}
