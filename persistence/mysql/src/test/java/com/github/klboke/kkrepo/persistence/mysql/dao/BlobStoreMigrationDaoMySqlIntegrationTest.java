package com.github.klboke.kkrepo.persistence.mysql.dao;

import static com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreDao.DeleteResult.DELETED;
import static com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreDao.DeleteResult.MIGRATION_IN_PROGRESS;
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
import java.util.UUID;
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
