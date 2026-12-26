package com.github.klboke.kkrepo.persistence.jdbc.internal;

import static com.github.klboke.kkrepo.persistence.jdbc.internal.support.JdbcRows.nullableInstant;
import static com.github.klboke.kkrepo.persistence.jdbc.internal.support.JdbcRows.nullableLong;

import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationNodeRecord;
import com.github.klboke.kkrepo.persistence.jdbc.internal.support.JdbcInserts;
import com.github.klboke.kkrepo.persistence.jdbc.internal.support.JsonColumns;
import com.github.klboke.kkrepo.persistence.jdbc.spi.DatabaseDialect;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcBlobStoreMigrationDao implements BlobStoreMigrationDao {
  private final JdbcTemplate jdbcTemplate;
  private final JsonColumns jsonColumns;
  private final DatabaseDialect dialect;
  private final RowMapper<BlobStoreMigrationJobRecord> jobMapper;
  private final RowMapper<BlobStoreMigrationItemRecord> itemMapper;
  private final RowMapper<BlobStoreMigrationNodeRecord> nodeMapper;

  public JdbcBlobStoreMigrationDao(
      JdbcTemplate jdbcTemplate, JsonColumns jsonColumns, DatabaseDialect dialect) {
    this.jdbcTemplate = jdbcTemplate;
    this.jsonColumns = jsonColumns;
    this.dialect = dialect;
    this.jobMapper = this::mapJob;
    this.itemMapper = this::mapItem;
    this.nodeMapper = this::mapNode;
  }

  private String nowExpr() {
    return dialect.migrations().leaseNow();
  }

  private String cutoffExpr() {
    return dialect.migrations().leaseCutoff();
  }

  private String expiryExpr() {
    return dialect.migrations().leaseExpiry();
  }

  @Override
  public long insertJob(BlobStoreMigrationJobRecord job) {
    return JdbcInserts.insert(jdbcTemplate, """
        INSERT INTO blob_store_migration_job
          (source_blob_store_id, source_blob_store_name, target_blob_store_id, target_blob_store_name,
           status, phase, concurrency, bandwidth_limit_bytes_per_sec, backfill_missing_sha256,
           verify_sample_percent, total_blobs, total_bytes, created_by, preflight_json,
           switched_repository_ids_json, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, %s, %s)
        """.formatted(nowExpr(), nowExpr()), ps -> {
      ps.setObject(1, job.sourceBlobStoreId());
      ps.setString(2, job.sourceBlobStoreName());
      ps.setObject(3, job.targetBlobStoreId());
      ps.setString(4, job.targetBlobStoreName());
      ps.setString(5, job.status());
      ps.setString(6, job.phase());
      ps.setInt(7, job.concurrency());
      ps.setLong(8, job.bandwidthLimitBytesPerSec());
      ps.setBoolean(9, job.backfillMissingSha256());
      ps.setInt(10, job.verifySamplePercent());
      ps.setLong(11, job.totalBlobs());
      ps.setLong(12, job.totalBytes());
      ps.setString(13, job.createdBy());
      jsonColumns.bind(ps, 14, job.preflight());
      jsonColumns.bind(ps, 15, Map.of("ids", job.switchedRepositoryIds() == null ? List.of() : job.switchedRepositoryIds()));
    });
  }

  @Override
  public Optional<BlobStoreMigrationJobRecord> findJobById(long jobId) {
    return jdbcTemplate.query("SELECT * FROM blob_store_migration_job WHERE id = ?", jobMapper, jobId)
        .stream().findFirst();
  }

  @Override
  @Transactional(propagation = Propagation.MANDATORY)
  public Optional<BlobStoreMigrationJobRecord> lockJobById(long jobId) {
    return jdbcTemplate.query("SELECT * FROM blob_store_migration_job WHERE id = ? FOR UPDATE", jobMapper, jobId)
        .stream().findFirst();
  }

  @Override
  public List<BlobStoreMigrationJobRecord> listJobs(int limit) {
    return jdbcTemplate.query(
        "SELECT * FROM blob_store_migration_job ORDER BY id DESC LIMIT ?",
        jobMapper,
        Math.max(1, limit));
  }

  @Override
  public List<BlobStoreMigrationJobRecord> listActiveJobs() {
    return jdbcTemplate.query("""
        SELECT * FROM blob_store_migration_job
        WHERE status IN ('RUNNING', 'VERIFYING', 'ROLLING_BACK', 'CLEANING_UP')
        ORDER BY id
        """, jobMapper);
  }

  @Override
  public void updateJobState(long jobId, String status, String phase, String lastError) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET status = ?, phase = ?, last_error = ?, updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr()), status, phase, truncate(lastError, 2048), jobId);
  }

  @Override
  public void markJobSwitched(long jobId, List<Long> switchedRepositoryIds) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET switched_at = %s,
            switched_repository_ids_json = ?,
            updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr(), nowExpr()),
        jsonColumns.parameter(Map.of("ids", switchedRepositoryIds == null ? List.of() : switchedRepositoryIds)),
        jobId);
  }

  @Override
  public void markJobCompleted(long jobId, Map<String, Object> report) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET status = ?, phase = ?, completed_at = %s, report_json = ?, last_error = NULL, updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr(), nowExpr()),
        STATUS_COMPLETED, PHASE_COMPLETED, jsonColumns.parameter(report), jobId);
  }

  @Override
  public void markJobRolledBack(long jobId, Map<String, Object> report) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET status = ?, phase = ?, rolled_back_at = %s, report_json = ?, updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr(), nowExpr()),
        STATUS_ROLLED_BACK, PHASE_ROLLBACK, jsonColumns.parameter(report), jobId);
  }

  @Override
  public void markJobCleanedUp(long jobId, Map<String, Object> report) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET status = ?, phase = ?, cleaned_up_at = %s, report_json = ?, updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr(), nowExpr()),
        STATUS_CLEANED_UP, PHASE_CLEANUP, jsonColumns.parameter(report), jobId);
  }

  @Override
  public void updateJobReport(long jobId, Map<String, Object> report) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET report_json = ?, updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr()), jsonColumns.parameter(report), jobId);
  }

  @Override
  public void updateJobLimits(long jobId, int concurrency, long bandwidthLimitBytesPerSec) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET concurrency = ?, bandwidth_limit_bytes_per_sec = ?, updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr()), concurrency, bandwidthLimitBytesPerSec, jobId);
  }

  @Override
  public void refreshJobCounters(long jobId) {
    MigrationItemCounts counts = countItems(jobId);
    jdbcTemplate.update("""
        UPDATE blob_store_migration_job
        SET total_blobs = ?,
            total_bytes = ?,
            migrated_blobs = ?,
            migrated_bytes = ?,
            failed_blobs = ?,
            skipped_blobs = ?,
            verified_blobs = ?,
            cleaned_blobs = ?,
            cleaned_bytes = ?,
            updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr()),
        counts.totalBlobs(),
        counts.totalBytes(),
        counts.migratedBlobs(),
        counts.migratedBytes(),
        counts.failedBlobs(),
        counts.skippedBlobs(),
        counts.verifiedBlobs(),
        counts.cleanedBlobs(),
        counts.cleanedBytes(),
        jobId);
  }

  @Override
  @Transactional(propagation = Propagation.MANDATORY)
  public void acquireStoreLocks(long jobId, long sourceStoreId, long targetStoreId) {
    // Insert in ascending ID order to avoid lock inversion across concurrent start requests.
    long first = Math.min(sourceStoreId, targetStoreId);
    long second = Math.max(sourceStoreId, targetStoreId);
    String firstRole = first == sourceStoreId ? ROLE_SOURCE : ROLE_TARGET;
    String secondRole = second == sourceStoreId ? ROLE_SOURCE : ROLE_TARGET;
    String sql = """
        INSERT INTO blob_store_migration_lock (blob_store_id, job_id, role, created_at)
        VALUES (?, ?, ?, %s)
        """.formatted(nowExpr());
    jdbcTemplate.update(sql, first, jobId, firstRole);
    jdbcTemplate.update(sql, second, jobId, secondRole);
  }

  @Override
  public void releaseStoreLocks(long jobId) {
    jdbcTemplate.update("DELETE FROM blob_store_migration_lock WHERE job_id = ?", jobId);
  }

  @Override
  public boolean isStoreLocked(long blobStoreId) {
    return findActiveJobIdForStore(blobStoreId).isPresent();
  }

  @Override
  public Optional<Long> findActiveJobIdForStore(long blobStoreId) {
    return jdbcTemplate.queryForList(
        "SELECT job_id FROM blob_store_migration_lock WHERE blob_store_id = ?",
        Long.class,
        blobStoreId).stream().findFirst();
  }

  @Override
  public int enqueueLiveBlobs(long jobId, long sourceStoreId, long targetStoreId, int pageSize) {
    int batch = Math.max(1, Math.min(pageSize, 1000));
    String enqueueSql = dialect.migrations().enqueueBlobStoreMigrationItemsSql();
    long before = countTotalItems(jobId);
    long lastBlobId = 0L;
    while (true) {
      List<Long> pageIds = jdbcTemplate.queryForList("""
          SELECT id FROM asset_blob
          WHERE blob_store_id = ?
            AND deleted_at IS NULL
            AND id > ?
          ORDER BY id
          LIMIT ?
          """, Long.class, sourceStoreId, lastBlobId, batch);
      if (pageIds.isEmpty()) {
        break;
      }
      jdbcTemplate.update(enqueueSql, jobId, targetStoreId, sourceStoreId, lastBlobId, batch);
      lastBlobId = pageIds.getLast();
      if (pageIds.size() < batch) {
        break;
      }
    }
    return (int) Math.max(0L, countTotalItems(jobId) - before);
  }

  private long countTotalItems(long jobId) {
    Long count = jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM blob_store_migration_item WHERE job_id = ?", Long.class, jobId);
    return count == null ? 0L : count;
  }

  @Override
  @Transactional(propagation = Propagation.MANDATORY)
  public List<BlobStoreMigrationItemRecord> claimItemsForCopy(
      long jobId, String owner, int leaseSeconds, int batchSize) {
    List<BlobStoreMigrationItemRecord> claimed = jdbcTemplate.query("""
        SELECT *
        FROM blob_store_migration_item
        WHERE job_id = ?
          AND (status = 'PENDING' OR (status = 'COPYING' AND (lease_until IS NULL OR lease_until < %s)))
        ORDER BY id
        LIMIT ?
        FOR UPDATE SKIP LOCKED
        """.formatted(nowExpr()), itemMapper, jobId, Math.max(1, batchSize));
    if (claimed.isEmpty()) {
      return claimed;
    }
    String updateSql = """
        UPDATE blob_store_migration_item
        SET status = 'COPYING',
            lease_owner = ?,
            lease_until = %s,
            attempt_count = attempt_count + 1,
            updated_at = %s
        WHERE id = ?
        """.formatted(expiryExpr(), nowExpr());
    List<Object[]> args = claimed.stream()
        .map(item -> new Object[]{owner, Math.max(10, leaseSeconds), item.id()})
        .toList();
    jdbcTemplate.batchUpdate(updateSql, args);
    return claimed;
  }

  @Override
  public boolean renewItemLease(long itemId, String owner, int leaseSeconds) {
    return jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET lease_until = %s, updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(expiryExpr(), nowExpr()),
        Math.max(10, leaseSeconds), itemId, owner) == 1;
  }

  @Override
  public void recordItemTargetAttempt(
      long itemId,
      String owner,
      String targetBlobRef,
      String targetObjectKey,
      byte[] targetObjectKeyHash) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET target_blob_ref = ?,
            target_object_key = ?,
            target_object_key_hash = ?,
            target_multipart_id = NULL,
            updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(nowExpr()),
        targetBlobRef, targetObjectKey, targetObjectKeyHash, itemId, owner);
  }

  @Override
  public void recordItemMultipartId(long itemId, String owner, String multipartId) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET target_multipart_id = ?, updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(nowExpr()),
        multipartId, itemId, owner);
  }

  @Override
  public void markItemCopied(long itemId, String owner, String resolvedSha256) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'COPIED',
            sha256 = COALESCE(?, sha256),
            lease_owner = NULL,
            lease_until = NULL,
            target_multipart_id = NULL,
            last_error = NULL,
            copied_at = %s,
            updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(nowExpr(), nowExpr()),
        resolvedSha256, itemId, owner);
  }

  @Override
  public void markItemSkipped(long itemId, String owner, String reason) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'SKIPPED',
            lease_owner = NULL,
            lease_until = NULL,
            target_blob_ref = NULL,
            target_object_key = NULL,
            target_object_key_hash = NULL,
            target_multipart_id = NULL,
            last_error = ?,
            updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(nowExpr()),
        truncate(reason, 2048), itemId, owner);
  }

  @Override
  public void markItemFailed(long itemId, String owner, String error) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'FAILED',
            lease_owner = NULL,
            lease_until = NULL,
            last_error = ?,
            updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(nowExpr()),
        truncate(error, 2048), itemId, owner);
  }

  @Override
  public void releaseItemClaim(long itemId, String owner) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'PENDING',
            lease_owner = NULL,
            lease_until = NULL,
            updated_at = %s
        WHERE id = ? AND status = 'COPYING' AND lease_owner = ?
        """.formatted(nowExpr()),
        itemId, owner);
  }

  @Override
  public void markItemVerified(long itemId) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'VERIFIED',
            verified_at = %s,
            last_error = NULL,
            updated_at = %s
        WHERE id = ? AND status IN ('COPIED', 'VERIFIED')
        """.formatted(nowExpr(), nowExpr()), itemId);
  }

  @Override
  public void markItemVerificationFailed(long itemId, String error) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'FAILED',
            lease_owner = NULL,
            lease_until = NULL,
            last_error = ?,
            updated_at = %s
        WHERE id = ? AND status IN ('COPIED', 'VERIFIED')
        """.formatted(nowExpr()), truncate(error, 2048), itemId);
  }

  @Override
  public void markItemRolledBack(long itemId) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'ROLLED_BACK',
            updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr()), itemId);
  }

  @Override
  public void markItemCleanedUp(long itemId) {
    jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'CLEANED_UP',
            cleaned_at = %s,
            updated_at = %s
        WHERE id = ?
        """.formatted(nowExpr(), nowExpr()), itemId);
  }

  @Override
  public int retryFailedItems(long jobId) {
    return jdbcTemplate.update("""
        UPDATE blob_store_migration_item
        SET status = 'PENDING',
            lease_owner = NULL,
            lease_until = NULL,
            last_error = NULL,
            updated_at = %s
        WHERE job_id = ? AND status = 'FAILED'
        """.formatted(nowExpr()), jobId);
  }

  @Override
  public List<BlobStoreMigrationItemRecord> listItemsByJob(long jobId, String status, long afterId, int limit) {
    if (status == null || status.isBlank()) {
      return jdbcTemplate.query("""
          SELECT * FROM blob_store_migration_item
          WHERE job_id = ? AND id > ?
          ORDER BY id LIMIT ?
          """, itemMapper, jobId, afterId, Math.max(1, limit));
    }
    return jdbcTemplate.query("""
        SELECT * FROM blob_store_migration_item
        WHERE job_id = ? AND status = ? AND id > ?
        ORDER BY id LIMIT ?
        """, itemMapper, jobId, status, afterId, Math.max(1, limit));
  }

  @Override
  public List<BlobStoreMigrationItemRecord> listCopiedItemsPage(long jobId, long afterId, int limit) {
    return jdbcTemplate.query("""
        SELECT * FROM blob_store_migration_item
        WHERE job_id = ? AND status IN ('COPIED', 'VERIFIED') AND id > ?
        ORDER BY id LIMIT ?
        """, itemMapper, jobId, afterId, Math.max(1, limit));
  }

  @Override
  public List<BlobStoreMigrationItemRecord> listItemsPendingCleanupPage(long jobId, long afterId, int limit) {
    return jdbcTemplate.query("""
        SELECT * FROM blob_store_migration_item
        WHERE job_id = ? AND status IN ('COPIED', 'VERIFIED') AND id > ?
        ORDER BY id LIMIT ?
        """, itemMapper, jobId, afterId, Math.max(1, limit));
  }

  @Override
  public List<BlobStoreMigrationItemRecord> listItemsForVerificationPage(long jobId, long afterId, int limit) {
    return jdbcTemplate.query("""
        SELECT * FROM blob_store_migration_item
        WHERE job_id = ? AND status IN ('COPIED', 'VERIFIED') AND id > ?
        ORDER BY id LIMIT ?
        """, itemMapper, jobId, afterId, Math.max(1, limit));
  }

  @Override
  public MigrationItemCounts countItems(long jobId) {
    return jdbcTemplate.queryForObject("""
        SELECT
          COUNT(*) AS total_blobs,
          COALESCE(SUM(size), 0) AS total_bytes,
          COALESCE(SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END), 0) AS pending_blobs,
          COALESCE(SUM(CASE WHEN status = 'COPYING' THEN 1 ELSE 0 END), 0) AS copying_blobs,
          COALESCE(SUM(CASE WHEN status = 'COPIED' THEN 1 ELSE 0 END), 0) AS copied_blobs,
          COALESCE(SUM(CASE WHEN status IN ('COPIED', 'VERIFIED', 'CLEANED_UP') THEN size ELSE 0 END), 0) AS copied_bytes,
          COALESCE(SUM(CASE WHEN status = 'VERIFIED' THEN 1 ELSE 0 END), 0) AS verified_blobs,
          COALESCE(SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END), 0) AS failed_blobs,
          COALESCE(SUM(CASE WHEN status = 'SKIPPED' THEN 1 ELSE 0 END), 0) AS skipped_blobs,
          COALESCE(SUM(CASE WHEN status = 'ROLLED_BACK' THEN 1 ELSE 0 END), 0) AS rolled_back_blobs,
          COALESCE(SUM(CASE WHEN status = 'CLEANED_UP' THEN 1 ELSE 0 END), 0) AS cleaned_blobs,
          COALESCE(SUM(CASE WHEN status = 'CLEANED_UP' THEN size ELSE 0 END), 0) AS cleaned_bytes
        FROM blob_store_migration_item
        WHERE job_id = ?
        """, (rs, rowNum) -> new MigrationItemCounts(
            rs.getLong("total_blobs"),
            rs.getLong("total_bytes"),
            rs.getLong("pending_blobs"),
            rs.getLong("copying_blobs"),
            rs.getLong("copied_blobs"),
            rs.getLong("copied_bytes"),
            rs.getLong("verified_blobs"),
            rs.getLong("failed_blobs"),
            rs.getLong("skipped_blobs"),
            rs.getLong("rolled_back_blobs"),
            rs.getLong("cleaned_blobs"),
            rs.getLong("cleaned_bytes")), jobId);
  }

  @Override
  public long countActiveUploadSessionsForStore(long blobStoreId) {
    Long pub = jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM pub_upload_session WHERE blob_store_id = ? AND status IN ('NEW', 'UPLOADED')",
        Long.class, blobStoreId);
    Long lfs = jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM gitlfs_upload WHERE blob_store_id = ? AND state IN ('READY', 'UPLOADING')",
        Long.class, blobStoreId);
    Long docker = jdbcTemplate.queryForObject("""
        SELECT COUNT(*) FROM docker_upload_chunk c
        JOIN docker_upload_session s ON s.uuid = c.session_uuid
        WHERE c.blob_store_id = ? AND s.status IN ('STARTED', 'COMPLETING')
        """, Long.class, blobStoreId);
    return (pub == null ? 0 : pub) + (lfs == null ? 0 : lfs) + (docker == null ? 0 : docker);
  }

  @Override
  public Instant currentDbTime() {
    Timestamp ts = jdbcTemplate.queryForObject("SELECT " + nowExpr(), Timestamp.class);
    return ts == null ? Instant.now() : ts.toInstant();
  }

  @Override
  public void upsertNodeHeartbeat(
      String nodeId,
      String appVersion,
      String schemaVersion,
      Map<String, Object> probeResults) {
    jdbcTemplate.update(
        dialect.migrations().upsertBlobStoreMigrationNodeSql(),
        nodeId,
        appVersion == null ? "unknown" : appVersion,
        schemaVersion == null ? "unknown" : schemaVersion,
        jsonColumns.parameter(probeResults == null ? Map.of() : probeResults));
  }

  @Override
  public List<BlobStoreMigrationNodeRecord> listActiveNodes(int maxAgeSeconds) {
    return jdbcTemplate.query("""
        SELECT * FROM blob_store_migration_node
        WHERE last_heartbeat_at >= %s
        ORDER BY node_id
        """.formatted(cutoffExpr()), nodeMapper, Math.max(1, maxAgeSeconds));
  }

  @Override
  public List<String> listActiveQuartzSchedulers() {
    try {
      long nowMs = System.currentTimeMillis();
      return jdbcTemplate.queryForList("""
          SELECT instance_name FROM QRTZ_SCHEDULER_STATE
          WHERE last_checkin_time + (2 * checkin_interval) >= ?
          ORDER BY instance_name
          """, String.class, nowMs);
    } catch (RuntimeException ignored) {
      return List.of();
    }
  }

  private BlobStoreMigrationJobRecord mapJob(ResultSet rs, int rowNum) throws SQLException {
    Map<String, Object> switched = jsonColumns.read(rs.getString("switched_repository_ids_json"));
    List<Long> switchedIds = extractLongList(switched == null ? null : switched.get("ids"));
    return new BlobStoreMigrationJobRecord(
        rs.getLong("id"),
        nullableLong(rs, "source_blob_store_id"),
        rs.getString("source_blob_store_name"),
        nullableLong(rs, "target_blob_store_id"),
        rs.getString("target_blob_store_name"),
        rs.getString("status"),
        rs.getString("phase"),
        rs.getInt("concurrency"),
        rs.getLong("bandwidth_limit_bytes_per_sec"),
        rs.getBoolean("backfill_missing_sha256"),
        rs.getInt("verify_sample_percent"),
        rs.getLong("total_blobs"),
        rs.getLong("total_bytes"),
        rs.getLong("migrated_blobs"),
        rs.getLong("migrated_bytes"),
        rs.getLong("failed_blobs"),
        rs.getLong("skipped_blobs"),
        rs.getLong("verified_blobs"),
        rs.getLong("cleaned_blobs"),
        rs.getLong("cleaned_bytes"),
        nullableInstant(rs, "switched_at"),
        nullableInstant(rs, "completed_at"),
        nullableInstant(rs, "rolled_back_at"),
        nullableInstant(rs, "cleaned_up_at"),
        rs.getString("created_by"),
        rs.getString("last_error"),
        jsonColumns.read(rs.getString("preflight_json")),
        jsonColumns.read(rs.getString("report_json")),
        switchedIds,
        nullableInstant(rs, "created_at"),
        nullableInstant(rs, "updated_at"));
  }

  private BlobStoreMigrationItemRecord mapItem(ResultSet rs, int rowNum) throws SQLException {
    return new BlobStoreMigrationItemRecord(
        rs.getLong("id"),
        rs.getLong("job_id"),
        rs.getLong("asset_blob_id"),
        rs.getLong("source_blob_store_id"),
        rs.getString("source_blob_ref"),
        rs.getString("source_object_key"),
        rs.getBytes("source_object_key_hash"),
        rs.getLong("target_blob_store_id"),
        rs.getString("target_blob_ref"),
        rs.getString("target_object_key"),
        rs.getBytes("target_object_key_hash"),
        rs.getString("target_multipart_id"),
        rs.getString("sha256"),
        rs.getLong("size"),
        rs.getString("status"),
        rs.getInt("attempt_count"),
        rs.getString("lease_owner"),
        nullableInstant(rs, "lease_until"),
        rs.getString("last_error"),
        nullableInstant(rs, "copied_at"),
        nullableInstant(rs, "verified_at"),
        nullableInstant(rs, "cleaned_at"),
        nullableInstant(rs, "created_at"),
        nullableInstant(rs, "updated_at"));
  }

  private BlobStoreMigrationNodeRecord mapNode(ResultSet rs, int rowNum) throws SQLException {
    return new BlobStoreMigrationNodeRecord(
        rs.getString("node_id"),
        rs.getString("app_version"),
        rs.getString("schema_version"),
        nullableInstant(rs, "last_heartbeat_at"),
        jsonColumns.read(rs.getString("probe_results_json")),
        nullableInstant(rs, "updated_at"));
  }

  private static List<Long> extractLongList(Object raw) {
    if (!(raw instanceof List<?> list) || list.isEmpty()) {
      return List.of();
    }
    List<Long> ids = new ArrayList<>(list.size());
    for (Object item : list) {
      if (item instanceof Number n) {
        ids.add(n.longValue());
      } else if (item instanceof String s && !s.isBlank()) {
        ids.add(Long.parseLong(s.trim()));
      }
    }
    return List.copyOf(ids);
  }

  private static String truncate(String value, int maxLen) {
    if (value == null) return null;
    return value.length() <= maxLen ? value : value.substring(0, maxLen);
  }
}
