package com.github.klboke.kkrepo.persistence.jdbc.spi;

import java.sql.Timestamp;
import java.util.List;
import org.springframework.jdbc.core.JdbcOperations;

/** Batch persistence operations for resumable repository-data migration. */
public interface MigrationPersistenceDialect {
  /** Whether concurrent first writes under a missing Browse root can contend on insert gaps. */
  default boolean requiresBrowseRootGuard() {
    return false;
  }

  /** Shared clock for unzoned MySQL lease columns and PostgreSQL timestamptz. */
  default String leaseNow() {
    return "CURRENT_TIMESTAMP(3)";
  }

  /** Timestamp of a lease timeout, given the age in seconds as one bind parameter. */
  String leaseCutoff();

  /** Timestamp of a future instant, given the offset in seconds as one bind parameter. */
  default String leaseExpiry() {
    return "CURRENT_TIMESTAMP(3) + (? * INTERVAL '1 second')";
  }

  /** Idempotent INSERT ... SELECT enqueuing live blobs from asset_blob into blob_store_migration_item. */
  String enqueueBlobStoreMigrationItemsSql();

  /** Idempotent upsert for blob_store_migration_node heartbeat rows. */
  String upsertBlobStoreMigrationNodeSql();

  void upsertDiscoveredAssets(JdbcOperations jdbc, List<DiscoveredAsset> assets);

  record DiscoveredAsset(
      long repositoryJobId,
      String sourceAssetId,
      String sourceComponentId,
      String sourcePath,
      byte[] sourcePathHash,
      String format,
      String namespace,
      String name,
      String version,
      String assetKind,
      String contentType,
      Long size,
      String sourceBlobRef,
      Timestamp sourceLastUpdatedAt,
      Timestamp sourceLastDownloadedAt,
      Timestamp sourceBlobCreatedAt,
      Timestamp sourceBlobUpdatedAt,
      String sourceCreatedBy,
      String sourceCreatedByIp,
      String status,
      Timestamp migratedAt,
      Long targetComponentId,
      Long targetAssetId,
      Long targetAssetBlobId,
      String metadataJson) {
  }
}
