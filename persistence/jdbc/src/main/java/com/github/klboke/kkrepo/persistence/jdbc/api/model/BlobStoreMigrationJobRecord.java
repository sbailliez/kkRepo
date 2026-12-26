package com.github.klboke.kkrepo.persistence.jdbc.api.model;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record BlobStoreMigrationJobRecord(
    Long id,
    Long sourceBlobStoreId,
    String sourceBlobStoreName,
    Long targetBlobStoreId,
    String targetBlobStoreName,
    String status,
    String phase,
    int concurrency,
    long bandwidthLimitBytesPerSec,
    boolean backfillMissingSha256,
    int verifySamplePercent,
    long totalBlobs,
    long totalBytes,
    long migratedBlobs,
    long migratedBytes,
    long failedBlobs,
    long skippedBlobs,
    long verifiedBlobs,
    long cleanedBlobs,
    long cleanedBytes,
    Instant switchedAt,
    Instant completedAt,
    Instant rolledBackAt,
    Instant cleanedUpAt,
    String createdBy,
    String lastError,
    Map<String, Object> preflight,
    Map<String, Object> report,
    List<Long> switchedRepositoryIds,
    Instant createdAt,
    Instant updatedAt) {
}
