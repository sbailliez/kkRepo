package com.github.klboke.kkrepo.persistence.jdbc.api.model;

import java.time.Instant;

public record BlobStoreMigrationItemRecord(
    Long id,
    long jobId,
    long assetBlobId,
    long sourceBlobStoreId,
    String sourceBlobRef,
    String sourceObjectKey,
    byte[] sourceObjectKeyHash,
    long targetBlobStoreId,
    String targetBlobRef,
    String targetObjectKey,
    byte[] targetObjectKeyHash,
    String targetMultipartId,
    String sha256,
    long size,
    String status,
    int attemptCount,
    String leaseOwner,
    Instant leaseUntil,
    String lastError,
    Instant copiedAt,
    Instant verifiedAt,
    Instant cleanedAt,
    Instant createdAt,
    Instant updatedAt) {
}
