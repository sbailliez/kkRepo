package com.github.klboke.kkrepo.persistence.jdbc.api.model;

import java.time.Instant;
import java.util.Map;

public record BlobStoreMigrationNodeRecord(
    String nodeId,
    String appVersion,
    String schemaVersion,
    Instant lastHeartbeatAt,
    Map<String, Object> probeResults,
    Instant updatedAt) {
}
