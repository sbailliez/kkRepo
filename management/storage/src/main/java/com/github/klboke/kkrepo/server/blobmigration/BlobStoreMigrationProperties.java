package com.github.klboke.kkrepo.server.blobmigration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "kkrepo.blob-migration")
public class BlobStoreMigrationProperties {
  private boolean enabled = true;
  private long pollIntervalMs = 2000L;
  private int leaseSeconds = 300;
  private int batchSize = 16;
  private int defaultConcurrency = 4;
  private int maxConcurrency = 32;
  private int sweepGraceSeconds = 35;
  private long cleanupMinAgeSeconds = 604800L;
  private long heartbeatIntervalMs = 15000L;
  private int nodeStaleSeconds = 60;

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public long getPollIntervalMs() {
    return pollIntervalMs;
  }

  public void setPollIntervalMs(long pollIntervalMs) {
    this.pollIntervalMs = pollIntervalMs;
  }

  public int getLeaseSeconds() {
    return leaseSeconds;
  }

  public void setLeaseSeconds(int leaseSeconds) {
    this.leaseSeconds = leaseSeconds;
  }

  public int getBatchSize() {
    return batchSize;
  }

  public void setBatchSize(int batchSize) {
    this.batchSize = batchSize;
  }

  public int getDefaultConcurrency() {
    return defaultConcurrency;
  }

  public void setDefaultConcurrency(int defaultConcurrency) {
    this.defaultConcurrency = defaultConcurrency;
  }

  public int getMaxConcurrency() {
    return maxConcurrency;
  }

  public void setMaxConcurrency(int maxConcurrency) {
    this.maxConcurrency = maxConcurrency;
  }

  public int getSweepGraceSeconds() {
    return sweepGraceSeconds;
  }

  public void setSweepGraceSeconds(int sweepGraceSeconds) {
    this.sweepGraceSeconds = sweepGraceSeconds;
  }

  public long getCleanupMinAgeSeconds() {
    return cleanupMinAgeSeconds;
  }

  public void setCleanupMinAgeSeconds(long cleanupMinAgeSeconds) {
    this.cleanupMinAgeSeconds = cleanupMinAgeSeconds;
  }

  public long getHeartbeatIntervalMs() {
    return heartbeatIntervalMs;
  }

  public void setHeartbeatIntervalMs(long heartbeatIntervalMs) {
    this.heartbeatIntervalMs = heartbeatIntervalMs;
  }

  public int getNodeStaleSeconds() {
    return nodeStaleSeconds;
  }

  public void setNodeStaleSeconds(int nodeStaleSeconds) {
    this.nodeStaleSeconds = nodeStaleSeconds;
  }
}
