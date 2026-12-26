package com.github.klboke.kkrepo.server.blobmigration;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.function.BooleanSupplier;

final class ThrottledInputStream extends FilterInputStream {
  private final BandwidthLimiter limiter;
  private final BooleanSupplier shouldAbort;

  ThrottledInputStream(InputStream in, BandwidthLimiter limiter, BooleanSupplier shouldAbort) {
    super(in);
    this.limiter = limiter;
    this.shouldAbort = shouldAbort;
  }

  @Override
  public int read() throws IOException {
    checkAbort();
    int value = super.read();
    if (value >= 0 && limiter != null) {
      limiter.acquire(1, shouldAbort);
    }
    return value;
  }

  @Override
  public int read(byte[] b, int off, int len) throws IOException {
    checkAbort();
    int read = super.read(b, off, len);
    if (read > 0 && limiter != null) {
      limiter.acquire(read, shouldAbort);
    }
    return read;
  }

  private void checkAbort() {
    if (shouldAbort != null && shouldAbort.getAsBoolean()) {
      throw new MigrationPausedException("Migration paused or shutting down");
    }
  }
}
