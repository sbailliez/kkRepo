package com.github.klboke.kkrepo.server.blobmigration;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * Thread-safe token bucket limiter supporting live rate adjustments (0 = unlimited)
 * and cooperative abort checks while waiting for bandwidth.
 */
public final class BandwidthLimiter {
  private static final long NANOS_PER_SECOND = TimeUnit.SECONDS.toNanos(1);
  private final AtomicLong bytesPerSecond;
  private final Object lock = new Object();
  private long nextFreeNanos;

  public BandwidthLimiter(long bytesPerSecond) {
    this.bytesPerSecond = new AtomicLong(Math.max(0L, bytesPerSecond));
    this.nextFreeNanos = System.nanoTime();
  }

  public long getBytesPerSecond() {
    return bytesPerSecond.get();
  }

  public void setBytesPerSecond(long bytesPerSecond) {
    this.bytesPerSecond.set(Math.max(0L, bytesPerSecond));
    synchronized (lock) {
      long now = System.nanoTime();
      if (this.nextFreeNanos > now) {
        this.nextFreeNanos = now;
      }
      lock.notifyAll();
    }
  }

  public void acquire(int bytes, BooleanSupplier shouldAbort) {
    if (bytes <= 0) {
      return;
    }
    long rate = bytesPerSecond.get();
    if (rate <= 0) {
      return;
    }
    long waitNanos;
    synchronized (lock) {
      rate = bytesPerSecond.get();
      if (rate <= 0) {
        return;
      }
      long now = System.nanoTime();
      long start = Math.max(now, nextFreeNanos);
      long durationNanos = Math.max(1L, (long) (((double) bytes / (double) rate) * NANOS_PER_SECOND));
      // Cap burst debt to 1 second so resuming after a limit drop never stalls for minutes.
      nextFreeNanos = start + Math.min(durationNanos, NANOS_PER_SECOND);
      waitNanos = start - now;
    }
    sleepInterruptibly(waitNanos, shouldAbort);
  }

  private void sleepInterruptibly(long waitNanos, BooleanSupplier shouldAbort) {
    long deadline = System.nanoTime() + waitNanos;
    while (true) {
      if (shouldAbort != null && shouldAbort.getAsBoolean()) {
        throw new MigrationPausedException("Migration paused or shutting down");
      }
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) {
        return;
      }
      long sleepMs = Math.min(100L, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
      try {
        synchronized (lock) {
          if (bytesPerSecond.get() <= 0) {
            return;
          }
          lock.wait(sleepMs);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new MigrationPausedException("Migration worker interrupted", e);
      }
    }
  }
}
