package com.github.klboke.kkrepo.server.blobmigration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BandwidthLimiterTest {
  @Test
  void unlimitedAndNegativeRatesDoNotBlock() {
    BandwidthLimiter limiter = new BandwidthLimiter(-100L);
    assertEquals(0L, limiter.getBytesPerSecond());

    long startNanos = System.nanoTime();
    limiter.acquire(10 * 1024 * 1024, () -> false);
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertTrue(elapsedMs < 500L, () -> "Expected unlimited limiter not to block, elapsed=" + elapsedMs + "ms");

    limiter.setBytesPerSecond(0L);
    assertEquals(0L, limiter.getBytesPerSecond());
  }

  @Test
  void abortThrowsMigrationPausedExceptionWhileWaiting() {
    BandwidthLimiter limiter = new BandwidthLimiter(1024L);
    limiter.acquire(1024, () -> false);

    long startNanos = System.nanoTime();
    assertThrows(MigrationPausedException.class, () -> limiter.acquire(1024, () -> true));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertTrue(elapsedMs < 300L, () -> "Expected prompt abort, elapsed=" + elapsedMs + "ms");
  }

  @Test
  void highRateSubMillisecondThrottlingDoesNotHitOneMillisecondFloor() {
    // 100 MiB/s acquiring 1024 x 8 KiB = 8 MiB: ideal elapsed time is ~80 ms.
    // With lock.wait(1) millisecond flooring, start = Math.max(now, nextFreeNanos) sleeps every other
    // call (>= 512 waits x >= 1 ms >= 512 ms), capping throughput far below 100 MiB/s.
    BandwidthLimiter limiter = new BandwidthLimiter(100L * 1024 * 1024);

    long startNanos = System.nanoTime();
    for (int i = 0; i < 1024; i++) {
      limiter.acquire(8192, () -> false);
    }
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

    assertTrue(elapsedMs >= 50L, () -> "Expected throttling around ~80ms, elapsed=" + elapsedMs + "ms");
    assertTrue(elapsedMs < 300L, () -> "Expected throttling under 300ms without 1ms sleep floor, elapsed=" + elapsedMs + "ms");
  }

  @Test
  void unchangedSetBytesPerSecondPreservesAccumulatedDebt() {
    BandwidthLimiter limiter = new BandwidthLimiter(100_000L);
    // Accumulate 500 ms of debt.
    limiter.acquire(50_000, () -> false);
    // Re-applying the same limit (as periodic poll() does) must not wipe debt.
    limiter.setBytesPerSecond(100_000L);

    long startNanos = System.nanoTime();
    limiter.acquire(10_000, () -> false);
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

    assertTrue(elapsedMs >= 350L,
        () -> "Expected accumulated debt to be preserved on unchanged rate, elapsed=" + elapsedMs + "ms");
  }

  @Test
  void increasingRateWakesBlockedWaiterPromptly() throws Exception {
    BandwidthLimiter limiter = new BandwidthLimiter(10_000L);
    // Accumulate 1000 ms of debt.
    limiter.acquire(10_000, () -> false);

    var executor = Executors.newSingleThreadExecutor();
    try {
      CountDownLatch started = new CountDownLatch(1);
      Future<?> waiter = executor.submit(() -> {
        started.countDown();
        limiter.acquire(10_000, () -> false);
      });
      assertTrue(started.await(1, TimeUnit.SECONDS));
      Thread.sleep(50L);
      assertTrue(!waiter.isDone(), "Expected waiter thread to be blocked on 1000 ms debt before rate increase");
      long increaseNanos = System.nanoTime();
      // Raise rate to 10 MB/s (non-zero) — blocked waiter must wake and finish well before remaining ~950 ms.
      limiter.setBytesPerSecond(10_000_000L);

      waiter.get(2, TimeUnit.SECONDS);
      long elapsedSinceIncreaseMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - increaseNanos);
      assertTrue(elapsedSinceIncreaseMs < 350L,
          () -> "Expected waiter to wake promptly on rate increase, elapsedSinceIncrease="
              + elapsedSinceIncreaseMs + "ms");
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  @Test
  void zeroWaitAcquireDoesNotInvokeShouldAbort() {
    BandwidthLimiter limiter = new BandwidthLimiter(100L * 1024 * 1024);
    AtomicInteger abortChecks = new AtomicInteger();

    limiter.acquire(8192, () -> {
      abortChecks.incrementAndGet();
      return false;
    });

    assertEquals(0, abortChecks.get(),
        "Zero-wait acquire should not invoke shouldAbort before checking remaining wait");
  }
}
