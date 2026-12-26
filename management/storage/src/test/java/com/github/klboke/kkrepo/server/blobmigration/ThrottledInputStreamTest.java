package com.github.klboke.kkrepo.server.blobmigration;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ThrottledInputStreamTest {
  @Test
  void streamsFullPayloadWithNullAndActiveLimiters() throws IOException {
    byte[] payload = "kkrepo-s3-migration-throttled-stream-payload".getBytes(StandardCharsets.UTF_8);

    try (var in = new ThrottledInputStream(new ByteArrayInputStream(payload), null, () -> false)) {
      ByteArrayOutputStream singleBytes = new ByteArrayOutputStream();
      int b;
      while ((b = in.read()) >= 0) {
        singleBytes.write(b);
      }
      assertArrayEquals(payload, singleBytes.toByteArray());
    }

    BandwidthLimiter limiter = new BandwidthLimiter(100L * 1024 * 1024);
    try (var in = new ThrottledInputStream(new ByteArrayInputStream(payload), limiter, () -> false)) {
      ByteArrayOutputStream buffered = new ByteArrayOutputStream();
      byte[] chunk = new byte[7];
      int read;
      while ((read = in.read(chunk, 0, chunk.length)) >= 0) {
        buffered.write(chunk, 0, read);
      }
      assertArrayEquals(payload, buffered.toByteArray());
    }
  }

  @Test
  void throwsMigrationPausedExceptionWhenAbortedBeforeRead() throws IOException {
    AtomicInteger underlyingReads = new AtomicInteger();
    InputStream trackingStream = new InputStream() {
      @Override
      public int read() {
        underlyingReads.incrementAndGet();
        return 'x';
      }

      @Override
      public int read(byte[] b, int off, int len) {
        underlyingReads.incrementAndGet();
        return len;
      }
    };

    try (var in = new ThrottledInputStream(trackingStream, new BandwidthLimiter(1024L), () -> true)) {
      assertThrows(MigrationPausedException.class, in::read);
      assertThrows(MigrationPausedException.class, () -> in.read(new byte[8], 0, 8));
      assertEquals(0, underlyingReads.get());
    }
  }

  @Test
  void singleZeroWaitReadChecksShouldAbortOncePerRead() throws IOException {
    byte[] payload = new byte[8192];
    AtomicInteger abortChecks = new AtomicInteger();
    // Fresh limiter guarantees waitNanos == 0 for the single data read; EOF skips acquire().
    BandwidthLimiter limiter = new BandwidthLimiter(100L * 1024 * 1024);

    try (var in = new ThrottledInputStream(new ByteArrayInputStream(payload), limiter, () -> {
      abortChecks.incrementAndGet();
      return false;
    })) {
      byte[] buf = new byte[8192];
      assertEquals(payload.length, in.read(buf, 0, buf.length));
      assertEquals(-1, in.read(buf, 0, buf.length));
    }

    // 1 data read + 1 EOF read = 2 checks expected; zero-wait acquire invokes shouldAbort a 3rd time.
    assertEquals(2, abortChecks.get(),
        "Expected one shouldAbort check per read without an extra check inside zero-wait acquire");
  }
}
