package com.github.klboke.kkrepo.server.blobmigration;

final class MigrationPausedException extends RuntimeException {
  MigrationPausedException(String message) {
    super(message);
  }

  MigrationPausedException(String message, Throwable cause) {
    super(message, cause);
  }
}
