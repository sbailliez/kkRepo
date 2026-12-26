package com.github.klboke.kkrepo.server.offload;

import static com.github.klboke.kkrepo.server.support.BindingAssertions.assertRecordBinding;

import com.github.klboke.kkrepo.persistence.jdbc.api.BlobStoreMigrationDao;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.server.BlobStoresController;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationController;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationService;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.annotation.ReflectiveRuntimeHintsRegistrar;

class StorageManagementRuntimeHintsTest {
  @Test
  void registersBlobStoreAndDownloadOffloadPayloads() {
    var hints = new RuntimeHints();
    new ReflectiveRuntimeHintsRegistrar().registerRuntimeHints(
        hints, BlobStoresController.class, DownloadOffloadController.class);
    for (var type : List.of(
        BlobStoresController.BlobStoresResponse.class,
        BlobStoresController.BlobStoreView.class,
        BlobStoresController.BlobStoreRequest.class,
        BlobStoresController.BlobStoreSummary.class,
        BlobStoresController.BlobStoreProbeResult.class,
        DownloadOffloadSettings.Command.class,
        DownloadOffloadSettings.Method.class,
        DownloadOffloadSettings.Store.class,
        DownloadOffloadSettings.View.class)) {
      assertRecordBinding(hints, type);
    }
  }

  @Test
  void registersBlobStoreMigrationPayloads() {
    var hints = new RuntimeHints();
    new ReflectiveRuntimeHintsRegistrar().registerRuntimeHints(
        hints, BlobStoreMigrationController.class);
    for (var type : List.of(
        BlobStoreMigrationService.PreflightRequest.class,
        BlobStoreMigrationService.StartRequest.class,
        BlobStoreMigrationService.PreflightReport.class,
        BlobStoreMigrationService.MigrationReportView.class,
        BlobStoreMigrationJobRecord.class,
        BlobStoreMigrationItemRecord.class,
        BlobStoreMigrationDao.MigrationItemCounts.class,
        BlobStoreMigrationController.LimitsRequest.class,
        BlobStoreMigrationController.VerifyRequest.class)) {
      assertRecordBinding(hints, type);
    }
  }
}
