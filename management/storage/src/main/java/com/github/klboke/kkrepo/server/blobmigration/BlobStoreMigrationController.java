package com.github.klboke.kkrepo.server.blobmigration;

import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationItemRecord;
import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationService.MigrationReportView;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationService.PreflightReport;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationService.PreflightRequest;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationService.StartRequest;
import com.github.klboke.kkrepo.server.security.AuthenticatedSubject;
import com.github.klboke.kkrepo.server.security.ManagementAuditFilter;
import jakarta.servlet.http.HttpServletRequest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.aot.hint.annotation.RegisterReflectionForBinding;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RegisterReflectionForBinding({
    PreflightRequest.class,
    StartRequest.class,
    PreflightReport.class,
    MigrationReportView.class,
    BlobStoreMigrationJobRecord.class,
    BlobStoreMigrationItemRecord.class,
    BlobStoreMigrationController.LimitsRequest.class,
    BlobStoreMigrationController.VerifyRequest.class
})
@RestController
@RequestMapping("/internal/blob-stores/migrations")
public class BlobStoreMigrationController {
  private final BlobStoreMigrationService migrationService;

  public BlobStoreMigrationController(BlobStoreMigrationService migrationService) {
    this.migrationService = migrationService;
  }

  @PostMapping("/preflight")
  public PreflightReport preflight(@RequestBody PreflightRequest request, HttpServletRequest httpRequest) {
    PreflightReport report = migrationService.preflight(request);
    attachAuditDetails(httpRequest, "blob_migration.preflight", Map.of(
        "sourceBlobStoreId", report.sourceBlobStoreId(),
        "targetBlobStoreId", report.targetBlobStoreId(),
        "ready", report.ready()));
    return report;
  }

  @GetMapping
  public List<BlobStoreMigrationJobRecord> list(
      @RequestParam(name = "limit", defaultValue = "50") int limit) {
    return migrationService.listJobs(Math.min(200, Math.max(1, limit)));
  }

  @GetMapping("/{id}")
  public BlobStoreMigrationJobRecord get(@PathVariable("id") long id) {
    return migrationService.getJob(id);
  }

  @GetMapping("/{id}/report")
  public MigrationReportView report(@PathVariable("id") long id) {
    return migrationService.getReport(id);
  }

  @GetMapping("/{id}/items")
  public List<BlobStoreMigrationItemRecord> items(
      @PathVariable("id") long id,
      @RequestParam(name = "status", required = false) String status,
      @RequestParam(name = "afterId", defaultValue = "0") long afterId,
      @RequestParam(name = "limit", defaultValue = "100") int limit) {
    return migrationService.listItems(id, status, afterId, limit);
  }

  @PostMapping
  public BlobStoreMigrationJobRecord start(@RequestBody StartRequest request, HttpServletRequest httpRequest) {
    BlobStoreMigrationJobRecord job = migrationService.start(request, actor(httpRequest));
    attachAuditDetails(httpRequest, "blob_migration.start", Map.of(
        "jobId", job.id(),
        "sourceBlobStoreId", job.sourceBlobStoreId(),
        "targetBlobStoreId", job.targetBlobStoreId()));
    return job;
  }

  @PostMapping("/{id}/pause")
  public BlobStoreMigrationJobRecord pause(@PathVariable("id") long id, HttpServletRequest httpRequest) {
    attachAuditDetails(httpRequest, "blob_migration.pause", Map.of("jobId", id));
    return migrationService.pause(id, actor(httpRequest));
  }

  @PostMapping("/{id}/resume")
  public BlobStoreMigrationJobRecord resume(@PathVariable("id") long id, HttpServletRequest httpRequest) {
    attachAuditDetails(httpRequest, "blob_migration.resume", Map.of("jobId", id));
    return migrationService.resume(id, actor(httpRequest));
  }

  @PostMapping("/{id}/retry")
  public BlobStoreMigrationJobRecord retry(@PathVariable("id") long id, HttpServletRequest httpRequest) {
    attachAuditDetails(httpRequest, "blob_migration.retry", Map.of("jobId", id));
    return migrationService.retryFailed(id, actor(httpRequest));
  }

  @PatchMapping("/{id}/limits")
  public BlobStoreMigrationJobRecord limits(
      @PathVariable("id") long id, @RequestBody LimitsRequest request, HttpServletRequest httpRequest) {
    if (request == null || request.concurrency() == null || request.bandwidthLimitBytesPerSec() == null) {
      throw new IllegalArgumentException("concurrency and bandwidthLimitBytesPerSec are required");
    }
    attachAuditDetails(httpRequest, "blob_migration.limits", Map.of(
        "jobId", id,
        "concurrency", request.concurrency(),
        "bandwidthLimitBytesPerSec", request.bandwidthLimitBytesPerSec()));
    return migrationService.updateLimits(
        id, request.concurrency(), request.bandwidthLimitBytesPerSec(), actor(httpRequest));
  }

  @PostMapping("/{id}/verify")
  public BlobStoreMigrationJobRecord verify(
      @PathVariable("id") long id,
      @RequestBody(required = false) VerifyRequest request,
      HttpServletRequest httpRequest) {
    Integer sample = request == null ? null : request.samplePercent();
    attachAuditDetails(httpRequest, "blob_migration.verify", Map.of("jobId", id));
    return migrationService.verify(id, sample, actor(httpRequest));
  }

  @PostMapping("/{id}/rollback")
  public BlobStoreMigrationJobRecord rollback(@PathVariable("id") long id, HttpServletRequest httpRequest) {
    attachAuditDetails(httpRequest, "blob_migration.rollback", Map.of("jobId", id));
    return migrationService.rollback(id, actor(httpRequest));
  }

  @PostMapping("/{id}/cleanup")
  public BlobStoreMigrationJobRecord cleanup(@PathVariable("id") long id, HttpServletRequest httpRequest) {
    attachAuditDetails(httpRequest, "blob_migration.cleanup", Map.of("jobId", id));
    return migrationService.cleanup(id, actor(httpRequest));
  }

  @ExceptionHandler(ResponseStatusException.class)
  public ResponseEntity<Map<String, String>> handleStatus(ResponseStatusException ex) {
    String message = ex.getReason() == null ? ex.getMessage() : ex.getReason();
    return ResponseEntity.status(ex.getStatusCode()).body(Map.of("message", message));
  }

  @ExceptionHandler(IllegalArgumentException.class)
  public ResponseEntity<Map<String, String>> handleIllegalArgument(IllegalArgumentException ex) {
    return ResponseEntity.status(HttpStatus.BAD_REQUEST)
        .body(Map.of("message", ex.getMessage() == null ? "Invalid request" : ex.getMessage()));
  }

  private static void attachAuditDetails(HttpServletRequest request, String operation, Map<String, Object> extra) {
    Map<String, Object> details = new LinkedHashMap<>();
    details.put("operation", operation);
    if (extra != null) {
      details.putAll(extra);
    }
    request.setAttribute(ManagementAuditFilter.OPERATION_DETAILS_ATTRIBUTE, details);
  }

  private static String actor(HttpServletRequest request) {
    Object attr = request.getAttribute(AuthenticatedSubject.REQUEST_ATTRIBUTE);
    if (attr instanceof AuthenticatedSubject subject) {
      return subject.userId();
    }
    return "admin";
  }

  public record LimitsRequest(Integer concurrency, Long bandwidthLimitBytesPerSec) {}

  public record VerifyRequest(Integer samplePercent) {}
}
