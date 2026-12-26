package com.github.klboke.kkrepo.server.blobmigration;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.github.klboke.kkrepo.persistence.jdbc.api.model.BlobStoreMigrationJobRecord;
import com.github.klboke.kkrepo.server.blobmigration.BlobStoreMigrationService.PreflightReport;
import com.github.klboke.kkrepo.server.security.ManagementAuditFilter;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;

class BlobStoreMigrationControllerTest {
  @Test
  void exposesLifecycleEndpointsAndMapsErrors() throws Exception {
    BlobStoreMigrationService service = mock(BlobStoreMigrationService.class);
    BlobStoreMigrationJobRecord sample = new BlobStoreMigrationJobRecord(
        1L, 10L, "files", 20L, "s3", "RUNNING", "COPYING", 4, 0, false, 100,
        2, 20, 0, 0, 0, 0, 0, 0, 0, null, null, null, null, "admin", null,
        Map.of(), Map.of(), List.of(1L), null, null);
    when(service.preflight(any())).thenReturn(new PreflightReport(
        true, 10L, "files", 20L, "s3", true, null, 2, 20, 0, 0, 0, 0, 0, 0, 0, 1, List.of("maven"),
        false, 1, 1, List.of(), List.of(), List.of()));
    when(service.listJobs(50)).thenReturn(List.of(sample));
    when(service.start(any(), any())).thenReturn(sample);
    when(service.updateLimits(1L, 8, 1048576L, "admin")).thenReturn(sample);
    when(service.cleanup(1L, "admin")).thenThrow(new ResponseStatusException(HttpStatus.CONFLICT, "cooldown active"));

    MockMvc mvc = MockMvcBuilders.standaloneSetup(new BlobStoreMigrationController(service)).build();

    var preflightResult = mvc.perform(post("/internal/blob-stores/migrations/preflight")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"sourceBlobStoreId\":10,\"targetBlobStoreId\":20}"))
        .andExpect(status().isOk())
        .andReturn();
    assertTrue(preflightResult.getResponse().getContentAsString().contains("\"ready\":true"));
    assertNotNull(preflightResult.getRequest().getAttribute(ManagementAuditFilter.OPERATION_DETAILS_ATTRIBUTE));

    var listResult = mvc.perform(get("/internal/blob-stores/migrations"))
        .andExpect(status().isOk())
        .andReturn();
    assertTrue(listResult.getResponse().getContentAsString().contains("\"id\":1"));

    var startResult = mvc.perform(post("/internal/blob-stores/migrations")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"sourceBlobStoreId\":10,\"targetBlobStoreId\":20}"))
        .andExpect(status().isOk())
        .andReturn();
    assertTrue(startResult.getResponse().getContentAsString().contains("\"status\":\"RUNNING\""));

    mvc.perform(patch("/internal/blob-stores/migrations/1/limits")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"concurrency\":8,\"bandwidthLimitBytesPerSec\":1048576}"))
        .andExpect(status().isOk());

    var cleanupResult = mvc.perform(post("/internal/blob-stores/migrations/1/cleanup"))
        .andExpect(status().isConflict())
        .andReturn();
    assertTrue(cleanupResult.getResponse().getContentAsString().contains("cooldown active"));
  }
}
