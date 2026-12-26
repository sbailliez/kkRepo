import { escapeHtml, formatDateTime, shortText } from "../controls/display.js";
import { showToast } from "../controls/toast.js";
import { fetchJson, responseErrorMessage } from "../shell/http.js";

const ACTIVE_STATUSES = new Set(["RUNNING", "VERIFYING", "ROLLING_BACK", "CLEANING_UP"]);

let pollTimer = null;
let viewActive = false;
let selectedJobId = null;
let pendingConfirmAction = null;

function formatBytes(bytes) {
  const value = Number(bytes || 0);
  if (!Number.isFinite(value) || value <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let index = 0;
  let scaled = value;
  while (scaled >= 1024 && index < units.length - 1) {
    scaled /= 1024;
    index += 1;
  }
  return `${scaled >= 10 || index === 0 ? scaled.toFixed(0) : scaled.toFixed(1)} ${units[index]}`;
}

function isFileStore(store) {
  const type = String(store?.type || "").toLowerCase();
  const engine = String(store?.engine || "").toLowerCase();
  return type === "file" || engine === "file";
}

function isS3TargetStore(store) {
  const type = String(store?.type || "").toLowerCase();
  return !isFileStore(store) && (type === "s3" || type === "aws-s3" || type === "oss-native");
}

export function buildStartPayload(doc = document) {
  const sourceId = Number.parseInt(doc.getElementById("bsm-source-store").value, 10);
  const targetId = Number.parseInt(doc.getElementById("bsm-target-store").value, 10);
  const concurrency = Number.parseInt(doc.getElementById("bsm-concurrency").value, 10);
  const bandwidthMb = Number.parseFloat(doc.getElementById("bsm-bandwidth-mb").value);
  const samplePercent = Number.parseInt(doc.getElementById("bsm-verify-sample").value, 10);
  const backfillMissingSha256 = Boolean(doc.getElementById("bsm-backfill-sha256").checked);
  return {
    sourceBlobStoreId: Number.isFinite(sourceId) ? sourceId : null,
    targetBlobStoreId: Number.isFinite(targetId) ? targetId : null,
    concurrency: Number.isFinite(concurrency) && concurrency > 0 ? concurrency : 4,
    bandwidthLimitBytesPerSec: Number.isFinite(bandwidthMb) && bandwidthMb > 0
      ? Math.round(bandwidthMb * 1024 * 1024)
      : 0,
    verifySamplePercent: Number.isFinite(samplePercent) && samplePercent > 0 ? samplePercent : 100,
    backfillMissingSha256,
  };
}

function syncSelectOptions(selectId, stores, placeholder) {
  const select = document.getElementById(selectId);
  if (!select) return;
  const previous = select.value;
  select.innerHTML = `<option value="">${escapeHtml(placeholder)}</option>` +
    stores.map((store) =>
      `<option value="${escapeHtml(String(store.id))}">${escapeHtml(store.name)} (${escapeHtml(store.type || store.engine || "store")})</option>`
    ).join("");
  if (previous && stores.some((s) => String(s.id) === String(previous))) {
    select.value = previous;
  }
  const picker = select.closest("kk-picker");
  if (picker && typeof picker.refresh === "function") {
    picker.refresh();
  }
  select.dispatchEvent(new Event("change", { bubbles: true }));
}

async function loadBlobStoreOptions() {
  try {
    const payload = await fetchJson("/internal/blob-stores", { blobStores: [] }, "Failed to load blob stores");
    const stores = Array.isArray(payload?.blobStores) ? payload.blobStores : [];
    syncSelectOptions("bsm-source-store", stores.filter(isFileStore), "Select source File store");
    syncSelectOptions("bsm-target-store", stores.filter(isS3TargetStore), "Select target S3 store");
  } catch (error) {
    showToast(error.message || "Failed to load blob stores", true);
  }
}

export function renderPreflightReport(report) {
  const container = document.getElementById("bsm-preflight-result");
  if (!container) return;
  if (!report) {
    container.hidden = true;
    return;
  }
  const blockers = (report.blockers || []).map((item) => `<li class="status-error">${escapeHtml(item)}</li>`).join("");
  const warnings = (report.warnings || []).map((item) => `<li class="status-warn">${escapeHtml(item)}</li>`).join("");
  const anomalies = (report.sampleAnomalies || []).map((a) =>
    `<tr><td>${escapeHtml(String(a.blobId))}</td><td>${escapeHtml(a.code)}</td><td>${escapeHtml(shortText(a.objectKey, 60))}</td><td>${escapeHtml(a.detail || "")}</td></tr>`
  ).join("");
  container.hidden = false;
  container.innerHTML = `
    <div class="panel-header">
      <h2>Preflight result</h2>
      <span class="badge ${report.ready ? "badge-ok" : "badge-error"}">${report.ready ? "Ready" : "Blocked"}</span>
    </div>
    <div class="stats-grid">
      <div><strong>Blobs</strong><span>${escapeHtml(String(report.totalBlobs ?? 0))} (${escapeHtml(formatBytes(report.totalBytes))})</span></div>
      <div><strong>Repositories</strong><span>${escapeHtml(String(report.repositoryCount ?? 0))}</span></div>
      <div><strong>Missing files</strong><span>${escapeHtml(String(report.missingFiles ?? 0))}</span></div>
      <div><strong>Missing SHA-256</strong><span>${escapeHtml(String(report.missingSha256Blobs ?? 0))}</span></div>
      <div><strong>Active uploads</strong><span>${escapeHtml(String(report.activeUploadSessions ?? 0))}</span></div>
      <div><strong>Non-asset blobs</strong><span>${escapeHtml(String(report.nonAssetBlobs ?? 0))}</span></div>
      <div><strong>Nodes / Quartz</strong><span>${escapeHtml(String(report.activeMigrationNodes ?? 0))} / ${escapeHtml(String(report.activeQuartzSchedulers ?? 0))}</span></div>
    </div>
    ${blockers ? `<ul class="migration-messages">${blockers}</ul>` : ""}
    ${warnings ? `<ul class="migration-messages">${warnings}</ul>` : ""}
    ${anomalies ? `<div class="nx-table-frame"><table class="nx-table"><thead><tr><th>Blob ID</th><th>Issue</th><th>Object key</th><th>Detail</th></tr></thead><tbody>${anomalies}</tbody></table></div>` : ""}
  `;
}

export async function runBlobStorePreflight() {
  const payload = buildStartPayload();
  if (!payload.sourceBlobStoreId || !payload.targetBlobStoreId) {
    showToast("Select source File store and target S3 store", true);
    return;
  }
  try {
    const response = await fetch("/internal/blob-stores/migrations/preflight", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        sourceBlobStoreId: payload.sourceBlobStoreId,
        targetBlobStoreId: payload.targetBlobStoreId,
        backfillMissingSha256: payload.backfillMissingSha256,
      }),
    });
    if (!response.ok) {
      throw new Error(await responseErrorMessage(response));
    }
    renderPreflightReport(await response.json());
  } catch (error) {
    showToast(error.message || "Preflight failed", true);
  }
}

function openConfirmDialog(title, message, onConfirm) {
  const dialog = document.getElementById("bsm-confirm-dialog");
  document.getElementById("bsm-confirm-title").textContent = title;
  document.getElementById("bsm-confirm-message").textContent = message;
  pendingConfirmAction = onConfirm;
  if (dialog && typeof dialog.showModal === "function") {
    dialog.showModal();
  }
}

export function closeConfirmDialog() {
  const dialog = document.getElementById("bsm-confirm-dialog");
  pendingConfirmAction = null;
  if (dialog && dialog.open) {
    dialog.close();
  }
}

export function confirmPendingAction() {
  const action = pendingConfirmAction;
  closeConfirmDialog();
  if (typeof action === "function") {
    action();
  }
}

export function requestStartBlobStoreMigration() {
  const payload = buildStartPayload();
  if (!payload.sourceBlobStoreId || !payload.targetBlobStoreId) {
    showToast("Select source File store and target S3 store", true);
    return;
  }
  openConfirmDialog(
    "Start migration",
    "This switches all repositories on the source File store to the target S3 store and begins copying existing blobs online. Source files remain intact until cleanup.",
    () => startBlobStoreMigration(payload)
  );
}

async function startBlobStoreMigration(payload) {
  try {
    const response = await fetch("/internal/blob-stores/migrations", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!response.ok) {
      throw new Error(await responseErrorMessage(response));
    }
    const job = await response.json();
    selectedJobId = job.id;
    showToast("Blob-store migration started");
    await loadBlobStoreMigrationJobs();
    schedulePoll();
  } catch (error) {
    showToast(error.message || "Failed to start migration", true);
  }
}

async function postJobAction(jobId, action, body = null) {
  try {
    const options = { method: "POST" };
    if (body != null) {
      options.headers = { "Content-Type": "application/json" };
      options.body = JSON.stringify(body);
    }
    const response = await fetch(`/internal/blob-stores/migrations/${encodeURIComponent(jobId)}/${action}`, options);
    if (!response.ok) {
      throw new Error(await responseErrorMessage(response));
    }
    selectedJobId = jobId;
    await loadBlobStoreMigrationJobs();
    schedulePoll();
  } catch (error) {
    showToast(error.message || `Action ${action} failed`, true);
  }
}

function renderJobRowActions(job) {
  const buttons = [];
  const id = escapeHtml(String(job.id));
  buttons.push(`<button type="button" class="link-button" data-bsm-action="report" data-bsm-job="${id}">Report</button>`);
  if (job.status === "RUNNING") {
    buttons.push(`<button type="button" class="link-button" data-bsm-action="pause" data-bsm-job="${id}">Pause</button>`);
  }
  if (job.status === "PAUSED" || job.status === "FAILED") {
    buttons.push(`<button type="button" class="link-button" data-bsm-action="resume" data-bsm-job="${id}">Resume</button>`);
  }
  if (Number(job.failedBlobs || 0) > 0 && job.status !== "ROLLED_BACK" && job.status !== "CLEANED_UP") {
    buttons.push(`<button type="button" class="link-button" data-bsm-action="retry" data-bsm-job="${id}">Retry</button>`);
  }
  if (job.status !== "ROLLED_BACK" && job.status !== "CLEANING_UP" && job.status !== "CLEANED_UP") {
    buttons.push(`<button type="button" class="link-button" data-bsm-action="verify" data-bsm-job="${id}">Verify</button>`);
    buttons.push(`<button type="button" class="link-button danger" data-bsm-action="rollback" data-bsm-job="${id}">Rollback</button>`);
  }
  if (job.status === "COMPLETED") {
    buttons.push(`<button type="button" class="link-button danger" data-bsm-action="cleanup" data-bsm-job="${id}">Cleanup</button>`);
  }
  return buttons.join(" ");
}

export function renderJobsTable(jobs) {
  const tbody = document.getElementById("bsm-jobs-body");
  if (!tbody) return;
  if (!Array.isArray(jobs) || jobs.length === 0) {
    tbody.innerHTML = `<tr><td colspan="8" class="empty-cell">No blob-store migration jobs yet</td></tr>`;
    return;
  }
  tbody.innerHTML = jobs.map((job) => `
    <tr>
      <td>${escapeHtml(String(job.id))}</td>
      <td>${escapeHtml(job.sourceBlobStoreName || "")}</td>
      <td>${escapeHtml(job.targetBlobStoreName || "")}</td>
      <td>${escapeHtml(job.status || "")}</td>
      <td>${escapeHtml(job.phase || "")}</td>
      <td>${escapeHtml(String(job.migratedBlobs || 0))} / ${escapeHtml(String(job.totalBlobs || 0))} (${escapeHtml(formatBytes(job.migratedBytes))})</td>
      <td>${escapeHtml(String(job.failedBlobs || 0))}</td>
      <td>${renderJobRowActions(job)}</td>
    </tr>
  `).join("");
}

async function loadJobReport(jobId) {
  const container = document.getElementById("bsm-detail-panel");
  if (!container) return;
  try {
    const view = await fetchJson(`/internal/blob-stores/migrations/${encodeURIComponent(jobId)}/report`, null, "Failed to load report");
    const failedItems = await fetchJson(`/internal/blob-stores/migrations/${encodeURIComponent(jobId)}/items?status=FAILED&limit=50`, [], "Failed to load items");
    if (!view) return;
    const job = view.job || {};
    const counts = view.counts || {};
    const failedRows = (Array.isArray(failedItems) ? failedItems : []).map((item) =>
      `<tr><td>${escapeHtml(String(item.assetBlobId))}</td><td>${escapeHtml(shortText(item.sourceObjectKey, 50))}</td><td>${escapeHtml(String(item.attemptCount || 0))}</td><td>${escapeHtml(item.lastError || "")}</td></tr>`
    ).join("");
    container.hidden = false;
    container.innerHTML = `
      <div class="panel-header">
        <h2>Job #${escapeHtml(String(job.id))} report</h2>
        <span class="badge">${escapeHtml(job.status || "")}</span>
      </div>
      <div class="stats-grid">
        <div><strong>Total</strong><span>${escapeHtml(String(counts.totalBlobs ?? 0))} (${escapeHtml(formatBytes(counts.totalBytes))})</span></div>
        <div><strong>Copied / Verified</strong><span>${escapeHtml(String(counts.copiedBlobs ?? 0))} / ${escapeHtml(String(counts.verifiedBlobs ?? 0))}</span></div>
        <div><strong>Cleaned</strong><span>${escapeHtml(String(counts.cleanedBlobs ?? 0))}</span></div>
        <div><strong>Skipped / Failed</strong><span>${escapeHtml(String(counts.skippedBlobs ?? 0))} / ${escapeHtml(String(counts.failedBlobs ?? 0))}</span></div>
        <div><strong>Remaining source live</strong><span>${escapeHtml(String(view.remainingSourceLiveBlobs ?? 0))}</span></div>
        <div><strong>Active source uploads</strong><span>${escapeHtml(String(view.activeSourceUploadSessions ?? 0))}</span></div>
        <div><strong>Completed at</strong><span>${escapeHtml(job.completedAt ? formatDateTime(job.completedAt) : "-")}</span></div>
      </div>
      ${job.lastError ? `<p class="status-error">${escapeHtml(job.lastError)}</p>` : ""}
      ${failedRows ? `<div class="nx-table-frame"><table class="nx-table"><thead><tr><th>Blob ID</th><th>Object key</th><th>Attempts</th><th>Error</th></tr></thead><tbody>${failedRows}</tbody></table></div>` : ""}
    `;
  } catch (error) {
    showToast(error.message || "Failed to load migration report", true);
  }
}

export async function loadBlobStoreMigrationJobs() {
  try {
    const jobs = await fetchJson("/internal/blob-stores/migrations", [], "Failed to load migration jobs");
    renderJobsTable(jobs);
    if (selectedJobId != null) {
      await loadJobReport(selectedJobId);
    }
    const hasActive = Array.isArray(jobs) && jobs.some((job) => ACTIVE_STATUSES.has(job.status));
    if (hasActive && viewActive) {
      schedulePoll();
    }
  } catch (error) {
    showToast(error.message || "Failed to load migration jobs", true);
  }
}

export function handleBlobStoreMigrationTableClick(event) {
  const button = event.target.closest("button[data-bsm-action]");
  if (!button) return;
  const action = button.dataset.bsmAction;
  const jobId = Number.parseInt(button.dataset.bsmJob, 10);
  if (!Number.isFinite(jobId)) return;
  if (action === "report") {
    selectedJobId = jobId;
    loadJobReport(jobId);
  } else if (action === "pause" || action === "resume" || action === "retry") {
    postJobAction(jobId, action);
  } else if (action === "verify") {
    const sample = Number.parseInt(document.getElementById("bsm-verify-sample").value, 10);
    postJobAction(jobId, "verify", { samplePercent: Number.isFinite(sample) ? sample : 100 });
  } else if (action === "rollback") {
    openConfirmDialog(
      "Rollback migration",
      "This switches repositories and migrated blobs back to the source File store. Blobs uploaded after cutover remain readable in S3.",
      () => postJobAction(jobId, "rollback")
    );
  } else if (action === "cleanup") {
    openConfirmDialog(
      "Clean up source files",
      "After cleanup, quick rollback is no longer possible and database backups from before migration are unusable. Delete verified source files now?",
      () => postJobAction(jobId, "cleanup")
    );
  }
}

function schedulePoll() {
  clearPoll();
  if (!viewActive) return;
  pollTimer = window.setTimeout(() => {
    if (viewActive) {
      loadBlobStoreMigrationJobs();
    }
  }, 3000);
}

function clearPoll() {
  if (pollTimer != null) {
    window.clearTimeout(pollTimer);
    pollTimer = null;
  }
}

export function enterBlobStoreMigration() {
  viewActive = true;
  loadBlobStoreOptions();
  loadBlobStoreMigrationJobs();
}

export function leaveBlobStoreMigration() {
  viewActive = false;
  clearPoll();
  closeConfirmDialog();
}
