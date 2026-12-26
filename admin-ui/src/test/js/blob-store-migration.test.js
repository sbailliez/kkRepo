import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  buildStartPayload,
  confirmPendingAction,
  enterBlobStoreMigration,
  leaveBlobStoreMigration,
  renderJobsTable,
  renderPreflightReport,
  requestStartBlobStoreMigration,
  runBlobStorePreflight,
} from "../../main/ui/js/migration/blob-store.js";
import { bindMigrationEvents } from "../../main/ui/js/migration/events.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const uiRoot = path.resolve(here, "../../main/ui");

function createStubElement(id, initial = {}) {
  const listeners = new Map();
  const element = {
    id,
    value: "",
    checked: false,
    hidden: false,
    open: false,
    innerHTML: "",
    textContent: "",
    dataset: {},
    style: {},
    addEventListener(type, handler) {
      const list = listeners.get(type) || [];
      list.push(handler);
      listeners.set(type, list);
    },
    dispatchEvent(event) {
      for (const handler of listeners.get(event.type) || []) {
        handler(event);
      }
      return true;
    },
    closest() {
      return id === "repository-data-migration-metadata-since" ? { append() {} } : null;
    },
    append() {},
    querySelector() {
      return null;
    },
    querySelectorAll() {
      return [];
    },
    setAttribute() {},
    removeAttribute() {},
    showModal() {
      this.open = true;
    },
    close() {
      this.open = false;
    },
    ...initial,
  };
  return element;
}

function withMigrationDom(t, fetchImpl = async () => ({ ok: true, json: async () => [] })) {
  const elements = new Map();
  const getOrCreate = (id) => {
    if (!elements.has(id)) {
      elements.set(id, createStubElement(id));
    }
    return elements.get(id);
  };

  for (const id of [
    "bsm-source-store",
    "bsm-target-store",
    "bsm-concurrency",
    "bsm-bandwidth-mb",
    "bsm-verify-sample",
    "bsm-backfill-sha256",
    "bsm-preflight-result",
    "bsm-jobs-body",
    "bsm-detail-panel",
    "bsm-confirm-dialog",
    "bsm-confirm-title",
    "bsm-confirm-message",
    "bsm-confirm-cancel",
    "bsm-confirm-ok",
    "toast-region",
  ]) {
    getOrCreate(id);
  }

  const timers = new Set();
  let nextTimerId = 1;
  const fakeSetTimeout = () => {
    const id = nextTimerId++;
    timers.add(id);
    return id;
  };
  const fakeClearTimeout = (id) => {
    timers.delete(id);
  };

  const originals = new Map([
    ["document", Object.getOwnPropertyDescriptor(globalThis, "document")],
    ["window", Object.getOwnPropertyDescriptor(globalThis, "window")],
    ["fetch", Object.getOwnPropertyDescriptor(globalThis, "fetch")],
    ["setTimeout", Object.getOwnPropertyDescriptor(globalThis, "setTimeout")],
    ["clearTimeout", Object.getOwnPropertyDescriptor(globalThis, "clearTimeout")],
  ]);

  const fakeDocument = {
    getElementById: (id) => getOrCreate(id),
    createElement: (tag) => createStubElement(tag),
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener() {},
  };
  const fakeWindow = {
    location: { pathname: "/admin/", search: "", hash: "#admin/migration/blob-store" },
    setTimeout: fakeSetTimeout,
    clearTimeout: fakeClearTimeout,
    kkrepoSafeReturnTo: (value) => value || "",
  };

  Object.defineProperty(globalThis, "document", { value: fakeDocument, configurable: true, writable: true });
  Object.defineProperty(globalThis, "window", { value: fakeWindow, configurable: true, writable: true });
  Object.defineProperty(globalThis, "fetch", { value: fetchImpl, configurable: true, writable: true });
  Object.defineProperty(globalThis, "setTimeout", { value: fakeSetTimeout, configurable: true, writable: true });
  Object.defineProperty(globalThis, "clearTimeout", { value: fakeClearTimeout, configurable: true, writable: true });

  t.after(() => {
    leaveBlobStoreMigration();
    timers.clear();
    for (const [key, descriptor] of originals.entries()) {
      if (descriptor) {
        Object.defineProperty(globalThis, key, descriptor);
      } else {
        delete globalThis[key];
      }
    }
  });

  return { elements, getElement: getOrCreate };
}

test("blob-store migration view uses kk-picker with no visible native select", () => {
  const html = fs.readFileSync(path.join(uiRoot, "views/blob-store-migration.html"), "utf8");
  const selects = [...html.matchAll(/<select\b[^>]*>/g)].map((m) => m[0]);
  assert.equal(selects.length, 3);
  for (const tag of selects) {
    assert.match(tag, /\bhidden\b/, `Expected hidden attribute on ${tag}`);
  }
  const pickerCount = (html.match(/<kk-picker>/g) || []).length;
  assert.equal(pickerCount, 3);
});

test("blob-store migration route and sidebar entry are wired", () => {
  const indexHtml = fs.readFileSync(path.join(uiRoot, "index.html"), "utf8");
  const routesJs = fs.readFileSync(path.join(uiRoot, "js/shell/routes.js"), "utf8");
  const eventsJs = fs.readFileSync(path.join(uiRoot, "js/migration/events.js"), "utf8");
  assert.match(indexHtml, /data-view="blob-store-migration"/);
  assert.match(indexHtml, /<!-- include views\/blob-store-migration\.html -->/);
  assert.match(routesJs, /"blob-store-migration":\s*\{[\s\S]*?#admin\/migration\/blob-store/);
  assert.match(eventsJs, /bsm-preflight-button/);
  assert.match(eventsJs, /bsm-start-button/);
  assert.match(eventsJs, /bsm-jobs-body/);
});

test("buildStartPayload applies defaults and converts MB/s to bytes per second", (t) => {
  const { getElement } = withMigrationDom(t);
  getElement("bsm-source-store").value = "1";
  getElement("bsm-target-store").value = "2";
  getElement("bsm-concurrency").value = "";
  getElement("bsm-bandwidth-mb").value = "12.5";
  getElement("bsm-verify-sample").value = "0";
  getElement("bsm-backfill-sha256").checked = true;

  assert.deepEqual(buildStartPayload(globalThis.document), {
    sourceBlobStoreId: 1,
    targetBlobStoreId: 2,
    concurrency: 4,
    bandwidthLimitBytesPerSec: Math.round(12.5 * 1024 * 1024),
    verifySamplePercent: 100,
    backfillMissingSha256: true,
  });

  getElement("bsm-bandwidth-mb").value = "-3";
  getElement("bsm-source-store").value = "";
  getElement("bsm-target-store").value = "invalid";
  assert.equal(buildStartPayload(globalThis.document).bandwidthLimitBytesPerSec, 0);
  assert.equal(buildStartPayload(globalThis.document).sourceBlobStoreId, null);
  assert.equal(buildStartPayload(globalThis.document).targetBlobStoreId, null);
});

test("renderPreflightReport escapes untrusted HTML and hides when null", (t) => {
  const { getElement } = withMigrationDom(t);
  const container = getElement("bsm-preflight-result");

  renderPreflightReport({
    ready: false,
    totalBlobs: 3,
    totalBytes: 2048,
    repositoryCount: 1,
    missingFiles: 1,
    missingSha256Blobs: 0,
    activeUploadSessions: 0,
    nonAssetBlobs: 0,
    activeMigrationNodes: 1,
    activeQuartzSchedulers: 1,
    blockers: ["<script>alert(1)</script>"],
    warnings: ["<img src=x onerror=alert(1)>"],
    sampleAnomalies: [{ blobId: 9, code: "MISSING", objectKey: "<b>k</b>", detail: "<i>gone</i>" }],
  });

  assert.equal(container.hidden, false);
  assert.doesNotMatch(container.innerHTML, /<script>|<img|<b>k<\/b>|<i>gone<\/i>/);
  assert.match(container.innerHTML, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/);
  assert.match(container.innerHTML, /&lt;img src=x onerror=alert\(1\)&gt;/);

  renderPreflightReport(null);
  assert.equal(container.hidden, true);
});

test("renderJobsTable renders empty state and status-appropriate actions", (t) => {
  const { getElement } = withMigrationDom(t);
  const tbody = getElement("bsm-jobs-body");

  renderJobsTable([]);
  assert.match(tbody.innerHTML, /No blob-store migration jobs yet/);

  renderJobsTable([
    { id: 1, sourceBlobStoreName: "src", targetBlobStoreName: "dst", status: "RUNNING", phase: "COPYING", migratedBlobs: 1, totalBlobs: 2, migratedBytes: 1024, failedBlobs: 0 },
    { id: 2, sourceBlobStoreName: "src", targetBlobStoreName: "dst", status: "COMPLETED", phase: "COMPLETED", migratedBlobs: 2, totalBlobs: 2, migratedBytes: 2048, failedBlobs: 0 },
    { id: 3, sourceBlobStoreName: "src", targetBlobStoreName: "dst", status: "ROLLED_BACK", phase: "ROLLBACK", migratedBlobs: 0, totalBlobs: 2, migratedBytes: 0, failedBlobs: 0 },
  ]);

  const rows = tbody.innerHTML.split("</tr>").filter((row) => row.includes("<td>"));
  assert.equal(rows.length, 3);
  for (const action of ["report", "pause", "verify", "rollback"]) {
    assert.match(rows[0], new RegExp(`data-bsm-action="${action}"`));
  }
  assert.doesNotMatch(rows[0], /data-bsm-action="cleanup"/);
  for (const action of ["report", "verify", "rollback", "cleanup"]) {
    assert.match(rows[1], new RegExp(`data-bsm-action="${action}"`));
  }
  assert.match(rows[2], /data-bsm-action="report"/);
  assert.doesNotMatch(rows[2], /data-bsm-action="(pause|resume|retry|verify|rollback|cleanup)"/);
});

test("enterBlobStoreMigration populates source and target selects from { stores } payload (F04)", async (t) => {
  const { getElement } = withMigrationDom(t, async (url) => {
    if (url === "/internal/blob-stores") {
      return {
        ok: true,
        status: 200,
        json: async () => ({
          stores: [
            { id: 1, name: "local-files", type: "file", engine: "file" },
            { id: 2, name: "s3-archive", type: "s3", engine: "aws-s3" },
            { id: 3, name: "azure-box", type: "azure", engine: "azure" },
          ],
        }),
      };
    }
    return { ok: true, status: 200, json: async () => [] };
  });

  enterBlobStoreMigration();
  await new Promise((resolve) => setImmediate(resolve));

  const sourceHtml = getElement("bsm-source-store").innerHTML;
  const targetHtml = getElement("bsm-target-store").innerHTML;
  assert.match(sourceHtml, /value="1"[^>]*>local-files/);
  assert.doesNotMatch(sourceHtml, /s3-archive|azure-box/);
  assert.match(targetHtml, /value="2"[^>]*>s3-archive/);
  assert.doesNotMatch(targetHtml, /local-files|azure-box/);
});

test("runBlobStorePreflight renders error toast tone on validation and HTTP failures (F14)", async (t) => {
  const { getElement } = withMigrationDom(t, async () => ({
    ok: false,
    status: 500,
    text: async () => JSON.stringify({ message: "boom" }),
  }));

  await runBlobStorePreflight();
  assert.match(getElement("toast-region").innerHTML, /class="toast error"/);
  assert.doesNotMatch(getElement("toast-region").innerHTML, /class="toast true"/);

  getElement("bsm-source-store").value = "1";
  getElement("bsm-target-store").value = "2";
  await runBlobStorePreflight();
  assert.match(getElement("toast-region").innerHTML, /class="toast error"/);
  assert.match(getElement("toast-region").innerHTML, /boom/);
  assert.doesNotMatch(getElement("toast-region").innerHTML, /class="toast true"/);
});

test("cancel event on #bsm-confirm-dialog clears pendingConfirmAction (F18)", async (t) => {
  const requests = [];
  const { getElement } = withMigrationDom(t, async (url, options) => {
    requests.push({ url, options });
    return { ok: true, status: 200, json: async () => ({ id: 42 }) };
  });
  bindMigrationEvents();
  getElement("bsm-source-store").value = "1";
  getElement("bsm-target-store").value = "2";

  requestStartBlobStoreMigration();
  assert.equal(getElement("bsm-confirm-dialog").open, true);

  // Simulates pressing Escape on the native <dialog>.
  getElement("bsm-confirm-dialog").dispatchEvent(new Event("cancel", { cancelable: true }));
  confirmPendingAction();
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(requests.length, 0, "Expected Escape/cancel dismissal to clear pendingConfirmAction");
});
