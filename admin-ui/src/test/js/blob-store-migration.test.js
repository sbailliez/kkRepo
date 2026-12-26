import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const uiRoot = path.resolve(here, "../../main/ui");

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
