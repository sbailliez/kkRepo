import { bindDateTime } from "#ui-shared/date-time.js";
import { bindRequiredFieldErrors } from "../controls/fields.js";
import {
  closeConfirmDialog,
  confirmPendingAction,
  handleBlobStoreMigrationTableClick,
  loadBlobStoreMigrationJobs,
  requestStartBlobStoreMigration,
  runBlobStorePreflight,
} from "./blob-store.js";
import { nexusMigrationRequiredFields, runNexusMigration, runNexusMigrationPreflight } from "./nexus.js";
import {
  continueRepositoryDataMetadataMigration,
  loadRepositoryDataMigrationJobs,
  repositoryDataMigrationRequiredFields,
  retryRepositoryDataFailedPackages,
  startRepositoryDataMetadataMigration,
  startRepositoryDataPackageMigration,
} from "./repository-data.js";

export function bindMigrationEvents() {
  bindDateTime("repository-data-migration-metadata-since");
  document.getElementById("nexus-migration-form").addEventListener("submit", (event) => {
    event.preventDefault();
    runNexusMigrationPreflight();
  });
  bindRequiredFieldErrors(nexusMigrationRequiredFields);
  document.getElementById("migration-preflight-button").addEventListener("click", runNexusMigrationPreflight);
  document.getElementById("migration-run-button").addEventListener("click", runNexusMigration);
  document.getElementById("repository-data-migration-form").addEventListener("submit", (event) => {
    event.preventDefault();
    startRepositoryDataMetadataMigration();
  });
  bindRequiredFieldErrors(repositoryDataMigrationRequiredFields);
  document.getElementById("repository-data-migration-start-button").addEventListener("click", startRepositoryDataMetadataMigration);
  document.getElementById("repository-data-migration-metadata-button").addEventListener("click", continueRepositoryDataMetadataMigration);
  document.getElementById("repository-data-migration-packages-button").addEventListener("click", startRepositoryDataPackageMigration);
  document.getElementById("repository-data-migration-retry-failed-button").addEventListener("click", retryRepositoryDataFailedPackages);
  document.getElementById("repository-data-migration-refresh-button").addEventListener("click", loadRepositoryDataMigrationJobs);
  document.getElementById("bsm-preflight-button").addEventListener("click", runBlobStorePreflight);
  document.getElementById("bsm-start-button").addEventListener("click", requestStartBlobStoreMigration);
  document.getElementById("bsm-refresh-button").addEventListener("click", loadBlobStoreMigrationJobs);
  document.getElementById("bsm-jobs-body").addEventListener("click", handleBlobStoreMigrationTableClick);
  document.getElementById("bsm-confirm-cancel").addEventListener("click", closeConfirmDialog);
  document.getElementById("bsm-confirm-ok").addEventListener("click", confirmPendingAction);
}
