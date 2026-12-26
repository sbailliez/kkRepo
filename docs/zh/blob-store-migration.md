# 将 File Blob Store 在线迁移到 S3

kkRepo 支持在不停服且不依赖原 Nexus 实例的情况下，将现有的 **File** Blob Store 在线迁移到兼容 **S3**（或 **OSS Native**）的对象存储。仓库 URL、制品元数据、安全扫描记录、下载历史与校验和全部保留。

## 核心设计

1. **原地更新 `asset_blob` 位置：** 每个 `asset_blob` 行记录自己的 `blob_store_id`，所有格式下载均按 blob 行选择存储。保持 `asset_blob.id` 不变，避免破坏 `asset`、`blob_reference`、`security_sbom`、`security_scan_run`、`security_scan_candidate`、`artifact_change_event` 以及 `npm_release_index_v2_*` 的引用。
2. **按整个 Blob Store 迁移：** 因为仓库间会共享去重后的 blob，且安全扫描会把非制品 blob（SBOM 和原始报告）直接写入存储，所以迁移单位为完整的 File Blob Store。
3. **保留源文件直至清理阶段：** 拷贝、清扫、校验和回滚窗口期间源文件均保留在磁盘上。只有在完成冷却期（默认 **7 天**）并重新校验 S3 对象大小后，才会由独立的**清理**操作删除源文件。

## 前置条件

- 开始迁移前，将**所有** kkRepo 副本升级到包含数据库结构 `V81` 的版本。
- 确认每个副本都能访问目标 S3/OSS 存储。
- 若多副本参与拷贝工作线程，确认源 File 存储目录对参与副本共享可见。

## 迁移步骤

### 1. 预检（Dry Run）

调用 `POST /internal/blob-stores/migrations/preflight`（或在管理后台 **Migration > Blob Store Migration** 点击 **Run preflight**）。预检不会修改任何数据，检查项包括：

- 源存储为 File、目标存储为 S3/OSS，且两者均未被其他迁移锁定。
- 目标存储读写校验删除探针成功。
- 扫描所有活跃源 blob，校验磁盘文件存在、大小一致、SHA-256 合法（或已勾选 `backfillMissingSha256`）且不超过 `VerifiedBlobReader.MAX_BYTES`（约 78.125 GiB）。
- 统计待 GC 的软删除 blob、非制品 blob（SBOM/报告）、活跃上传会话、`download_offload_settings` 引用情况以及活跃迁移节点与 Quartz 调度器数量。

### 2. 切换写入与并行拷贝

启动迁移（`POST /internal/blob-stores/migrations`）会在单个事务内：

1. 对源存储和目标存储加 `blob_store_migration_lock` 锁（阻止并发迁移、删除存储、修改存储配置和删除仓库）。
2. 将源存储上的所有仓库切换至目标 S3 存储，并跨副本无条件广播仓库目录刷新。
3. 若源存储配置在 `download_offload_settings` 中，自动移除该引用。
4. 将源存储所有活跃 `asset_blob` 行入队（包含共享 blob 与非制品 blob）。

各副本工作线程通过 `FOR UPDATE SKIP LOCKED` 与数据库时间租约领取小批量任务，通过 `blob_reference` 锁定活跃 blob 以防止 GC 并发删除（上传期间不持有数据库行锁），经 `BandwidthLimiter` 与 `uploadVerified` 校验流式上传后原地更新 `asset_blob`，并失效所有引用仓库（含 Maven group）的 `AssetMetadataCache`。

若副本在上传途中崩溃，数据库记录的 `(target_blob_ref, target_object_key, target_multipart_id)` 会在租约回收重试时调用 `discardVerifiedUpload` 清理孤立的 S3 对象与未完成分片。

### 3. 清扫与校验

由于其他副本的运行时缓存 TTL 为 30 秒，清扫阶段会持续补扫源存储上的延迟写入，直到经过 `sweepGraceSeconds`（默认 **35 秒**）、源存储活跃 blob 为 0 且活跃上传会话为 0。随后执行目标对象读取校验（100% 全量或指定抽样比例），校验大小和 SHA-256 并写入报告；只有失败数为 0、源存储活跃 blob 为 0 且无活跃上传时才标记为 `COMPLETED`。

### 4. 回滚（清理前）

清理开始前，调用 `POST /internal/blob-stores/migrations/{id}/rollback` 可将仓库切回源 File 存储，逐一核对源文件存在且大小一致后将仍指向本次目标 key 的 `asset_blob` 行切回源位置，失效元数据缓存并释放锁。切换后新上传到 S3 的 blob 仍可在 S3 正常读取，并在报告中记录为 `s3OnlyBlobsRemaining`。

### 5. 清理（7 天冷却期后）

> **警告：** 清理完成后无法快速回滚，且**迁移前的数据库备份将不再可用**，因为旧的磁盘文件已被删除。

`POST /internal/blob-stores/migrations/{id}/cleanup` 要求任务状态为 `COMPLETED` 且已过 `completed_at + kkrepo.blob-migration.cleanup-min-age-seconds`（默认 `604800`，即 7 天）。每个条目在删除源文件前都会重新确认源 key 不再被任何 `asset_blob`（含软删除）引用，并重新通过 S3 `stat` 确认目标对象存在且大小一致。全部清理完毕后释放存储锁，即可删除空的 File 存储。

## REST API（需要 `nexus:*` 权限）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/internal/blob-stores/migrations/preflight` | 预检与探针 |
| `GET` | `/internal/blob-stores/migrations` | 查询迁移任务列表 |
| `GET` | `/internal/blob-stores/migrations/{id}` | 任务详情 |
| `GET` | `/internal/blob-stores/migrations/{id}/report` | 详细报告与源端剩余统计 |
| `GET` | `/internal/blob-stores/migrations/{id}/items` | 分页查看条目（`status`、`afterId`、`limit`） |
| `POST` | `/internal/blob-stores/migrations` | 切换写入并启动拷贝 |
| `POST` | `/internal/blob-stores/migrations/{id}/pause` | 暂停任务 |
| `POST` | `/internal/blob-stores/migrations/{id}/resume` | 恢复任务 |
| `POST` | `/internal/blob-stores/migrations/{id}/retry` | 重试失败条目 |
| `PATCH` | `/internal/blob-stores/migrations/{id}/limits` | 调整 `concurrency` 与 `bandwidthLimitBytesPerSec` |
| `POST` | `/internal/blob-stores/migrations/{id}/verify` | 校验目标对象 |
| `POST` | `/internal/blob-stores/migrations/{id}/rollback` | 清理前回滚 |
| `POST` | `/internal/blob-stores/migrations/{id}/cleanup` | 冷却期后清理源文件 |
