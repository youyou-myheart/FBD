# FBD 元数据 KV Schema 与无跨 Shard 事务协议

本文档定义 FBD 在 FStore `FMeta` 上的定长大端键编码规范、`route_key` 事务域划分及崩溃一致性协议。

---

## 1. 键编码规范

所有整数键部分采用 **定长小写十六进制大端编码（Big-Endian Hex）**，保证 FMeta 字典序 `Scan` 与数值顺序严格一致且便于运维诊断：
- `be64(v)`：16 字节定长十六进制（如 `000000000000002a`）
- `be32(v)`：8 字节定长十六进制（如 `00000010`）

---

## 2. `route_key` 事务域划分

FStore `ConditionalWriteKV` 保证同一 `(pool, route_key)` 内多键 `compares + mutations` 的强一致原子提交。FBD 将元数据划分为 4 类互不阻塞的事务域：

| 事务域 | `route_key` | 包含的 Key 空间 | 访问频度与职责 |
| :--- | :--- | :--- | :--- |
| **集群目录域** | `fbd:catalog` | `super` (`ClusterSuperRecord`)<br>`next_vol_id` (`be64`)<br>`name/<vol_name>` -> `<be64(vol_id)>` | 仅格式化、创建/删除/重命名卷及枚举卷列表时访问；完全不在 I/O 热路径上。 |
| **单卷控制域** | `vol:<be64(vol_id)>` | `meta` (`VolumeMetaRecord`: 容量、块大小、`region_bytes`、`writer_epoch`、`active_lease`、`next_snap_id`、父快照指针、`state`)<br>`snap/<be64(snap_id)>` (`SnapshotRecord`)<br>`seg/<be64(blob_seq_id)>` (`SegmentRecord`: 所属 Tier、总长、状态 `ACTIVE/FROZEN/COMPACTED`)<br>`clone_ref/<be64(snap_id)>/<be64(child_vol_id)>` | 仅挂载（获取 Lease + 递增 `writer_epoch`）、打快照、扩容、分配新 Segment Blob（每 `64 MiB` 一次）或卸载时访问。 |
| **Region 数据映射域（热路径）** | `rgn:<be64(vol_id)>:<be32(region_idx)>` | `hdr` (`RegionHeaderRecord`: `writer_epoch`, `commit_seq`, `generation`)<br>`ext/<be32(rel_block_offset)>` (`ExtentRecord` 或版本化快照切片表) | **99.9% I/O 热路径**：单 Region 默认覆盖 `64 MiB`（`16,384` 个 4KiB LBA）。单次 `Flush` 或直写在同一 Region 内原子批量更新 `hdr` 与多条 `ext/*`。 |
| **异步回收队列域** | `gc:<be32(bucket)>` | `blob/<be64(blob_seq_id)>` (`GcBlobTask`)<br>`vol/<be64(vol_id)>` (`GcVolumeTask`) | 64 个静态分桶，解耦快照删除、卷删除与 Compaction 后的异步物理 `DeleteBlob`。 |

---

## 3. 版本化 Region Extent 模型（兼顾热路径读 $O(\log N)$ 与快照保留）

为同时满足「最新活跃卷单次扫描快速定位」与「历史快照读取不被后续覆写破坏」：

1. 每个 Region 维护单调递增的卷逻辑提交序号 `commit_seq`（创建快照时，快照记录当时卷的全局 `snap_commit_seq`）。
2. Extent 键格式为：
   ```text
   ext/<be32(start_block_in_region)>/<be64( inverted_commit_seq )>
   ```
   或按 Region 紧凑快照分层存储：
   - **活跃层（HEAD）**：无快照引用覆盖的旧版本在同一单组 `ConditionalWriteKV` 中**直接原地合并/裁剪/替换**，保持 Region KV 条目数与碎片最小（顺序满写一个 `64 MiB` Region 仅需 **1 条** Extent 记录！）。
   - **快照保护层（Pinned by Snapshot）**：当某条 Extent 的 `commit_seq <= latest_snap_seq`（已被某个存活快照冻结引用）时，新写入在更高 `commit_seq` 生成新版本 Extent 覆盖对应 LBA 子区间，保留历史版本供快照与 Thin Clone 父链读取；当最后一个引用它的快照删除后，`MaintenanceWorker` 自动折叠冗余历史版本并回收失效物理块。

---

## 4. 关键状态机与防异常保证

### 4.1 稀疏洞（Unmapped）vs 显式清零（`kZero` Tombstone）

在 Thin Clone 场景下必须严格区分两种”无物理块”状态：
- **Unmapped（未映射）**：子卷从未写过该 LBA，读操作**必须向父快照链回源**。
- **Explicit Zero Tombstone（`ExtentKind::kZero`）**：子卷对该 LBA 执行过 `Discard / Trim` 或 `WriteZeroes`。此时必须在子卷 Region 中写入一条 `ExtentKind::kZero` 记录压制父快照，读操作看到 `kZero` **立即返回全零字节**，绝不穿透回父卷导致已 `Trim` 数据幽灵复活！

### 4.2 快照引用计数防误删

当子卷 `child_vol` 从 `(parent_vol, snap_id)` 克隆时，在 `vol:<parent_vol>` 写入 `clone_ref/<be64(snap_id)>/<be64(child_vol)>`。
- 若用户尝试删除仍存在 `clone_ref` 的父快照 `snap_id`，`DeleteSnapshot` 明确拒绝并返回 `ErrorCode::kBusy`（或直到子卷执行 `Flatten` 脱离父链 / 子卷销毁后方可物理回收）。

### 4.3 在线 Compaction 无锁防回滚 CAS

`MaintenanceWorker` 迁移旧块 `E_old(lba_range, chunk_A, off_A, commit_seq_10)` 到新块 `(chunk_B, off_B)` 时，**不阻塞前台业务读写**：
1. Worker 先把数据安全拷贝至 `chunk_B` 并完成 `FreezeChunk(chunk_B)`；
2. Worker 读取当前 `rgn:<vol>:<r>`，检查目标 LBA 区间当前的 HEAD Extent 是否仍然等于 `E_old`（相同 `chunk_id`、`offset`、`commit_seq`）；
3. Worker 发起单组 `ConditionalWriteKV`，在 `compares` 中锁定 `hdr.group_revision`（或对应 `ext/*` 原值），仅替换仍未被前台覆写的区间指向 `chunk_B`，并保持原有 `commit_seq` 与 `content_hash` 不变！
4. 若期间前台写者已覆写部分或全部区间，CAS 自动重试并仅替换未变子区间，**100% 保证不会用旧数据覆盖前台新写数据**。
