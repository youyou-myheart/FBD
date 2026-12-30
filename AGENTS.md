# FBD (FStore Block Device) 工程协作约定

本仓库与 [FStore](https://github.com/youyou-myheart/FStore) 及 [kvcache](https://github.com/youyou-myheart/kvcache) 保持一致的工程原则与质量门槛。

## 架构与实现准则

1. **单 `route_key` 热路径（No-Cross-Shard-Txn by Default）**：
   - 卷空间按固定 `Region`（默认 `64 MiB`，即 `16,384 × 4 KiB` 扇区）切分为独立的 `rgn:<be64(vol_id)>:<be32(region_idx)>` 事务域。
   - 99% I/O 热路径（随机/顺序读写、`Flush` 提交、`Trim/Discard`、`WriteZeroes`、单 Region 段压缩 Compaction）必须在单个 `route_key` 的单次 `ConditionalWriteKV` 或强读内完成。
   - 跨组低频操作（卷创建/删除、快照、Thin Clone、扩容）通过卷控制域 `vol:<be64(vol_id)>` 与幂等 GC 队列 `gc:<be32(bucket)>` 闭环，崩溃可恢复。
2. **单写者租约隔离（Epoch + Lease Fencing）与多读者快照**：
   - 读写挂载（`OpenMode::kReadWrite`）必须在 `vol:<be64(vol_id)>` 获取或续约 FMeta Lease 并递增单调 `writer_epoch`。
   - 所有 LBA Extent 提交均携带 `writer_epoch` 与 `LeaseGuard` 校验，彻底杜绝虚机热迁移或节点假死后脑裂双写（Split-Brain Write）。
3. **不可变物理切片与 `kvcache` 零失效耦合**：
   - FStore 数据块采用 Log-Structured Append-Only → `Frozen` 写入模型；LBA 覆写始终追加新物理切片 `(chunk_id, offset, length, crc32c, content_hash)` 并原子推进 Region Extent 映射。
   - `kvcache` 严格以**不可变物理切片键**（`fbd:phys:<chunk_id>:<be64(offset)>:<be32(len)>`）或**内容寻址键**（`fbd:cas:<content_hash_hex>`）索引缓存，绝不以可变 `(vol_id, lba)` 作为缓存键——从而天然实现**零失效风暴**、**跨快照/跨 Thin Clone 全局读缓存去重**及跨节点 P2P（RDMA/TCP）共享加速。
4. **严格遵守底座抽象边界与零拷贝路径**：
   - 核心引擎使用 C++20 标准，仅依赖 `IMetaStore`、`IChunkEngine`、`IBlockCache` 与 `IBufferPool`（4 KiB 对齐 `BufferHandle`），显式使用 `Status` / `Result<T>` 返回错误。
   - 默认零外部依赖即可在 macOS / Linux 编译运行全套单测与 NBD 协议集成测试；开启 `-DFBD_ENABLE_KVCACHE=ON` 与 `-DFBD_ENABLE_FSTORE=ON` 即可无缝链接真实 `libkvcache` 与 `FStore` C++20 SDK。
5. **编译零警告与多维测试门禁**：
   - 所有代码必须通过 `-Wall -Wextra -Wpedantic -Werror`、单组 CAS 严格模拟校验、并发与故障注入测试、NBD 线协议端到端验收以及 ASan/UBSan/TSan 检查。
