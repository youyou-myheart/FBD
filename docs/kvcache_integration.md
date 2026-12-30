# FBD × `kvcache` 多级分布式缓存生态协同设计

本文档阐述 FBD 如何深度复用 [`kvcache`](https://github.com/youyou-myheart/kvcache)（`libkvcache` / `kvcache_master`）构建零失效风暴、支持跨卷去重与千节点 P2P 共享的块存储加速层。

---

## 1. 为什么传统块缓存难以做分布式共享，而 FBD + `kvcache` 天然契合？

在传统原地覆写（In-place Mutable）块存储中，若以 `(volume_id, lba)` 作为分布式缓存键：
- 每次写入或 `Trim` 都必须保证本地 L1/L2 与远端 Peer 节点上的旧缓存强一致失效，否则立刻产生静默脏读（Stale Read）；
- 跨节点缓存失效协议（Invalidation Broadcast / Lease Revoke）会抵消分布式缓存带来的延迟收益。

**FBD 彻底消除了可变缓存键**：
1. FBD 的可写状态**仅存在于 `FMeta` 的 LBA → Extent 映射指针**中；
2. 一旦数据落入 FStore Segment Chunk（或计算出 `256-bit ContentHash`），其对应的物理数据切片是 **100% 不可变（Content-Addressed / Physical-Addressed WORM）** 的；
3. 这与 `kvcache` 专为不可变 WORM 块设计的多级架构（64 分片 S3-FIFO L1 `AlignedSlabPool` / 同机 `ShmMemoryTier` + L2 本地 NVMe `LogSegmentNvmeEngine` + `kvcache_master` 一致性哈希 P2P RDMA/TCP）**完全同构**！

---

## 2. 双模式不可变缓存寻址（`CacheKeyMode`）

FBD 的 `KvCacheAdapter`（实现 `fbd::cache::IBlockCache`）支持两种不可变键模式，默认启用 **内容寻址去重模式（`kContentAddressed`）**：

| 模式 | `kvcache` Key 格式 | 核心优势与适用场景 |
| :--- | :--- | :--- |
| **内容寻址模式（默认）**<br>`CacheKeyMode::kContentAddressed` | `fbd:cas:v1:<64-hex-content-hash>` | **全局跨卷 / 跨快照块级去重**：不同虚机、不同容器卷写入相同 OS 文件、公共依赖库或相同 AI 模型权重层时，其 4 KiB 块拥有完全相同的 `ContentHash`，在宿主机 L1/SHM、L2 NVMe 与集群 P2P 内存池中**仅存一份**！ |
| **物理切片定位模式**<br>`CacheKeyMode::kPhysicalSlice` | `fbd:phys:v1:<chunk_id>:<be64(phys_off)>:<be32(len)>` | 无需在写入端计算 256-bit 内容哈希即可对同一父快照派生出的所有 Thin Clone 实现 100% 物理切片缓存共享。 |

> **安全性保证**：所有缓存读取均经过 `ExtentRecord.crc32c` 端到端校验；若 `kvcache` 返回的数据 CRC32C 不匹配（如极端硬件位翻转），FBD 自动调用 `EvictL1` 摘除坏块并无缝回退至 `FStore` 多副本/EC 底座自愈重读，对上层应用零感知。

---

## 3. 四级加速路径与典型生产工作流

### 3.1 读取路径（Read Hit Hierarchy）

当上层发起 `BlockDevice::Read(offset, len)`：
1. **元数据解析**：从客户端 Region Extent 缓存（只读快照永久有效，活跃单写者本地强一致直查）定位目标 4 KiB 块列表：
   - `ExtentKind::kZero` / 未分配稀疏块 → 直接 `memset(0)`，**0 RPC、0 缓存占用**。
   - `ExtentKind::kData` → 获得每个 4 KiB 块的 `(chunk_id, phys_offset, crc32c, content_hash)`。
2. **批量查询 `kvcache`（`BatchGetStr` / `GetInto`）**：
   - **L1 进程内对齐内存（`AlignedSlabPool`）**：微秒级（`~1-3 us`）命中；
   - **同机跨进程共享内存（`ShmMemoryTier`）**：宿主机上数十个 QEMU 虚机或容器共享同一块宿主机 `shm` 内存池，零网络开销；
   - **集群 P2P（`RDMA Verbs` / `4-Stream TCP`）**：经 `kvcache_master` 定位相邻计算节点已缓存的热点镜像块，跨机内存直拉，避免千节点冷启动打爆后端存储网卡；
   - **L2 本地 NVMe（`LogSegmentNvmeEngine`）**：宿主机本地 SSD 持久化缓存，进程重启后依然有效。
3. **回源 FStore 与异步回填**：
   - 仅对未命中的块按连续 `(chunk_id, phys_offset)` 合并（Coalesced Range Read）向 `FStore` 发起并发 `ReadChunk`，校验 `CRC32C` 后异步写入 `kvcache`。

### 3.2 写入路径策略（`WriteCachePolicy`）

- **`kWritePopulate`（默认热数据直填）**：`Write` / `Flush` 生成新物理切片后，顺带将 4 KiB 块推入 `kvcache` L1（非阻塞内存拷贝，后台异步刷 L2 NVMe 并向 `kvcache_master` 注册），确保刚写入的数据库 WAL/索引页或编译产物紧接着读取时 100% 命中 L1 DRAM。
- **`kReadOnlyPopulate`（流式大顺序写旁路）**：适合纯归档/备份顺序大吞吐落盘，避免冲刷 L1 热点读缓存（即便开启直填，`kvcache` 内置的 **S3-FIFO** 算法也具备极强的一次性顺序扫描抗污染能力）。

### 3.3 `.kvpack` 黄金镜像离线打包与冷节点秒级预热

借助 `kvcache::Client::ExportPack` 与 `WarmupFromPack`：
- 发布容器/虚机基础镜像快照或大模型权重卷时，可通过 `VolumeDevice::ExportCachePack(pack_path)` 将整个卷活跃块的 CAS 键值对导出为带 CRC32C 校验的 `.kvpack` 包；
- 新扩容宿主机上线时调用 `WarmupCachePack(pack_path, pin_in_l1=true)` 一键预热本机 L1/L2 并可选 `Pin` 锁死核心启动扇区，实现真正的 **0 冷启动尾延迟**。
