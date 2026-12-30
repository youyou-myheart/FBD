# FBD (FStore Block Device) 系统总体架构设计

> **仓库**：`https://github.com/youyou-myheart/FBD`  
> **底层存储底座**：[FStore](https://github.com/youyou-myheart/FStore)（FMaster + FMeta + FServer Append-Only/Frozen Chunks + EC Space）  
> **分布式缓存底座**：[kvcache](https://github.com/youyou-myheart/kvcache)（L1 DRAM / POSIX SHM + L2 NVMe `O_DIRECT`/`io_uring` + 跨机 P2P RDMA/TCP + `.kvpack` 预热）  
> **对标参考**：AWS EBS / 阿里云盘古 EBS（Log-Structured Append-Only 分布式块存储）、Ceph RBD（条带化对象块设备与 CoW Clone）、DADI / OverlayBD（镜像块级按需加载与 P2P 加速）

---

## 1. 背景与生态定位

在 `FStore` 云原生存储生态中：
- **FStore** 提供强一致分片元数据（`FMeta` 同 `route_key` 条件写 `ConditionalWriteKV` + `Lease/Watch/Notify`）与高吞吐不可变数据块（`FServer` Append-Only → `Frozen` 多副本热池与原生 RS 纠删码冷池）。
- **FFS** 面向 HPC/AI 训练提供并行 POSIX 文件系统；**fos** 提供 S3 对象存储；**vecdb** 提供向量检索数据库。
- **kvcache** 提供嵌入式 C++20 多级内容寻址 WORM 缓存引擎（L1 对齐 Slab / 同机 SHM + L2 多盘条带 NVMe + 集群一致性哈希 `kvcache_master` 与单边 RDMA/多流 TCP P2P）。

**FBD (FStore Block Device)** 补齐了生态中最关键的**高性能分布式块存储（Block Storage）**拼图，并通过 **Log-Structured 不可变物理切片模型**将 `FStore` 的追加写高吞吐优势与 `kvcache` 的不可变多级/P2P 缓存能力天然融为一体。

---

## 2. 总体架构图

```mermaid
flowchart TD
    subgraph Compute["计算 / 虚拟化 / 容器节点 (Host / Hypervisor / K8s Worker)"]
        VM["QEMU / Cloud-Hypervisor / fio (nbd://)"]
        CSI["K8s CSI / 数据库引擎 (libfbd / libfbd_c)"]

        VM --> NBD["FBD NBD Server (Fixed Newstyle TCP/Unix)"]
        CSI --> CAPI["FBD C++20 SDK & C ABI"]

        NBD --> VolEngine
        CAPI --> VolEngine

        subgraph VolEngine["FBD Volume Engine (libfbd C++20)"]
            Fencing["Volume Lease & Epoch Fencing"]
            WriteBuf["Region Write Coalescer & Flush Barrier"]
            ExtentResolver["CoW Extent Resolver (Active -> Parent Snapshot DAG)"]
            CacheBridge["Immutable Slice / CAS Cache Bridge (IBlockCache)"]
        end

        subgraph KVCacheTier["kvcache 多级缓存运行时 (libkvcache)"]
            L1["L1 Aligned DRAM & 同机多虚机 POSIX SHM"]
            L2["L2 本地 NVMe 条带 (O_DIRECT / io_uring + CRC32C 自愈)"]
            P2P["集群 P2P 数据面 (RDMA Verbs / 4-Stream TCP)"]
        end

        CacheBridge --> L1
        L1 --> L2
        L1 <-->|"跨节点 Golden Image / Clone 块共享"| P2P
    end

    subgraph Control["无状态后台维护与协调面"]
        Worker["FBD Maintenance Worker (Segment Compaction / Hot->EC Tiering / Blob GC)"]
        KVMaster["kvcache_master (分片一致性哈希块目录 + 主备反熵)"]
    end

    subgraph FStoreCluster["FStore 分布式存储底座"]
        FMaster["FMaster (拓扑 / 10M PG / Space 管理)"]
        FMeta["FMeta Shards (vol:* 控制域 & rgn:* LBA Extent 条件写 + Lease)"]
        FServerHot["FServer Hot Space (3 副本 NVMe Append-Only -> Frozen Chunks)"]
        FServerCold["FServer Cold EC Space (RS 4+2 / 8+2 冷快照数据段)"]
    end

    P2P -.->|"块位置注册与路由"| KVMaster
    VolEngine -->|"单 route_key CAS / Lease / 快照元数据"| FMeta
    VolEngine -->|"顺序追加 Segment & 直读 Frozen Slice"| FServerHot
    VolEngine -->|"冷快照回源"| FServerCold
    Worker --> FMeta
    Worker --> FServerHot
    Worker --> FServerCold
```

---

## 3. 核心设计机制

### 3.1 Log-Structured 块映射（将随机写转化为顺序 Chunk 追加）

传统块设备的 4 KiB 随机原地覆写（In-place Overwrite）在分布式多副本与纠删码下会产生严重的写放大与锁争用。FBD 采用**全日志结构化（Log-Structured）**数据通路：

1. **4 KiB 逻辑块对齐**：卷容量与所有底层状态机严格以 `kBlockSize = 4096`（4 KiB LBA）为最小寻址粒度；未对齐的用户态缓冲读/写由 SDK 内部通过 Read-Modify-Write 安全对齐（NBD 宣告 `minimum_block_size = 4096, preferred = 65536`）。
2. **Region 独立分片（默认 `64 MiB` = `16,384` LBAs）**：
   - 一个 `1 TiB` 的云盘自动切分为 `16,384` 个 `64 MiB` Region（`rgn:<vol_id>:<region_idx>`），均匀打散到 FMeta 所有分片上。
   - 单个 Region 内的并发随机写在客户端 `WriteBuffer` 中按相邻 LBA 自动合并（Coalescing）为大块连续 Payload，一次 `Append` 写入活跃 FStore Segment Chunk，并在 `Flush`（或缓冲达阈值）时通过**单次 `ConditionalWriteKV`** 原子更新该 Region 的 Extent 树。
3. **CRC32C 端到端数据完整性 + 256-bit 内容指纹**：
   - 每个写入的物理 Extent Slice 计算硬件加速友好的 `CRC32C` 校验码与 `256-bit ContentHash`，持久化在 Extent 元数据中。
   - 读取时（无论来自 `kvcache` 还是 `FStore`）强制校验 `CRC32C`；若本地缓存块损坏自动剔除并回源 `FStore` 修复。
   - 全零写入（或 `NBD_CMD_WRITE_ZEROES` / `NBD_CMD_TRIM`）直接编码为**零物理分配的 `ExtentKind::kZero` / `ExtentKind::kHole` 元数据记录**，不占用任何 FStore 带宽与磁盘空间，读出时在内存瞬时清零。

### 3.2 单写者 Epoch + Lease Fencing（彻底杜绝脑裂）

云盘在宿主机宕机切换、K8s Pod 漂移或 QEMU 热迁移时，必须严格防止旧节点上的滞留 I/O 覆写新节点写入的数据：

1. 客户端以 `OpenMode::kReadWrite` 打开卷时：
   - 向 `vol:<vol_id>` 申请 FMeta `Lease`（获得 `(lease_id, generation)`）；
   - 在 `vol:<vol_id>` 上执行 CAS：递增 `writer_epoch = prev_epoch + 1`，记录当前 `active_lease_id`、`active_lease_gen` 与 `owner_session`。
2. 每次向 `rgn:<vol_id>:<region_idx>` 提交 Extent 或 `Trim` 时：
   - 请求携带 `LeaseGuard{lease_id, generation}`（若与 `vol` 同分片或后端支持）以及 Region 头部的 `writer_epoch` 校验：若新写者已接管卷并在该 Region 写入更高 `writer_epoch`，或控制面已推进 `vol.writer_epoch`，旧写者在下一次心跳/提交时立即收到 `ErrorCode::kFenced` / `ErrorCode::kLeaseExpired` 并主动熔断拒绝后续写操作。
3. 只读打开（`OpenMode::kReadOnly`）或打开不可变快照（Snapshot）无需独占锁，支持**千节点并发无锁直读**。

### 3.3 $O(1)$ 秒级快照与任意深度 Writable Thin Clone

由于 FStore Frozen Chunk 中的历史物理切片永不原地修改：
- **创建快照（`CreateSnapshot`）**：只需先把当前脏缓冲 `Flush` 落盘，随后在 `vol:<vol_id>` 控制域内通过单次 CAS 冻结当前 `seq_gen` 记录为 `SnapshotInfo{snap_id, commit_seq, size_bytes}`——耗时 `< 2 ms`，$O(1)$ 零数据拷贝。
- **可写薄克隆（`CloneVolume`）**：以任意父卷的指定 `(parent_vol_id, parent_snap_id)` 作为基线创建新卷 `child_vol_id`。
  - **读取路径（Lazy Parent Chain Resolution）**：先查子卷对应 Region 的 ExtentMap：
    - 若命中 `kData` -> 直接读物理切片（经 `kvcache` 加速）；
    - 若命中显式 `kZero`（子卷主动执行过 `Trim` 或 `WriteZeroes` 覆盖了父卷数据！）-> **直接返回全零，绝不穿透回父快照导致旧数据复活**；
    - 若未覆盖（Unmapped / Inherited）-> 递归沿父快照链 `(parent_vol_id, <= parent_snap_commit_seq)` 查找，直至根快照或返回稀疏全零。
  - **写入路径（Copy-on-Write）**：新写入直接追加至子卷自己的活跃 Segment Chunk，仅在非 4KiB 对齐写时才按需读取父快照对应 4KiB 块做 RMW。

### 3.4 在线垃圾回收（Segment Compaction）与冷热分层

随着随机覆写与快照删除，早期 Segment Chunk 中部分切片被新版本覆盖而失效：
- `MaintenanceWorker` 扫描卷的活跃 Region Extent 引用集，统计每个 Frozen Segment Chunk 的**有效字节率（Live Ratio）**。
- 当 `live_ratio < compaction_threshold`（默认 `0.5`）且该 Chunk 未被任何存活快照引用时：
  1. Worker 读取仍存活的少量物理切片，打包写入新的紧凑 Compacted Segment Chunk 并 `Freeze`；
  2. 对相关 Region 执行单组 `ConditionalWriteKV`：**严格比较目标 LBA 当前仍指向旧 `(chunk_id, offset, gen)`**（若期间前台业务恰好覆写了该 LBA，则安全跳过该 LBA，绝不回退前台新数据！）；
  3. 将完全零引用的旧 Blob 投递至 `gc:<bucket>` 执行 `DeleteBlob` 释放 FStore 物理空间。
- 对超过冷阈值的只读快照 Segment，Worker 可透明迁移至 FStore 原生 `RS 4+2` Cold EC Space，将存储成本从 `3.0x` 降至 `1.5x`。
