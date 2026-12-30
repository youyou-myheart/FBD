# FBD (FStore Block Device)

面向云原生虚拟机（QEMU/KVM）、容器持久化卷（Kubernetes CSI）、AI 模型权重/容器镜像秒级克隆与低延迟数据库的分布式云块存储系统，构建于 **[FStore](https://github.com/youyou-myheart/FStore)** 分布式存储底座与 **[kvcache](https://github.com/youyou-myheart/kvcache)** 多级内容寻址/P2P 缓存生态之上。

## 核心架构定位

- **Log-Structured 4 KiB 块引擎 + 单 `route_key` 线性扩展**：
  - 将可变逻辑块地址（LBA，`4 KiB` 扇区对齐）映射至 FStore 不可变 `Append-Only -> Frozen` 数据段（3 副本 NVMe 热池 + RS `4+2` 纠删码冷池）。
  - 卷地址空间按固定 `Region`（默认 `64 MiB`）划分为独立 FMeta `route_key`，读写、`Flush`、`Trim/Discard`、`WriteZeroes` 与 Region Compaction 全程无需跨 Shard 事务，单卷元数据 IOPS 随 FMeta 分片线性扩展。
- **单写者 Epoch/Lease Fencing 防脑裂 + 秒级 CoW 快照与可写 Thin Clone**：
  - 独占读写挂载通过 FMeta `LeaseGuard` + 单调递增 `writer_epoch` 强隔离，阻断虚机热迁移或网络分区下的旧节点幽灵写。
  - 基于不可变 Frozen Extent 的 $O(1)$ 零拷贝一致性快照（Snapshot）、任意深度可写薄克隆（Writable Thin Clone，按需 Lazy CoW 回源父快照链）、稀疏分配（Thin Provisioning）与在线扩容。
- **原生融合 `kvcache` 多级分布式缓存生态**：
  - 利用 Log-Structured 物理切片天然不可变（WORM）特性，以**物理切片键 / 内容哈希键（CAS）**直接对接 `libkvcache`（**L1 4KiB 对齐内存 / 同机 POSIX 共享内存 SHM + L2 本地 NVMe `O_DIRECT`/`io_uring` + 跨节点 `kvcache_master` P2P RDMA/TCP**）。
  - **零缓存失效风暴**：LBA 覆写或 `Trim` 仅推进 FMeta 元数据指针，无需跨节点广播失效；千节点并发拉起同一 Golden Image Thin Clone 时自动命中同机 SHM、本地 NVMe 与集群 P2P 内存池，并支持 `.kvpack` 镜像冷启动预热。
- **标准块接入协议规划**：
  - **C++20 原生 SDK（`libfbd`）** 与 **稳定 C ABI（`libfbd_c`）**：面向 QEMU / vhost-user-blk / SPDK / CSI 插件零拷贝直连。
  - **Linux NBD / ublk 前端**：兼容标准 Network Block Device 协议与用户态块设备驱动，支持 `nbd-client`、`qemu-img` 与 `fio` 直接挂载。

## 设计文档

- [系统总体架构与数据路径设计](docs/architecture.md)
- [元数据 KV Schema、Region 分片与 Fencing/CoW 协议](docs/metadata_schema.md)
- [`kvcache` 多级缓存、CAS 去重与集群 P2P 预热集成设计](docs/kvcache_integration.md)
- [工程协作约定](AGENTS.md)

## 规划目录结构与里程碑

```text
FBD/
├── AGENTS.md                # 架构边界与工程协作准则
├── README.md                # 项目概览与架构索引
├── docs/                    # 总体架构、FMeta Schema 与 kvcache 生态协同设计
├── proto/                   # (规划) 卷、快照、Region Extent 与控制面协议定义
├── include/fbd/             # (规划) 公开 C++20 API 与稳定 C ABI
├── src/
│   ├── common/              # (规划) Status/Result、Big-Endian 键编码、CRC32C、4KiB 对齐 BufferPool
│   ├── backend/             # (规划) IMetaStore / IChunkEngine 抽象、单组 CAS 内存后端与 FStore 适配层
│   ├── cache/               # (规划) IBlockCache 抽象与 libkvcache 原生适配层
│   ├── meta/                # (规划) VolumeCatalog、Lease Fencing、Snapshot 与 Thin Clone 元数据引擎
│   ├── block/               # (规划) Log-Structured 块数据面（Write Coalescer、CoW 读链、Flush/Trim）
│   ├── nbd/                 # (规划) 标准 NBD / ublk 块设备接入前端
│   ├── worker/              # (规划) Segment Compaction、Hot->Cold EC 降冷与孤儿 Blob GC
│   └── cli/                 # (规划) 统一命令行工具 (fbd)
├── tests/                   # (规划) 单元测试、Fencing/故障注入与 FStore + kvcache 联调验收
└── benchmarks/              # (规划) 4KiB 随机 IOPS、顺序带宽与 Thin Clone P2P 缓存命中压测
```

- **M1 — 核心抽象与单机参考底座**：`IMetaStore` / `IChunkEngine` / `IBlockCache` 接口契约、严格单 `route_key` 内存后端、Region Extent 状态机与单测基线。
- **M2 — Log-Structured 块引擎与快照/克隆**：4 KiB 对齐读写、Write Coalescing、`Flush` / `Trim` / `WriteZeroes`、Epoch/Lease Fencing、CoW Snapshot 与 Writable Thin Clone。
- **M3 — `FStore` 与 `kvcache` 真机集成**：对接 FStore `DistributedClient` / `SpaceClient` 与 `libkvcache` 多级缓存（L1/SHM/L2 NVMe/P2P + `.kvpack` 预热）。
- **M4 — 标准块前端与后台运维闭环**：NBD / C ABI / CLI 接入、在线无锁 Segment Compaction、Hot → Cold EC 分层与集群级故障注入验收。
