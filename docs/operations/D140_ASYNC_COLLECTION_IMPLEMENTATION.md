# D140 实施规格：云端持续采集、Windows 异步审核结算

- 日期：2026-12-20
- 状态：基础架构设计封版；现有实现、后续迁移及真实验收见 [运行手册](D140_RUNBOOK.md) 与 [元爬虫有效性审计及迁移规格](D140_META_DISCOVERY_MIGRATION.md)。后者覆盖本文旧待审迁移要求，优先接通真实来源供给。
- 基线：`perf/d139-fleet-architecture` / `3a75bff4ae3e5315afe1e08128da4c168958476d`
- 目标：保持竞赛证据口径与已确认历史收益，移除跨云协调放大；以真实净 EED 和单位成本验证生产价值。
- 部署边界：公开仓库只提交代码、规格、合成测试和脱敏汇总；生产数据、凭据、地址、旧库、证据原件及工作目录留在部署侧，由用户执行上线。本文没有改动生产或计算新增 EED。

## 1. 冻结目标与约束

用户确认 GCP 使用 pd-standard，Windows 经常关机。D139 来源 Hub 在 2026-12-19 后续快照中 I/O wait 为 59.0%；期刊切换后 900 秒成功 156 版次，来源链另一个窗口 AWS 1 与 SY2 合计 1,523 次 HTTP 206，观察净 EED 增量为 0。上述窗口不同，不能据此计算期刊 EED 转化率。D124 曾报告 2,639 份缺核心年度键的待审核记录，当前数量、保管位置和潜在收益需按真实快照重新核对。

目标系统以三个持续在线的云端采集节点获得可复核的历史材料，以本机计算资源做批量审核和结算。GCP 只持有轻量调度、提供方预算、批次目录和持久确认。Windows 离线只延迟本地消费与结算；在云端磁盘、来源供给、服务规则和预算允许时采集继续运行。

| 项目 | D140 固定边界 |
| --- | --- |
| 在线任务权威 | GCP Frontier，一个轻量持久库 |
| 采集数据面 | Azure、AWS 1、SY2；直接读取合法来源、流式提取、独立 Outbox |
| 结算权威 | Windows，单一 A 写入者，复用 B/规则/计分与结算实现 |
| 接口 | 4 个业务接口；另有只读文件传输和可选只读健康检查 |
| 云端 Worker | 同一份源码、通过配置声明能力和资源 |
| 数据传输 | Windows 上线后直接并行拉取各 Outbox；默认单程证据包 |
| 中转、桥接、独立期刊调度 | 试点通过、状态保全、完成切换后退役 |
| GCP 数据面 | 不承载生产 Outbox、原件、重解析、全量 B/A 或结算 |
| 备份 | Windows 权威资产版本化异地备份；Azure 为初始候选 |
| 长期原件 | 完成提取及证据保全后释放；只保留必要证据、收据、可复核定位 |
| 调度方法 | 来源优先级 + 预算 + 可运行能力 + 背压；在线 LP、通用工作流平台和全面数据库迁移不进入 D140 |

持续采集不等于无限吞吐：Outbox 满、来源耗尽、提供方限制、磁盘/内存压力均可使 Worker 等待。系统应清楚显示等待原因，不能用心跳或请求数代替业务进展。

## 2. 目标拓扑与数据所有权

```mermaid
flowchart TD
    S["档案源 / 期刊 / 索引 / 其他历史材料"]
    F["GCP：轻量 Frontier / 预算 / 批次确认"]
    W1["Azure：Worker + Outbox"]
    W2["AWS 1：Worker + Outbox"]
    W3["SY2：Worker + Outbox"]
    S --> W1
    S --> W2
    S --> W3
    F <-->|批量领取、报告、清理确认| W1
    F <--> W2
    F <--> W3
    P["Windows：拉取器 / Inbox"]
    P <-->|目录 / RECEIVED| F
    W1 -->|只读拉取| P
    W2 -->|只读拉取| P
    W3 -->|只读拉取| P
    P --> V["并行提取复核、B 精确差集、证据审核"]
    V --> A["单一结算写入者：A + 回执"]
    A --> C["异地冷备：Azure 或已授权对象存储"]
```

- Frontier 库拥有任务身份、执行资格、粗粒度租约、提供方预算、完成范围、批次目录与 RECEIVED/CLEANED 状态。它不裁决年份和 EED。
- Worker 拥有正在处理的输入、局部读取进度、未交付证据包、待重放报告和清理确认小日志。它不拥有 A，不依赖 Windows 在线，不同步其他 Worker 的内部状态。
- Windows Inbox 拥有已经持久接收的完整证据包、接收收据、处理游标及审核状态。最终 A、审核证据、规则版本和结算回执仅由本机权威写入者发布。
- 冷备持有不可变快照/增量以及校验清单，是恢复材料，不是第二个在线权威。

## 3. 复用现有代码，限定新增实现

实施者先读 [AGENTS.md](../../AGENTS.md)、[D139 README](../../README.md)、[竞赛材料](../competition/README.md)及[当前证据总表](../CURRENT_EVIDENCE_AND_DECISIONS.md)。接口名称以下为 D140 规格，尚非已存在的命令。

| 工作 | 当前可复用位置 | D140 改造 |
| --- | --- | --- |
| 来源发现、范围与任务准入 | `source_frontier`、`source_watch`、`source_pages`、`source_queue` | 沿用具体来源身份、历史范围、现有发现入口；将获准的粗粒度任务提供给轻量 Frontier |
| 采集及解析 | [source_worker.py](../../src/creeperman/source_worker.py) 的能力声明、获取、`_parse_job` 等；已有各格式适配器 | 复用解析核心与验证逻辑；把逐请求远程协调、边缘审核、原 Hub 交付替换成局部有界执行和证据包；禁止复制出新的角色专用源码 |
| 服务规则 | [source_network.py](../../src/creeperman/source_network.py) | 保留 robots、实际主机/服务政策、Retry-After、预算、退避和请求成本对账；按粗粒度任务预授权，不以更换出口绕过限制 |
| 文件交付 | [replica_transfer.py](../../src/creeperman/replica_transfer.py)、`replica_inbox`、现有 HTTP/SFTP、[每盘副本说明](../DISK_LOCAL_BASELINE.md) | 复用内容寻址、摘要、收妥回执及原行语义；CDXJ B 残差包不能直接替代通用未定年证据包 |
| B 精确查差 | `baseline_index.py`、`parquet_difference.py`、DuckDB、[本机批处理](../LOCAL_NODE_DEPLOYMENT.md) | Windows 按现有适用路径批量计算；不新增哈希数据库或云端 B 分发 |
| 审核及补证 | `source_review`、`source_evidence_routing`、`source_evidence_workplan`、`source_directory_rules` | 接收端适配为既有 observation/parser/sidecar 契约，保留逐项缺口及重审能力 |
| 结算 | [source_settlement.py](../../src/creeperman/source_settlement.py)、现有 `settle --reviewed` | 复用实际审核与结算；绑定最新 A、B 和计分身份；单一写者批量发布 |
| 期刊 | [periodical_fleet.py](../../scripts/d139/fleet/release139/periodical_fleet.py) 及现有版次解析器 | 试点通过后仅保留采集/解析/版次语义，接入普通任务与 Outbox |
| 运维 | 现有服务管理、门户及遥测 | 角色改成配置；本机门户变成可选监视端，保留前台内存保护 |

建议实现仅增加四个职责的薄适配层（文件名可按现有包结构调整）：frontier、worker 的批量执行适配、outbox/inbox、local consume。优先复用标准库 sqlite3、现有 zstd 支持或明确的固定依赖、现有传输栈。不要把 D139 全套 Hub 再包一层后仍在每个 Range 请求上远程写入。Temporal 保留已有显式本机批处理用途，本轮不扩展为新的跨云控制面。

## 4. 任务、批次与持久状态

### 4.1 任务身份

粗粒度任务以具体原件或可独立处理的范围为单位：例如一个 CDXJ 分片、一个期刊版次、一个明确成员、一个分页区间。任务身份绑定：

```json
{
  "task_id": "sha256-of-canonical-task-description",
  "source_id": "stable-source",
  "origin_family": "source-family",
  "object_identity": "versioned-object-or-capture-identity",
  "scope": {"kind": "shard", "value": "shard-001"},
  "parser_version": "parser-fingerprint",
  "provider": "approved-provider",
  "capabilities": ["cdxj"],
  "priority": 0,
  "not_before": "UTC timestamp"
}
```

采用现有身份规范与版本绑定；对象标识须能区分真实内容变更、不同版次与不同来源关系。历史完成名单以 (object_identity, exact_scope, parser_version, source/qualification contract as applicable) 为核心，不按馆藏名称永久跳过。明确完整空范围可以关闭，超时、限流、损坏、截断、部分覆盖、缺解析器、缺证据分别保存。解析器升级只重新开启实际受影响的范围；规则升级优先复用保留证据重审。

### 4.2 批次身份

一个 task 可以产出多个不可变子批次。逻辑任务与物理尝试分离；建议采用 `batch_id = SHA256(canonical(task_id, attempt_id, subbatch_index, payload_sha256))`，具体 canonical 编码固定为 UTF-8、排序键、无空白的 JSON，并在测试中验证。payload_sha256 对实际压缩字节计算。重报使用原始 batch_id 和已落盘的相同字节；重跑可能产生不同批次，但本机按来源记录身份与最终 exact hostname-year 再去重。

每批 manifest 绑定 batch_id、node_id、task_id、attempt_id、subbatch_index、payload_sha256、compressed_bytes、uncompressed_bytes、record_count、schema_version、覆盖范围与 cursor。完整性校验冲突必须进入隔离，不能用同一 ID 覆盖不同内容。

### 4.3 两个小状态机

任务状态：READY → LEASED → PRODUCED；另有 DEFERRED、BLOCKED、明确的 TERMINAL（完整结束、不可执行等原因分开）。LEASED 到期且允许重试时返回 READY；PRODUCED 表示指定范围已完成并有持久报告及相应批次清单，不等于 Windows 已接收。部分报告保留精确范围和 next_cursor，只调度剩余范围。合法零结果也必须报告覆盖、完成原因与成本。

批次状态：PENDING → RECEIVED → CLEANED。PENDING 表示 Worker 已持久化且向 Frontier 报告证据包；RECEIVED 表示本机已持久接收；CLEANED 表示 Worker 自主清理并回报确认。SETTLED 是 Windows 的独立消费事件，不进入 GCP 批次状态机。PENDING 丢失时保留丢失诊断与精确重算任务，不能伪造接收状态。

建议轻量 SQLite 存储如下逻辑记录；复用合适已有表或通过简单新库承载，避免另建并行在线权威。

| 表/记录 | 主要字段及索引 |
| --- | --- |
| tasks | task_id PK、输入与范围、priority、not_before、state、current_attempt、lease_until、coverage/next_cursor；索引 (state, not_before, priority) |
| attempts / provider_budget | attempt_id PK、task_id、node_id、grant_id、截止时间、预留与实耗、结果；按 provider 与预算窗口索引；一个授权所有者 |
| batches | batch_id PK、node_id、task_id、attempt_id、sha256、bytes、count、state、receipt_id、reported/received/cleaned 时间；索引 (state, node_id, batch_id) |
| operation receipts | node_id/consumer_id + request_id 唯一、请求摘要、返回或已接受结果；重复调用保持原有业务效果 |

同库内在短事务完成领取/预算预留、报告/覆盖更新、ACK/状态更新。WAL + FULL 同步，低频批量提交，查询有索引，避免下载或网络调用持写锁。外部文件不进入 GCP SQLite。启动时只恢复未完成记录；巡检不做周期全表汇总。历史收据归档/压缩须保留核对身份和去重所需的最小事实，不能靠清空表实现减负。

## 5. 四个业务接口（D140 v1）

建议保留受保护 HTTPS JSON，现有 Tailscale ACL/认证机制迁移为节点级身份。仅 Windows 消费者角色可确认 RECEIVED；Worker 仅报告、领取、自主清理其本地批次。所有状态变更带持久生成的 request_id；服务核对请求摘要，冲突拒绝并留诊断。时间使用 UTC 与服务端时钟；请求限制、分页和响应字节上限均配置。

### 5.1 POST /v1/claim_batch

请求示例：

```json
{
  "request_id": "claim-0001",
  "node_id": "aws1",
  "limit": 1,
  "capabilities": ["cdxj"],
  "available_outbox_bytes": 157286400,
  "available_scratch_bytes": 67108864,
  "cleaned_batches": [
    {"batch_id": "B0", "sha256": "digest", "receipt_id": "R0"}
  ]
}
```

响应：

```json
{
  "tasks": [
    {"task_id": "T1", "attempt_id": "A1", "lease_until": "UTC timestamp",
     "scope": {"kind": "shard", "value": "shard-001"},
     "grant": {"grant_id": "G1", "provider": "provider",
               "requests_max": 16, "bytes_max": 33554432,
               "expires_at": "UTC timestamp"},
     "output_max_bytes": 33554432}
  ],
  "acked_batches": [
    {"batch_id": "B1", "sha256": "digest", "receipt_id": "R1"}
  ],
  "cleaned_accepted": ["B0"],
  "retry_after_s": 60
}
```

先处理 cleaned 回执，再按可行能力、来源规则/预算、not_before 和磁盘声明选择任务。示例数值是试点参数，不是提供方授权或全局生产限额。旧请求重放保持领取身份，避免重复租约；ACK 列表可随当前已确认状态按固定上限分页返回，未清理项下次继续返回，避免固定头部造成饥饿。服务端拒绝越权节点和身份冲突。

**limit=0 是必要契约**：不分配、不扩大预算，仍进行 cleaned 上报、acked_batches 查询。软上限暂停、无可领取任务、Windows 离线和正常闲置时继续低频调用；初始间隔 30–60 秒并带抖动，遵守服务 Retry-After。正在执行长任务可用同一路径低频对账、必要时按合法预算续期；无须新增心跳业务接口。

### 5.2 POST /v1/report_batch

请求包含 request_id、node_id、task_id、attempt_id、grant_id、已完成的精确范围、next_cursor、outcome、实际请求/字节/错误和退避信息、零个或多个批次 manifest。结果区分 complete、partial、retry、blocked、terminal，并附原因。只有本地压缩包和 manifest 已经持久发布后才能上报。重报返回既有回执。可在单次提交多个子批次与成本汇总，避免每次 HTTP 请求远程写入。

事务中验证 attempt/授权、批次身份、状态、覆盖范围，登记新批次并更新有效任务进度。租约已过期的晚到结果允许登记为可供本机复核的证据（显式 late 标记），但不得覆盖当前 attempt 的所有权、完成范围或预算；只有核验一致的覆盖事实才可合并。实际已经发生的旧授权成本仍须对账。未知请求结果保留预留/诊断，不把失联当作零成本，重新发放受真实 provider 配额限制。

Worker 在报告响应丢失时重放同一报告；重启扫描已发布但未登记的 Outbox manifest 并补报。部分范围与空包的报告也必须持久确认。可以在响应顺带返回 ACK 和 cleaned 结果。

### 5.3 GET /v1/list_pending

仅授权 Windows 消费者。按确定游标分页列出 PENDING 批次的 node_id、batch_id、压缩长度、摘要、记录数、schema、任务范围和只读拉取位置。游标/索引允许重复扫描；本机按 batch_id+sha256 幂等接收。GCP 不下载、复制或代理数据。节点地址取自受控配置/注册表，不能由任意报告提供 URL 指向未经授权的主机。

节点不可达时 Windows 保留 pending，稍后再拉。确认包已不存在须进入异常对账（区分已收妥、待清理、丢失或未报告），不能依据一次 404 自动标记 RECEIVED。

### 5.4 POST /v1/ack_batch

Windows 请求可批量包含 batch_id、node_id、sha256、receipt_id、持久化时间及耐久性策略标志。服务验证调用者角色、已登记的包身份和摘要，以短事务写入 RECEIVED；重放返回同一事实。成功仅表示接收权威确认，不授予年度资格、不增加 EED。ACK 响应丢失时 Windows 使用本地收据重放；即使先处理了后续结算，也保留接收身份。

GCP 在后续 claim/report 响应中持续向对应 node_id 下发 RECEIVED；Worker 清理后上报 cleaned_batches，GCP 才置 CLEANED。CLEANED 记录从常规 ACK 列表排除，但保留最小归档身份及收据，支持重复 cleaned、晚到 ack 和历史核对。任何 API 均不能依据错误摘要、错误节点或单纯 HTTP 成功改变所有权。

### 5.5 文件只读面

每个 Worker 提供只读 GET/HEAD（或现有只读 SFTP），按已发布 batch_id 读取已登记文件，固定大小流式块，校验允许的路径与身份。拒绝外部 DELETE/PUT、目录遍历、任意路径访问和未完成 .part 文件。数据服务仅在受控 tailnet 可访问，配置超时、连接数和请求体限制；密钥和地址不提交 Git。Windows 并发拉取按节点限额控制，必要时 Range 续传是后续实测优化，MVP 直接重拉有限大小包。

## 6. Outbox：生产、确认与清理

```mermaid
sequenceDiagram
    participant W as Worker
    participant G as GCP
    participant P as Windows
    W->>W: 生成子批次并持久发布
    W->>G: report_batch(manifest)
    Note over W,P: Windows 关机期间可继续生产，受容量约束
    P->>G: list_pending
    G-->>P: 位置、长度、摘要
    P->>W: 只读拉取
    W-->>P: 压缩包字节
    P->>P: .part / 校验 / 刷盘 / 原子发布 / 收据
    P->>G: ack_batch(RECEIVED)
    W->>G: claim_batch(limit=0 或 >0)
    G-->>W: acked_batches
    W->>W: 持久记录清理许可 / 自主 unlink / 记录完成
    W->>G: claim_batch(cleaned_batches)
    G-->>W: cleaned_accepted
    P->>P: 独立审核与结算
```

### 6.1 Worker 发布与恢复

同卷工作区按批次写临时文件，计算压缩字节 SHA-256、长度、记录数，完成压缩流后 flush/fsync，原子发布不可变文件；再持久发布 manifest/本地报告日志。Linux 对创建、rename 和 unlink 的目录变更采用适当目录同步。文件完整发布与 manifest 存在是对外提供的前提。重启发现 .part 时按真实输入边界恢复或释放；孤立完整包若无法核对 manifest，进入隔离而不是当作已提交。临时原件在所需证据和覆盖/成本收据持久化且无后继依赖时释放。

清理必须满足本地包身份与 GCP 返回的 node_id、batch_id、摘要和 receipt_id 一致。先持久保存清理授权，再执行 unlink（同时处理无活跃读句柄或暂缓）、同步目录并记录 cleaned 待报。若在 unlink 后、报告前断电，重启根据授权记录和文件不存在这一事实补报；未经合法授权的文件丢失则记异常。只有 GCP cleaned_accepted 后才压缩/删除相应本地小日志。重复 ACK 或 cleaned 无副作用。GCP 不直接远程删除文件。

### 6.2 容量准入与背压

令 U 为已用 Outbox 字节（包含已发布及计入的临时输出），R 为尚未消耗的在途输出预留，D_j 为新任务允许的最大输出，S/H 为软/硬阈值：

`U + R < S && U + R + D_j <= H`

同时检查真实文件系统剩余空间，扣除操作系统/日志/备份安全余量、临时原件、解压工作区和其他在途预留。U/R 按同一锁或单个本地调度者更新，写入实际字节时从 R 转入 U，避免重复计算。D_j 是必须执行的输出预算，不是无约束均值；超预算时在可恢复的记录/成员/分页边界发布当前子批次、保存 next_cursor 并报告 partial。不能切断单条记录、任意截断压缩流或假称 EOF；不可独立续读的输入按完整对象或已支持的原生边界处理，必要时保留有界输入或停止重派。大容器继续用已有最小 Range/成员恢复能力，远程状态仅在有意义的子批次 flush 或任务结束时更新。磁盘突发消耗、第三方进程或介质故障仍可能触发 ENOSPC；保留可验证的完成部分，不伪造完整，降并发/暂停并等待恢复。

| 节点 | D124 历史剩余磁盘 | 初始软/硬上限 | 初始角色 |
| --- | --- | --- | --- |
| Azure | 23.35 GiB | 3 / 4 GiB | 轻量文本/元数据、Outbox、冷备候选 |
| AWS 1 | 5.41 GiB | 350 / 500 MiB | 轻量流式采集 |
| SY2 | 12.11 GiB | 1.5 / 2 GiB | 轻量采集、必要的有界 Range |
| GCP | 5.94 GiB | 0 / 0 | Frontier |

以上为试点初值，启动前重新测量真实余量；不把历史余额当现在值。容量不足自动缩减或暂停，不为新增任务移除操作系统安全空间。满软上限时仍执行 limit=0、清理和已预留任务收尾；释放至低于软阈值且满足新任务预算才恢复领取。

离线预算估计：T = C/r，r 为压缩证据真实字节/s，C 为可用缓冲。500 MiB 在 100 条/s × 60 B 时约 24.27 h；500 条/s × 80 B 时约 3.64 h；1000 条/s × 120 B 时约 1.21 h。参数是示例而非实测。三个节点的总硬配额约 6.49 GiB，独立背压，不能假设空间跨机共享。Windows 在线期间需要足够的接收吞吐和本地空间；长期稳定要求一轮上线能够消化上一轮积压及同时产生的新增数据。

### 6.3 Azure 的内存和磁盘保护

Azure 只有 1 GiB RAM；采集、只读发送和冷备共用资源。文件服务采用固定小块读写，例如初始 64 KiB，禁止一次读入整个压缩包。冷备复用 SFTP/rsync 等现有受控传输；MVP 每个方向初始一个连接、采集一个轻量任务，依据可用内存和实际 RSS/磁盘压力再提高。接收与冷备同时进行时优先保证已有证据交付、控制采集并发；冷备独立配额并计入真实磁盘余量，避免挤占 Outbox。测量峰值工作集而非假定 50 MiB 一定成立。

## 7. 证据包契约（NDJSON + zstd）

本轮默认单程压缩证据包。按实际编码测量压缩率；30–60 B/行不作为承诺。初始以 2,000 条、60 秒、最大压缩/解压字节及单条长度任一阈值触发 flush；建议试点上限 16 MiB 压缩、64 MiB 解压，按来源实测调整。独立的 manifest 绑定内容与覆盖身份，压缩数据为 UTF-8 NDJSON；第一行为 schema/header，后续为 observation。用流式解压和字节计数防止解压放大，验证完整 zstd frame、尾部、记录数、schema、行边界，拒绝残缺及超限包。

示例（实际字段映射应兼容现有正式 observation/sidecar）：

```json
{"type":"header","schema":"d140.evidence.v1","source_id":"ia-example","origin_family":"archive","object":{"identity":"versioned-shard","url":"https://example.org/shard","validator":"known-version-or-null","digest":null},"parser_version":"version","scope":{"kind":"records","start":0,"end":2000}}
{"type":"observation","h":"example.com","y":1998,"original":"http://example.com/","loc":{"kind":"cdxj","line":17},"ev":{"kind":"native_capture","timestamp":"19980512031400","status":"200","mime":"text/html","digest":"original-digest"},"raw":"original-record-or-bound-evidence"}
{"type":"observation","h":"another.example","y":null,"original":"http://another.example/","loc":{"kind":"page","page":4},"ev":{"kind":"unresolved_reference","date_role":"edition_hint","context":"literal nearby source text"}}
```

来源对象/版次、原始日期及角色、原 URL 或字面网址、物理行号/字节偏移/成员/页码、适用证据原文及必要元数据全部保留。CDX 保留 original、原生 timestamp、status、MIME、digest 及实际原行（可共享不可变证据对象并携带引用）；不预筛 200/HTML。目录或期刊需要明确的版次和条目语义；版权行、上传日期、普通外链、DNS 等不能自动授予网站年度。y=null 是合法待补证状态，不倒填年份、不猜测 www 或子域。日期字段、审核资格与查询假设分开；年份未知但有可信历史线索的原件可按已有有界 inspect 规则采集，不能恢复旧的循环准入阻断。

局部去重仅合并可证实同一来源、原件、记录位置与相同证据的重复观察；同一 (hostname,year) 的不同见证保留。已消费原件释放前确保现有审核/重审需要的证据被完整保留；若必要事实仅在原件且无法安全提取，则保留必要片段或记录待补证与缺口，不能把信息不完整标为已合格。候选中的 SEO、低质量内容、共享模板等按基线同口径处理，质量标记只用于诊断。Common Crawl 不进入候选；不从基线猜测主机。

两程键探针作为未来可选传输优化，D140 MVP 不实现新 /probe_keys。原 [EDGE_TRANSFER_DESIGN](../EDGE_TRANSFER_DESIGN_2026-12-01.md) 的 82.29% 是中心查 B/A、三份 CDXJ 本地模拟收发实验；不是边缘存 B 或期刊的实测收益。Windows 离线时任何采集路径不依赖探针响应。若以后启用两程，须保证原证据可补发、A 撤销恢复和快照绑定，不影响默认单程。

## 8. Windows 接收、并行处理与单一结算

### 8.1 接收器

本地工作区建议为用户指定的数据盘目录，不在 Git 中固定盘符：

```
work/d140/
  incoming/<batch_id>.part
  incoming/<batch_id>.ndjson.zst
  receipts/received/<batch_id>.json
  ready/
  evidence/
  settlement/
  backup-manifests/
```

启动先恢复未完成接收、已有收据、未 ACK 和待消费包，再拉取 GCP 分页目录。每次下载前检查本机剩余磁盘与未处理积压；初始每节点一个连接，可并行跨节点；固定块读取，禁止整包进内存。拉取步骤：

1. 按 manifest 写同卷 .part，限制实际字节数，增量 SHA-256。
2. 核对压缩长度、SHA-256、zstd 完整性、解压上限、记录数、必要 schema/身份字段。
3. 完成文件 flush/fsync（Windows 对应 FlushFileBuffers 或已验证实现），同卷原子 rename/replace 发布；禁止覆盖已有不同摘要的正式文件。
4. 采用 Windows/NTFS 支持并经故障测试的持久发布路径；rename 的原子可见性与断电耐久性分开验证。可复用现有已验证 Windows 原子文件辅助函数，不能仅用 Python os.replace 返回成功就宣称断电安全。
5. 持久写入 received receipt，绑定文件路径、批次、节点、摘要和接收策略。重启重新核验已发布文件后补建遗漏收据；正式文件+收据验证通过才进入下一步。
6. 调用 ack_batch。网络错误/响应丢失后重放同一 receipt。收到 ACK 后继续消费，不要求审核先结束。

.part 文件永远不能 ACK 或进入消费。MVP 重启时覆写未完成 .part 重拉；文件已发布但 ACK 未发，直接复用校验过的包；ACK 已发后则按持久收据恢复。磁盘故障保护按 §9；普通断电测试通过不等同于能承受 SSD 丢失。

### 8.2 本地计算

并行池从 Inbox 读取已发布的完整证据包，适配为现有解析/审核输入。先验证规范主机、来源和时间语义，再对具备年度键的记录批量精确扣 B，调用适用审核规则；未定年和缺证据走既有 evidence_gap/补证，不混入已裁决净键。可用 A 快照做提示或预筛，但保留足够证据应对 A 撤销/规则更新，最终由结算时最新 A 决定。

使用已有 baseline_index / DuckDB 的精确路径，小批与大批根据已测条件选择。已有本机 D120 24 进程取得 32 进程吞吐的 96.14%，这是旧混合基准；以较保守进程数起步，按实际 CPU/RSS、用户前台保护、磁盘吞吐和收益调整，无需开发在线优化器。并行进程只生成可校验的审核结果/待审侧车，不并发写权威 A。

### 8.3 单写者结算

令 Q 为当前已裁决合格的 exact hostname-year 集合，B 为冻结基线，A 为最新累计已接受集合：

```
delta = Q - (B union A)
A_next = A union delta
net_eed = sum(weight(k) for k in delta)
```

计分模型沿现有官方口径和身份校验；撤销沿既有独立规则/回执处理，不能把可撤销 A 当永久排除事实。批次读取绑定 rule version、authority、baseline/model 指纹、审核侧车摘要和当前 A 指针。单一结算写入者在提交边界复核最新 A，按既有幂等收据发布净增量和新指针。任务/证据包重放、同键多证据、并行审核顺序改变不重复计分。recorded 与 synthetic_fixture 完全隔离。未得到权威确认的候选、接收包、合格源内键分别报告，不冒充 EED。

证据和已确认回执达到保全条件后释放 Inbox 中不再需要的重复包和临时数据；审核缺口的证据可压缩保留，不因零收益自动丢失全部待审资产。

## 9. 轻量异地备份与耐久性

默认选择 Azure 独立受限冷备目录，若实际容量或可用性不满足，使用用户已授权的对象存储；不把数 GB 原件或 B 上传 GCP。B 可从已核验原竞赛包恢复，冷备保存其逐年摘要、审计/计分模型身份及恢复说明。

每轮结算完成后，产生不可变备份单元：A 增量/周期完整快照、已接受证据及其必要定位、结算回执、审核与规则版本、B/model/authority 摘要、上一版本与本版本摘要、需要保留的接收/审核收据。流式传输至临时文件、校验并原子发布；最后发布清单/指针。恢复时核验完整链及最新可用快照，不能用零账本覆盖现存 A。安排周期恢复演练，保持唯一活跃结算写入者。SQLite 使用安全在线备份或停写一致快照，禁止从活跃 WAL 仅复制主库。

耐久性等级明确区分：
- local-durable：本机持久落盘/收据验证后 ACK；云端可释放唯一副本，SSD 损坏仍有丢失未备份数据风险。可重取的普通来源默认使用此等级。
- offsite-durable：不可重取、昂贵或必须防本机磁盘丢失的证据，ACK 前先将必要批次异地持久化并核对摘要。无远端空间/连接时保留云端 Outbox，接受背压。接受证据与 A 的增量冷备是长期要求，不能以单独一份 hostname-year 文本代替。

定期报告最后备份版本、滞后时间、大小及恢复校验状态；冷备不是 GCP 任务协调的一部分。

## 10. 来源预算、失败恢复与最小调度

复用现有来源相关性、范围、服务规则和提供方预算账本的必要语义。同一 provider 只有一个活跃预算所有者（GCP 的轻量调度端），可以向不同 Worker 分配不重叠的合法范围和明确预算，禁止换 IP/账号/User-Agent 绕过全局限流。试点与旧生产并行时必须先隔离来源/配额，或暂停旧系统对应 provider 的请求；不要重复发放同一授权。

授权绑定实际来源、允许主机/服务、期限、请求数、字节数及 attempt_id；Worker 本地记请求与实耗，先持久预留/记录消耗（可合批预扣额度），不能因为重启重复使用额度。遇到 429、Retry-After、robots 或其他明确限制，立即停止对应范围的新请求并报告，中心冻结/调整后续发牌，短有效期和保守预算限制已下发额度；若服务政策要求更强同步，则改为单节点承担该 provider 或更小授权。未知响应/失联预算不能直接回收，按既有保守对账。到期后停止新请求，有限在途请求收尾并报告；不得以到期重领为由重复突破预算。普通小任务超时重跑；昂贵容器用现有独立成员/子批次游标。中间状态不再经 SY2/AWS 通知。

调度规则：在满足 not_before、能力、输入完整性、输出预算及 provider 可用授权的任务中按显式优先级和公平顺序选取小批；低密度元数据探索、已有待审补证和真实高收益来源按实际反馈调整。没有稳定实测前不自动按短窗口零 EED 永久关闭整个来源族。当前 scope 的完整空结果与探索不足应分别处理。

## 11. 实施顺序：先点火，再切换

### 01 历史冻结（先决条件，不做全库重写）

从 D139 的一致快照导出当前真实 A（完整累计集合及绑定版本，而非仅最近 delta）、对应接受证据和结算回执、已完成精确范围/解析器版本、未完成/失败范围和提供方成本/冷却。保留 GCP/Azure/各发送端旧库的只读一致快照，记录版本、摘要、来源和恢复方法；存放到用户实际可用磁盘，不要求所有旧库复制进小云机。若旧任务仍运行，使用数据库安全备份或短暂停写，不直接拷贝活跃 WAL 主文件。迁移清单记录无法读取的资产，不能凭 README 补造回执或合并不同账本数字。

按用户最新决定，D124 历史 2,639 份待审记录退出迁移必做范围；无需生成旧 workplan、迁移 parser/sidecar 或为其重新获取原件。已正式结算 A、必要证据与回执、已完成精确范围、有效来源研究知识及未决 provider 成本仍须保全。旧记录可留只读归档；不因舍弃未结算记录而补造完成/年度事实。新引擎初始跳过名单只采用已证实完整完成的具体范围。详见 [元爬虫审计与后续迁移规格](D140_META_DISCOVERY_MIGRATION.md)。

### 02 最小实现与隔离试点

按 §3–§9 接通一个已成熟解析器的来源路径；首选有明确原生时间字段、现有真实正收益对照与明确未消费范围的 CDXJ/索引。若实际未消费范围更适合期刊或目录且具备明确规则，也可选择该适配器；不得为了满足试验捏造高收益材料。具体选择依据已有来源总表和真实库存/权限，优先现存保留材料而非重复下载。

在 GCP 使用隔离试点任务库，在 Windows 使用隔离 Inbox/账本副本；新旧写者不共同写生产 A，试点不与旧生产重复领同一范围/预算。先离线重放历史正收益样本得到同样合格键、证据定位和净 EED（固定其旧 B/A 快照），再用合成故障测试。历史样本重放不计生产新增。

### 03 真实离线验收

使用允许的未消费真实来源，持久记录输入范围、配额、版本和当前权威 A；安排 Windows 关机/断网窗口，观察云端继续生成证据包，Outbox 达到软水位时仍进行 ACK 对账，不越硬水位。Windows 恢复后并行拉取、验证摘要、审核、结算、异地备份、云端清理。分别报告真实新增与零增原因。只有实际合格的 B/A 外键产生净 EED；没有净新增时交付真实漏斗、证据缺口和下一具体试验，不伪造正收益或盲目增加基础设施。

### 04 正式权威切换及退役

试点的正确性、离线恢复和成本门槛通过后，先暂停旧系统新领取/定时触发，排空/保全在途任务、预算和旧回执，核对最终 A 与试点使用快照之间的差量。停止旧结算写者并确认其不会自动重启；将最终完整 A/证据/版本导入 Windows，校验累计键、权重、摘要和可恢复备份，再允许本机写入生产 A。试点若已产生可采用证据，按最新 A 重新结算而非直接叠加旧试点分数。运行中只有一个权威；回退需暂停新写者、导出最新完整 A 及未交付状态、完成反向对账，禁止并行写入。

之后按已验证的新路径逐步迁移期刊、HTML、容器与来源发现：旧 Azure 转发、SY2 桥接及 AWS 恢复通知、独立期刊协调和发送服务、角色补丁依次退役；确认无依赖、无未决 ACK 和未对账请求后才删除无用运行文件。旧仓库历史与归档收据保留；不在活跃任务上直接删库或清锁。不需要为冻结旧结构编写全量兼容转换器。

## 12. 验收矩阵（写代码时实现，先合成再真实）

| 用例 | 注入/输入 | 必须观测的结果 |
| --- | --- | --- |
| 历史正例 | 固定历史 B/A、规则、已有 CDXJ/目录证据 | 合格键、证据定位、净 EED 与旧对照一致；生产贡献不变 |
| 领取响应丢失 | claim 已提交、客户端未收到 | 重放同 request_id，原 attempt/额度不重复发放 |
| 旧租约继续执行 | 到期后晚报告、新 attempt 已领取 | 新所有权不变；旧成本仍计；晚到证据独立保留 |
| 提取中断 | 写入部分 .part / 报告前断电 | 部分文件不可拉取；完整未报告包重启补报 |
| 报告响应丢失 | GCP 已登记批次 | 同 batch_id/hash 重放，无重复目录或覆盖 |
| Windows 离线 | 至少一个实际关机/断网窗口 | 有合法任务且容量足够时生产继续；GCP 无正文中转 |
| 拉取中断/损坏 | .part 中断、SHA/长度错误、zstd 截断 | 不 ACK、不消费；原 Outbox 保留 |
| Windows 发布后断电 | 文件发布前后、receipt 前后、ACK 前后 | 恢复核验并重放；未持久文件从未 ACK |
| ACK 响应丢失 | GCP 已置 RECEIVED | 重放与后续 claim 能获得同一确认 |
| Worker 清理中断 | unlink 前、后、cleaned 上报前后 | 授权可核对、重启补报、无误删；CLEANED 不继续出现在 ACK 列表 |
| 双水位 | 并发申请预算、慢消费者、ENOSPC | U+R 受控、暂停新领、limit=0 正常，释放空间后恢复；未完成范围不假称完成 |
| 输出超预算 | 高密度流/不可寻址容器 | 合法子批次与游标；不可恢复输入明确阻塞或有界重算 |
| 丢失 Worker 磁盘 | PENDING 包无法找回 | 记录丢失、精确补采或不可恢复原因，不伪造 RECEIVED |
| 年份证据反例 | y=null、版权年、日期冲突、非法截断 URL | 保留可用线索，不授予错误年份或虚构主机 |
| 同键异证据 | 两来源同 host-year、不同原生见证 | 保留必要见证，净 EED 只计一次 |
| A 更新/撤销 | 并行审核后 A 改变、重复包重放 | 最新 A 再核对；撤销可按现有规则重审 |
| 来源限流 | 429、Retry-After、robots、响应未知 | 停止对应请求/保留成本，禁止跨出口规避 |
| Azure 并发 | 拉取、冷备、采集并行 | 流式内存受控，无 OOM，压力下降后自动恢复 |
| 冷备恢复 | 本机测试状态丢失 | 从已核验的快照/增量恢复同一 A 与证据、回执；记录真实 RPO |
| 权威切换 | 旧账本最终增量、旧写者停机 | 新账本身份和累计一致，无第二个活跃结算写者 |

断电耐久性须区分进程 kill、模拟崩溃与真实主机断电；在可控试验目录运行，不在生产唯一副本上做破坏性测试。Linux/Windows 原生回归及现有 CI 均应通过；测试 fixture 不进入 recorded 账本。

## 13. 运行指标与通过条件

保留 D139 相同工作量对照，不开发复杂监控平台。事件使用 task_id、attempt_id、batch_id、node_id 及阶段耗时关联；跨机时间差仅在已校时条件下解释。按来源族、具体范围和版本统计：

| 类别 | 必报指标 |
| --- | --- |
| 采集 | 物理请求、实际字节、已覆盖范围/重复读取、成功任务、来源退避及解析失败 |
| 证据漏斗 | 原始观察数、唯一主机、已定年候选、B 外候选、审核合格键、A 外净键、净 EED；y=null 和证据缺口独立计数 |
| 传输 | 压缩字节/记录、待拉取年龄、Outbox 占用/预留、已接收/已清理包、重传成本 |
| 调度 | 单位完成任务控制 RPC、持久事务次数、领取/报告 P50/P95、GCP 实际磁盘 I/O、内存和压力 |
| 本机 | Inbox 排队/消费吞吐、审核耗时、单一结算批次、可用磁盘、备份滞后 |
| 目标 | 净 EED/日、净 EED/来源请求、净 EED/读取 GiB、净 EED/在线小时；分母和账本版本一致 |

证据漏斗的计数使用明确且可重现的抽样或全量范围；不同来源、不同日期的分母不能随意相除。未定年记录可能经补证重新进入后续阶段，漏斗不是不可逆删除链。短时间零净增应检查解析、年份、B/A 命中与审核缺口；只对具体已观察范围做停扩决策。

工程通过：固定输入结果一致；故障矩阵的可靠性断言全部通过；实际 Windows 离线恢复后无未解释数据丢失、重复结算或任务状态矛盾；GCP 不再承担正文/高频 per-request 写入；同负载 RPC、写入及磁盘压力有实测下降；源代码仅一个 Worker 实现且资源差异来自配置。没有实测就不声明提升倍数。

生产通过：真实未消费来源得到可复核净 EED 或明确可测的零收益根因。正式扩大来源预算以稳定正收益证据为依据；单次无新增不代表架构可靠性验收失败，也不能拿历史重放制造新增。300,000 EED/日是项目产能目标而非 D140 已实现承诺。D140 优先交付正确、简洁、可持续的最小生产路径。

## 14. 实现完成清单

- [ ] 固定历史快照与资产清单，记录旧权威和 provider 隔离方式。
- [ ] 接通统一 Worker 的单一成熟解析路径及现有确定性审核格式。
- [ ] 实现四接口、请求幂等、粗粒度预算、limit=0 与 cleaned 回执。
- [ ] 实现有界 Outbox、只读流式传输、软硬水位及在途预留。
- [ ] 接通 Windows .part/完整性/持久发布/收据/ACK 和单写者结算。
- [ ] 完成备份与恢复试验。
- [ ] 完成历史正例与故障矩阵；记录版本和机器回执。
- [ ] 完成实际离线采集与真实来源试验，报告漏斗及净 EED。
- [ ] 经用户确认执行正式权威切换、迁移期刊并退役旧通路。

## 参考与既有事实入口

- [D139 系统与验收](../../README.md)
- [D125 分工及历史硬件/磁盘数据](D125_ALLOCATION_MODEL.md)
- [D124 待审补证工作清单](D124_EVIDENCE_WORKPLAN.md)
- [两程选择性回传试验](../EDGE_TRANSFER_DESIGN_2026-12-01.md)
- [冻结 B 本地精确差集与容量](../DISK_LOCAL_BASELINE.md)
- [原件消费后回收](../SOURCE_RETENTION_2026-12-04.md)
- [原件内容试解析](../SOURCE_CONTENT_INSPECTION_2026-12-07.md)
- [基线同口径准入](../BASELINE_PARITY_ADMISSION_2026-12-11.md)
- [本机批处理及 Temporal 的已验证范围](../LOCAL_NODE_DEPLOYMENT.md)

设计至此封版。后续仅根据实现过程中真实出现的失败、验收结果和明确的竞赛收益改变必要细节。首先跑通一条证据生产线，之后才增加来源与并发。
