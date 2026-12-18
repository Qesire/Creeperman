# 多来源持续运行与节点部署

当前生产入口为 `runtime=crawler`。控制节点持续发现来源、读取已配置的网页范围、维护来源见证和队列；消费节点按各自持有的数据承担解析和基线差集，处理完成后释放原件。光盘只是一个可选处理器。没有光盘配置的节点也能独立运行馆藏 API、普通网页和 CDXJ 消费服务。

2026-12-18 的 D123 增加已确认长等待的持久延期、Hub 独立结果校验预算和 Linux 云端通知桥接。
五端职责、D122 云端变体的发布步骤、性能估计与回退边界见
[D123 资源与部署](operations/D123_RESOURCE_RELEASE.md)。

D124 基于五端实测增加预算拒绝后的租约闭合、完整权威数据组迁移工具、GCP Hub 桥接目标和
保留结果补证清单。实施顺序与 AWS 基线/查询分工见
[D124 控制与分工](operations/D124_CONTROL_PLANE.md)；角色发布及校验见
[D124 发布说明](../scripts/d124/README.md)。

## 1. 按节点实际持有的资源配置职责

| 配置项 | 实际服务 | 放置位置与输入输出 |
|---|---|---|
| `source_discovery` | `catalog` / `source_watch` | 常驻控制节点；Crossref、DataCite、Zenodo、IA、Wikipedia 的种子搜索和已观察详情，写入共享来源库 |
| `source_pages` | `pages` / `source_pages` | 常驻控制节点；消费明确配置的普通网页范围，保存 HTML、出站链接、文件描述和出处 |
| `source_hub` | `source-hub` / `source_hub` | 与来源库同机；从具体文件和已有原件建任务、协调请求许可、收取解析结果 |
| `source_worker` | `source-consumer` / `source_worker` | 任意节点，包括 controller；下载和解析多种来源，不要求基线，原件在完整结果提交后自动释放 |
| `source_review` | 在 source-consumer 解析进程内运行 | 全节点唯一键粗筛；有资产与来源规则时完成本地审核、B/A 差集 |
| `source_settlement` | `source-settlement` | source_hub 同机；确认当前全局 A、幂等奖励、发布累计快照 |
| `optical_config` | `optical` / `optical_watch` | 可选；消费光盘目录、指南和成员原件，产生进一步解析任务 |
| `optical_hub` | `optical-hub` | 租约和 HTTPS 上行入口；即使没有光盘来源，也可接收 CDXJ 残差包 |
| `optical_worker` | `optical-consumer` | 有 CPU 的消费节点；领取已保存原件、解析、确认，可间歇在线 |
| `replica_workers` | 每盘一个 `replica-<id>` | 原件所在磁盘；以该盘完整冻结基线筛除已有 host-year，发送残差及证据定位 |
| `replica_hub` | `replica-hub` | 中心审核入口；应用当前 B/A，形成待审视图。与传输 Hub 内置的自动收包审核二选一 |

`node_role` 可选 `controller`、`consumer`、`combined`。角色决定启动哪些已配置组件；没有配置的来源不会自动生成。每个上游 HTTP 所有者使用持久队列和锁，Worker 不再各自重复请求同一提供者。源格式和来源家族仍由原件的 manifest 绑定。[配置实现](../src/creeperman/local_node.py) · [按盘基线部署](DISK_LOCAL_BASELINE.md)

`source_db` 是 API、普通网页和通用来源任务之间的交接库。光盘处理器可以读同一个库，但 API、网页和 CDXJ 消费均不依赖光盘配置。启用 `source_hub` 与 `source_worker` 后，明确原件用途和可靠格式的具体文件进入统一准入：已有目标时期依据的按普通流程消费；用途和保留历史线索明确、内容时期未知的进入同一消费者的有预算 `inspect` 阶段，由实际内部记录决定后续处理。普通网页和 finding aid 的正文不会因已保存或可解析而自动成为原件任务。配置 `source_settlement` 后，符合来源规则的裁决可以自动进入共享结算；元数据时期声明及试解析授权均不提供网站年度资格。[原件内部记录与预算配置](SOURCE_CONTENT_INSPECTION_2026-12-07.md) · [三节点消费配置与恢复](SOURCE_CONSUMPTION_2026-12-03.md) · [本地审核与结算配置](SOURCE_LOCAL_REVIEW_2026-12-03.md)

内容试解析升级需要 Hub 和消费者使用同一新版。旧消费者没有声明该能力时不会领走试解析任务；现有已完成收据与原件身份保持不变，不重置来源库。Catalog 升级后不再独立下载原件做前缀探查，旧活动缓存按其所属范围退出，已取得的合格证据仍保留。节点 JSON 的 `source_hub` 可覆盖 `inspection_step_bytes`、`inspection_max_bytes`、`inspection_max_requests`、`inspection_slots`；这些是未定期原件的探索额度，不是持续生产的日请求上限。

`source_worker.stream_parse` 默认为 `true`：可顺序读取的原件在下载期间使用空闲解析槽，完整校验后才发布；ISO、独立 Parquet、ZIP 自动走完整文件解析。已保存的显式选源策略保持原排序，未配置策略的 Catalog / Pages 使用实际反馈驱动的新学习路径。[格式边界、指标与同输入对照](SOURCE_STREAMING_AND_LEARNING_2026-12-04.md) · [学习配置](SOURCE_ONLINE_LEARNING_2026-12-04.md#启用)

原件的默认生命周期是获取、完整校验与解析、持久提交结果、释放原件。新版 Hub 与 Worker 自动回收旧的已完成缓存，不要求额外配置，不再等待第二份原件或磁盘压力。完整解析证据和校验收据继续用于重审；未完成任务及有效续传前缀继续受到保护。先升级 Hub，再升级各消费者并沿用原状态目录；旧消费者不识别完成回收协议，因此只升级 Hub 不会清掉旧节点的最后一份原件。[回收范围、恢复和验收](SOURCE_RETENTION_2026-12-04.md)

### Catalog v2 自动派发

在拥有目录数据库的控制节点上，将 `source_discovery.catalog_epoch_feed` 指向本地清单。路径相对于节点 JSON。清单示例为 `{"schema":"catalog-epoch-feed-v1","epochs":["catalog-window-a"]}`。先在同一个来源数据库安装经审核的竞赛策略，初始化具备足额真实预算的 v2 epoch，再用 `discovery_epoch declare-catalog` 绑定目录页。一个交给服务的 epoch 使用同一提供方的初始目录页。先备齐这些计划，再原子替换清单。

新版支持在进程运行期间更新清单。空名单停止派发新的 v2 请求，已发出的请求仍由当前进程记录。尚未发出的预留页保留原绑定，重新加入该 epoch 后可以继续。日预算、每提供方队列和冷却由现有 Catalog 调度统一维护。心跳中的 `catalog_epoch` 报告可执行性、错误和完成操作。两台机器各自的本地锁只覆盖本机，给同一数据源配置明确的控制节点。此配置需要运行支持它的新代码，清单热更新只变更 epoch 名单。

### 单 Catalog 版本交接

新版 supervisor 的前台看护只恢复缺失的角色。需要更新 Catalog 时，先在旁路目录保留候选包，在 `source_discovery.catalog_release_root` 指向该目录，再执行 `python -m creeperman.node_supervisor --config NODE_JSON restart-role --role catalog`。候选入口预检在停止旧 Catalog 之前完成。命令只排空和等待 Catalog，验收时同时核对 Hub、结算器和 Worker 的进程代次及心跳。需要回退时恢复上一份 Catalog 配置和旁路版本目录，再执行一次同样的单角色命令。旧版前台 supervisor 没有这个看护合同，首次迁移不能直接套用该流程。

首次迁移前，核对 systemd 合并后生效的整个生命周期，尤其是 `ExecStartPre`、`ExecStartPost`、`ExecStop`、`ExecStopPost`、依赖关系和默认杀进程方式。旧的 pre-start 若调用全局 `start`，会在新版 supervisor 开始接管前按统一指纹排空健康角色。2026-12-08 Azure 做过一次真实恢复。保留的旧钩子导致 Hub 连接被拒绝和两个光盘角色换代。清除该钩子后，恢复原来的 `KillMode=control-group` 和 `RestartMode=normal`。再逐个交接 Catalog 和 source-evidence 时，记录了 12 次 Hub HTTP 200，受保护角色代次保持一致。

## 2. 迁移已有 Hub

在更新后的仓库根目录安装运行依赖：

```sh
python -m pip install -e ".[source,local,transfer,linear]"
```

将以下 `NODE_JSON` 替换为当前节点的真实配置路径。此命令复用原状态目录与数据库，启用所有列出的 API 根搜索以及仓库已登记的普通网页范围：

```sh
python -m creeperman.local_node --config NODE_JSON configure-runtime --runtime crawler --node-role controller --production --source-seeds config/source_frontier_seeds.json --source-providers datacite crossref zenodo ia wikipedia --page-scopes config/source_page_scopes.json
python -m creeperman.local_node --config NODE_JSON service-plan
```

已有自己的 seeds/scopes 时传原文件。只想迁移现有来源集合时，省略 `--source-seeds`、`--source-providers`、`--page-scopes`；原配置继续生效。缺少 Hub 令牌配置时，给迁移命令增加 `--token-file TOKEN_FILE`，使用现有私有令牌文件。

`--production` 会将发现、普通网页和光盘的探索日预算改成 `null`，解除旧深度、页数和子节点截断，并启用自动解析容量。嵌在旧光盘配置内的 `source_discovery` 会提升到节点顶层，保留它原先使用的来源数据库。旧请求收据、原件、已完成任务、待确认结果与审核指针继续使用。登记过的光盘 roots 成为可入队的实际根任务，已完成根不会重复下载。

Windows 启动和巡检：

```powershell
.\scripts\local-node.ps1 -Action Start -Config NODE_JSON
.\scripts\local-node.ps1 -Action Status -Config NODE_JSON
```

该入口先核对旧受管进程的 PID、启动时间和可执行文件，排空本部署的旧 edge/hub，停止本部署的旧 Temporal server，再启动配置中的服务。它不会删除 Temporal 数据库或采集状态。

Linux 前台常驻入口如下，可作为宿主机服务的 `ExecStart`；它会重新启动意外退出的组件，并在停止时排空在途工作：

```sh
python -m creeperman.node_supervisor --config NODE_JSON run
```

临时在后台启动可用 `start`，查看、停止、重启分别用 `status`、`stop`、`restart`。`start` 自身不留驻监护进程，长期无人值守使用 `run` 配合宿主机服务。重复 `start` 不重启相同版本、相同配置的活进程；代码或配置变化会排空后替换。全部命令从仓库根目录执行，新配置中的 `state`、解释器和私有数据路径使用真实绝对路径。

## 3. cp-aws 与按盘消费者

已有 cp-aws 独立 Worker 可在安装新版本后按原命令重启，继续使用原 `--state` 和 `--worker-id cp-aws`。要纳入统一服务管理，节点配置可以仅含以下内容；将大写占位值替换为本机真实路径与 Hub 地址：

```json
{
  "runtime": "crawler",
  "node_role": "consumer",
  "state": "NODE_STATE_ABSOLUTE_PATH",
  "python": "PYTHON_ABSOLUTE_PATH",
  "optical_worker": {
    "hub": "HUB_HTTPS_URL",
    "worker_id": "cp-aws",
    "state": "EXISTING_WORKER_STATE_ABSOLUTE_PATH",
    "token_file": "TOKEN_FILE_ABSOLUTE_PATH"
  }
}
```

`optical_worker.state` 必须指向现有 Worker 的状态目录，以继续发送 pending/outbox 中尚未确认的结果。新管理目录可以独立，旧 Worker 的缓存和未确认回执继续保留。Linux 使用上节 `node_supervisor run`；Windows 先建立新的 `state` 目录，再使用 PowerShell 启动器。

消费其他来源的 CDXJ 时，在消费节点配置 `replica_workers`。每个条目绑定一块盘上的输入及完整基线，所有条目具有不同且稳定的 `id`：

```json
{
  "replica_workers": [
    {
      "id": "disk1",
      "directory": "CDXJ_DIRECTORY",
      "baseline": "BASELINE_DIRECTORY",
      "audit": "BASELINE_AUDIT_JSON",
      "model": "SCORING_MODEL_JSON",
      "source_id": "ACTUAL_SOURCE_ID",
      "origin_family": "ACTUAL_ORIGIN_FAMILY",
      "hub": "HUB_HTTPS_URL",
      "token_file": "TOKEN_FILE",
      "state": "DISK_WORKER_STATE"
    }
  ]
}
```

该节点也需顶层 `runtime`、`node_role`、`state` 和 `python`。不用配置 `optical_worker` 或 `optical_config`。目录消费以原子发布完成的直属 CDXJ 分片为输入；不同来源家族分开绑定。中心 `optical_hub` 的 `replica_inbox`、`replica_store`、`replica_config`、`replica_out` 指向现有收件与审核配置；完整字段和基线准备见[每盘部署](DISK_LOCAL_BASELINE.md)。

## 4. 连续运行与容量

| 配置或边界 | 当前含义 |
|---|---|
| `daily_budget: null` 或省略 | 不设程序自定的每日请求总量上限 |
| `daily_budget: 0` | 暂停网络获取；可继续消费已有本地原件 |
| 正整数日预算 | 操作者明确指定的 UTC 日请求预算，所有物理尝试计账 |
| `max_depth`、`max_pages`、`max_children` 省略或 `null` | 不按旧演示值截断；续页与观察到的子任务保留在持久队列 |
| `providers` | 根搜索来源；不再兼作跨提供者详情任务的白名单 |
| `detail_providers` | 已观察详情的独立集合，默认含 Crossref、DataCite、Zenodo、IA、DOI RA；显式空集合会暂停详情并报告积压 |
| 默认解析槽位 | 依据有效 CPU 配额、可用内存和解析内存估计计算；可用 `slots` 显式覆盖 |
| 单次领取 32 项 / 8 MiB | HTTP 包大小；Worker 可领取多个包填满总在途窗口，确认与续租也分包 |
| `max_inflight_bytes` | Worker 累计在途原件的字节窗口；与单包字节限制分开 |
| 光盘 HTTP 并发 | 不同主机可并行，同一主机一个实际请求在途，遵守 robots 和下一次允许时间 |
| 来源 API 与网页请求 | 使用真实提供者限速、响应头、robots 和持久冷却；单个服务当前仍逐个发出 HTTP 请求 |

DataCite、Crossref 与 Zenodo 的节奏遵循各自规则；429 和 `Retry-After` 决定何时恢复。401/403 保留失败回执，显示授权等待与有限的下一次探测时间；不会换凭据或出口绕开访问控制。异常 robots 页面也有持久冷却，避免零间隔热循环。

已知注册方的 DOI 直接交给对应提供者；未知 DOI 先查询 DOI Foundation 注册方接口。完整搜索元数据可以直接复用，其他论文的引用 DOI 不因父记录来自 Crossref 就被猜成 Crossref。旧双提供者队列自动修复，已保存的 404 保留为历史成本。[来源队列实现](../src/creeperman/source_frontier.py)

## 5. 按真实工作巡检

```sh
python -m creeperman.node_supervisor --config NODE_JSON status
python -m creeperman.source_frontier --db SOURCE_DB status
python -m creeperman.optical_watch --db OPTICAL_DB status
```

最后一条只用于配置了光盘处理器的节点。总状态同时报告 `ready` 与 `work_active`，每个组件有进程身份、心跳年龄和自身活动。API、网页、光盘及 CDXJ 服务都保留独立心跳；长时间解析期间只刷新存活时间，不虚增业务进展时间。

重点查看实际最后 HTTP、最后持久进展、它们的距今秒数、待处理量、在途量、阻塞原因和 `next_ready_at`。`queue_empty` / `queue_exhausted` 表示当前任务已消费完，`waiting_for_sources` 表示等待新来源；`budget_exhausted`、上游冷却、授权等待和 Worker 离线分别报告。心跳 tick 增加只能证明进程活着。

Hub 的带令牌 `GET /v1/status` 返回各 Worker 的实际领取、有效租约、唯一 committed 输入和最后确认时间。只出现在历史回执中的 Worker 不会因此被列作当前活跃节点。

CDXJ 指标分三层：`pending_raw_rows` / `pending_rows` 为原始证据行，`pending_host_years` 为当前 B/A 之外的唯一 exact host-year，`qualified_new_host_years` / `qualified_new_eed` 在未裁决前为 `null`。同一年同一 hostname 的 66 行只能形成 1 个待审 host-year、65 条重复证据；只有合格审核和结算才能决定净贡献。重复投递、重启和 A 更新都会重建或更新当前视图，不把历史收据继续相加。

## 6. Temporal、年度验证与结算的边界

`crawler` 的实际业务调度是持久 frontier、租约和独立服务；不启动空载 Temporal 来表示业务已经运行。节点配置的旧 `runtime=temporal` 服务注册的是本地 `LocalTransferWorkflow`。通用 `BatchWorkflow` 使用独立的 `creeperman worker` 与 `dispatch` / `submit` 入口，切换节点 runtime 本身不会启动这套通用 Worker。Server 存活不能证明有业务 workflow。

已有 `annual-cdx` 接收已按当前 B/A 预筛的 hostname/year frame，其中携带 `baseline_mask`、`local_qualified_mask` 和 `source_locator`，逐年完整分页并保存断点。调用方在生成及执行 frame 时核对最新账本；该命令不会自行加载当前 A 指针。`review-export`、来源裁决及 `settle --reviewed ...` 负责形成 `Q \ (B ∪ A)`。`competition_cycle next` 预留操作，`finish` 接收真实结果；它没有因为本次服务迁移就变成覆盖全部来源的自动资格裁决器。[操作手册](HANDOFF_LOCAL_AGENT.md) · [Temporal 作业部署](DISTRIBUTED_TAILNET.md#已保管的通用发现分片与-temporal)

## 7. 验收材料

有文本规则的消费节点安装 `[linear]`。`parser_factory.workbench qa-text` 在独立进程执行 RE2 长输入、畸形记录和可复现随机样本，并按总时限终止评估。`evaluate-text` 比对独立分组和原件摘要的训练及留出标签，`bind-text` 将通过验收的规则版本和收据摘要绑定到已有的确切文本任务。正式任务使用记录语料和可复核的标签。每次修改规则都需要重新评估和绑定。

Source Hub 和 Worker 安装 `[parquet]` 后可在现有认证上传协议内协商压缩传输。仅在 Parquet 小于原始审核文件时使用，Hub 还原并校验确切的 JSONL 摘要后，沿原回执路径结算。旧 Hub 或缺少可选依赖时，继续上传 JSONL。A 同步使用 Hub 的认证发布接口，每次应用增量前验证独立摘要、版本连续性和最终成员集合，链缺失或损坏时以流式完整检查点恢复。

目录 HTTP、原件原生检查与消费、补证和自动审核向同一来源库提交候选授权。Catalog 心跳中的 `source_dispatch` 提供短时有效的候选及各类授权次数。实际执行仍以相应的请求、租约和审核收据核对。常规目录配方耗尽后，已有版次见证可生成具体系列及年份的检查目标，已发出的查询按原生任务身份去重。

若完整的精确版次检索只返回已保留条目且没有新增来源，规划器可用此前核验过的馆藏关系发出一次补充检索。它保留目标时期、排除精确检索已命中的标识，并在题名和描述中查找该版次的关键词。只有通过原生相关性和接入检查的具体原件可被领取。

结构化原件清单更新时，CDX、CDXJ 和 URL 列表可凭精确位置、字节数、SHA-256、当前解析范围和完整已提交收据跳过原件查找，新增见证保留在原任务。变化、无完整证明和内部成员级范围交给原有准入及读取路径。

`source_settlement.columnar_exact` 可启用 DuckDB 精确差集。中央写事务复核已固定的 A 版本，版本变化时按事务内的 A 重新计算。按当前负载验证时间、磁盘占用和精确回执一致性后再采用，默认使用既有 SQLite 路径。

运行 `python -m creeperman.source_performance --source-db SOURCE_DB --queue-state QUEUE_STATE --metrics-only --capacity-gates` 可查看 72 小时净 EED 和连续七个 24 小时区间的验收值。区间结束在最近的完整分钟。只使用权威结算阶段的真实事件，历史导入、来源内候选和不完整观测时间分开保留。

本次问题、修复范围与执行验证见[生产修复记录](PRODUCTION_REPAIR_2026-12-03.md)。历史合成负载和工程性能回放集中在 [audit/engineering](../audit/engineering/README.md)，不作为生产供给或竞赛贡献。日常 CI 运行行为测试；耗时的合成性能比较改为手动选择，不再充当上线吞吐结论。

### 2026-12-08 PR #7 两云滚动更新

发布包 `03bb4a1` 包含 GitHub 主线 `74d622c`、PR #7 头部 `7ca1ea8`、部署分支后续工作，以及原生产工作区的 ISO 目录相邻字节段合并读取与旧 HTTP 206 回执重放兼容。两台主机核对同一 SHA-256，发布包解压到独立目录。原工作区补丁、节点配置和持久状态均已保留。隔离 Linux 环境累计 130 项测试通过、1 项跳过。Windows 全量结果为 2631 项通过、22 项跳过、9 项失败，其中 4 项在发布前提交 `a13a747` 上复现。

| 节点 | 已核实从发布包加载的组件 | 当前保留的组件 |
|---|---|---|
| AWS | 主监督器、光盘消费者、来源消费者 | |
| Azure | 主监督器、Catalog、来源证据、来源结算、本地来源消费者、光盘生产者、光盘 Hub、Pages 及其监督器 | 来源 Hub |

先逐个更新 AWS 消费者，再更新 Azure 的角色。切换主监督器时逐项核对服务钩子和子进程身份，避免触发此前旧 `ExecStartPre` 执行全量启动的故障。两台主机的主监督器验收时均为 `active`，systemd 已恢复 `KillMode=control-group` 与 `RestartMode=normal`。两云的组件加载路径和运行心跳由 `/proc` 与当前进程记录交叉核验。

光盘 Hub 在隔离数据库上验证双监听器共享队列。两个监听器并发取得互不重复的任务，并在跨监听器续租、提交、回执重放及生产者写入后保持同一结果。生产光盘 Hub 无副本收件后台任务，切换时暂由新版本备用监听器承接 Tailscale 流量。排空原监听后更新受管进程，待原端口就绪再恢复 Tailscale 路由并排空备用监听。AWS 经生产路径对每个 Hub 发送 46 次状态探测，全部返回 HTTP 200。

Azure 来源 Hub 持有唯一 `source-hub-owner` 锁并自行绑定 `8790`。Tailscale 与 AWS 的 socket-activated 代理均转发到该实例。Azure 本地 Worker 和 AWS 代理有 HTTP 长连接，空租约和空接受队列不足以证明连接已经排空。当前版本没有监听套接字交接，保持原来源 Hub 进程服务，发布包已在 Azure 就位。

切换前后中央发布版本均为 4，账本记录为 9 个非初始批次和 1 个初始批次。验收时光盘和来源的活跃租约、未结提供方许可及进行中的 Catalog 请求均为 0。Catalog 队列为空，Pages 等待授权，两云来源消费者均处于 `relevance_blocked`。10 分钟自动化继续暂停。

### 2026-12-08 来源 Hub 替换与效率复核

用户批准来源 Hub 短时中断后，单独把 Azure `source-hub` 切到 `03bb4a1`。Azure 本地状态探测从中断前最后一次成功到恢复成功相隔 2.73 秒。AWS 代理路径观测到 4 次连接提前关闭，随后恢复 HTTP 200。切换过程光盘 Hub 本地探测 33 次均返回 200，Azure 其他 9 个受保护的进程身份保持相同。两台主机随后逐项核对所有应用和监督器的实际加载路径均为 `03bb4a1`。

在无活跃检查租约时，每个站点每种连接方式剔除 2 次预热后保留 30 次 `/v1/status` 样本。Azure 新连接中位耗时由 11.99 ms 变为 12.53 ms，复用连接由 10.85 ms 变为 11.60 ms。AWS 新连接中位耗时由 556.19 ms 变为 557.31 ms，复用连接由 120.89 ms 变为 121.68 ms。新版响应约 140 KB，其中指标字段约 132 KB。状态接口延迟与原件扫描、解析及净结算分别计量。

在新 Hub 接管后的生产观测里，Azure 获得 4 次来源检查租约。IA 返回 485 次 HTTP 206，共 32,964,608 字节，已结请求的累计时长为 269.31 秒。4 次租约均返回检查暂停。最终观察到 5 项暂停的原件检查，其中 3 项检查完整但未找到目标范围，1 项触及 128 MiB 检查配额，1 项需要经典 Macintosh HFS 支持。Catalog 仍无已登记策略及待执行 v2 epoch，过去一小时 Catalog 发出 0 个请求，中央发布版本保持为 4。

隔离 HTTP 回放保持相同的七种输入。六种无效 206 响应在旧基线 `d1dabb7` 各读取 64 KiB，新版在读取正文之前拒绝，共少读取 384 KiB。旧基线还缓存了一项错误 `Content-Length` 的响应，新版拒绝并保留正确 206 的 64 KiB 缓存结果。该结果衡量下载阶段能够避免的应用读取量。
