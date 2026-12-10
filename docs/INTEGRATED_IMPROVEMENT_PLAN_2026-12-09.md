# Creeperman 总集成改进方案

**2026-12-10 读取、提取与证据链复审：** 基于 `e5bc750` 的[专项重构计划](PIPELINE_REFACTOR_PLAN_2026-12-10.md)调整本文相关工作包的优先级。16 组 URL 诊断与 13 项资格谓词探针已完成，确认多入口提取分叉、正文引用与补证接线缺口；最新租约恢复和 capture 结算已经部分接入。专项计划提出共享提取内核、统一资格合同、类型明确的恢复与经典 HFS 适配；这些重构尚未实现或部署，不能把诊断通过当成故障修复。

**目标：30 万净 EED / 日 · 高密度历史来源发现 · 分布式确定性生产 · RSI 自进化**  
**版本：** v1.0 | 2026-12-09（UTC+8）  
**文档性质：** 开发实施规格、Agent 工作合同与验收计划  
**实施基点：** `Qesire/Creeperman`，`main@74d622c3f967f1cb39aff66d54bab300e9862980`；`feat/deterministic-parser-factory@7ca1ea84521f0ce39923fc71941f6f64ee4e9827`。  
**执行范围：** 统一整合现有来源发现、消费、证据审核、结算、解析工厂和 RSI 研究机制。采用既有生产账本及状态目录。本文交付工程规格；代码采用、生产部署、真实测量与结算分别通过后续工作包验收。

---

## 0. 执行摘要与总决策

Creeperman 的核心任务是恢复 1996—2001 年历史网站的精确 `(hostname, year)`，取得符合竞赛规则的可复核网站证据，扣除冻结基线及已结算集合，并使用官方 TLD 权重计算全局净 EED。系统应围绕 **单位受限资源的预期净 EED、真实可消费库存与证据转化效率** 进行优化。

本次将已有的分布式吞吐底座重构为一个完整的自主历史证据获取系统。生产数据沿统一契约流动；发现控制器主动生成来源操作；消费侧在获得身份信息后尽早进行精确筛选；证据引擎优先使用原生记录和本地索引；中央以批量集合运算完成权威结算；双奖励和延迟信用贯穿全链；Agent 与 RSI 持续生成经过独立验收的来源操作、解析规则和审核适配。

| 改造主线 | 首要交付 | 完成后的能力 |
|---|---|---|
| 高密度来源供应 | 来源操作生成、具体原件清单、剩余容量估计 | 持续寻找独立历史观测祖源并转化为可执行任务 |
| 前置过滤 | 六年掩码、精确 B/A 查询、过滤下沉 | 减少原件读取、审核、上传与补证成本 |
| 证据闭环 | 保留记录补证、批量索引匹配、统一审核入口 | 原生记录与补证成果自动进入同一结算链 |
| 规则工厂 | 分支整合、文本规则、独立 QA、性能门禁 | 新模板与历史文本的确定性解析能力持续增长 |
| 自进化 | 固有/边际双奖励、操作级选择、延迟归因 | 真实收益决定下一批来源操作和资源分配 |
| 工程收敛 | 统一消费契约、Parquet 微批、DuckDB 批量差集 | 稳定吞吐、资源自治、紧凑存储、原子结算 |

**实施原则：** 每个问题采用“目标机制 → 默认实现 → 条件分支 → 替代路径 → 验收标准”。未知来源进入有见证的研究操作；未知年份进入内部试解析或补证；未知格式进入最小复现与适配任务；未知收益进入抽样估计；未知吞吐进入真实负载基准。所有阶段提供可执行的下一步与明确完成条件。

## 1. 当前事实、目标和设计基准

### 1.1 仓库快照与已有资产

| 对象 | 核查值 / 实现 |
|---|---|
| 冻结基线 B | 140,073,629 个 host-year；76,430,446.4446 EED（仓库 README 记载） |
| 历史累计本地审核 | 490 host-year / 317.1713 EED（截至 2026-12-01 的仓库记录） |
| 六来源联合候选 | 89,165,782 个不同 host（历史资产规模） |
| 目标 | 300,000 净 EED / 日；连续 7 日合计至少 2,100,000 EED |
| 参考 1% 门槛 | 764,304.4645 EED；对应历史记录参考缺口 763,987.2932 EED |
| 主线 | `74d622c`，包含 `source_capture_evidence` 与近期 source inspection、inventory、供给修复 |
| 规则工厂分支 | `7ca1ea8`，包含确定性 HTML 规则、Agent 工作单、RSI 研究适配及发现实施计划 |
| 版本关系 | 两个核查分支各有 5 个独立提交；集成工作包统一两边能力 |
| 部署拓扑 | Azure 控制节点、AWS 消费节点、Windows 本机；按节点能力配置，Tailscale 协作 |

历史累计 317.1713 与单日目标 300,000 的数值比约为 946。实际日产差距以同一 24 小时窗口的净结算与成本记录计算。1.40 亿基线提示高碰撞风险；真实碰撞率由来源族、采集祖源和具体范围的抽样或全量精确查重取得。线上节点的当前状态、资源配额和可消费库存通过 T01 基线采集取得。

### 1.2 复用的实际代码

全部路径相对 `src/creeperman/`。以下是核查版本中已有的职责；后文以此为改造落点。

| 代码 | 已有职责 / 可复用接口 |
|---|---|
| `local_node.py` / `node_supervisor.py` | `runtime_plan`、crawler 角色、跨平台进程管理与 drain |
| `source_frontier.py` / `source_pages.py` / `source_watch.py` | 持久来源图、API 与网页范围、目录投影、提供者调度 |
| `source_supply_planner.py` | `_questions`、`refill`、配方和来源补给 |
| `source_queue.py` / `source_hub.py` | `SourceQueue.intake/claim/renew/complete/replace_review`、租约、准入、收据、原件与结果交接 |
| `source_worker.py` | `Journal`、`LeaseKeeper`、`acquire`、`send_pending`、`work`；流式读取与解析池 |
| `source_execution.py` | `parser_capabilities`、`parse_to_file`、`parse_stream_to_file`、`_write_result`；统一记录封装 |
| `source_inspection.py` | 目标时期未知原件的阶段化读取、检查点和预算 |
| `core.py` / `baseline_index.py` | `host`、`url_host`、`bit`、`weights`、`audit_binding`、`BaselineIndex.contains` |
| `source_review.py` | `ReviewContext`、`review_to_file`、来源限定规则、局部去重与审核 sidecar |
| `source_capture_evidence.py` | `CaptureEvidence.screen/_probe/tick`、`export`；保留引用的档案补证 |
| `source_settlement.py` | `Coordinator.consume/tick`、权威差集、累计 A 发布 |
| `pipeline_metrics.py` / `sqlite_runtime.py` | 微批事件与来源族统计；本地 WAL、默认连接等待 30 秒 |
| `discovery_policy.py` / `discovery_feedback.py` / `discovery_learning.py` | 来源图、结算/成本收据、增量 NB、单类余弦、Beta 平滑统计 |
| `discovery_epoch.py` / `competition_cycle.py` | 操作声明、选择、执行回写与 RSI 研究合同 |
| `parser_factory/`（开发分支） | `runtime/workbench/store/tasks/research/research_evaluator`；确定性 HTML 规则及独立 QA |

主生产入口沿用 `runtime=crawler`。Temporal 服务作为显式批处理兼容入口。所有新功能通过现有服务配置、租约、数据契约、证据规则及账本逐步接合。

### 1.3 数学对象与一致性约定

- `B`：冻结的六年精确主机年度集合；`A_t`：时刻 t 的有效已结算集合；`Q_s`：具体来源范围 s 中经审核合格的唯一主机年度集合。
- `W(S) = Σ_(h,y∈S) w_TLD(h)`，权重 w 来自固定官方英语比例模型，使用精确定点或 Decimal 语义。
- `I_s = Q_s ∖ B` 为固有矿藏集合；`D_s(t) = Q_s ∖ (B ∪ A_t)` 为当前边际集合。
- `ΔEED_s(t) = W(D_s(t))` 为该批实际净贡献。权威提交按精确 `(hostname, year)` 全局唯一，训练信用使用独立字段。
- `scope_id` 绑定实际原件、版次、分片或可定位记录范围；`operation_id` 绑定一个可执行来源操作；`authority_id` 绑定 B、计分模型及规范化版本；`data_kind` 区分 recorded、synthetic 和 engineering fixture。

项目统一采用**五个业务子系统**：Discovery、Consumption、Extraction、Evidence、Settlement。三个控制机制（来源操作选择、资源分配、证据资格）贯穿它们。Agent、RSI、指标与审计作为横向维护能力。

## 2. 目标系统拓扑与端到端执行路径

```mermaid
flowchart TD
    G[全局目标控制器 / 产能与成本] --> O[操作生成与选择]
    O --> F[现有 Frontier / 来源清单]
    F --> P[清单级精确过滤]
    P --> H[SourceQueue / Hub / provider 许可]
    H --> W[Azure / AWS / Windows Worker]
    W --> X[统一解码与确定性解析]
    X --> K[记录级前置过滤与保留见证]
    K --> D[原生直接证据]
    K --> C[补证队列 / 年度掩码]
    C --> L[本地历史索引]
    C --> R[档案查询 / 精确回放]
    L --> E[统一 ReviewableEvidence]
    R --> E
    D --> E
    E --> J[Parquet 微批 / DuckDB 精确差集]
    J --> A[单一权威提交与 A 增量发布]
    A --> M[双奖励 / 延迟反馈 / 资源指标]
    M --> O
    X --> T[Agent / RSI / 独立 QA]
    E --> T
    T --> X
    T --> E
```

图中各方框为逻辑职责；实现首先调用已有组件，按实际必要性增添薄适配器。保持控制平面集中、数据平面分布、证据规则版本统一、中央唯一结算者。节点按任务租约协作，原件所在磁盘执行局部读取与精确筛选。

### 2.1 主干统一契约

下列为建议逻辑字段，实施时映射到现有 manifest、parser JSONL、审核 sidecar 与结算 receipt；字段演进以版本化 schema 和兼容迁移完成。

| 合同 | 核心字段 | 生产者 → 消费者 |
|---|---|---|
| `SourceOperation` | operation_id、family、origin_family、operator、constraints、scope_id、parent_operations、witness、budget、completion_condition | 操作规划器 → Frontier / SourceQueue |
| `SourceTask` | job_id、source_id、原件 URL/版本/摘要、格式、能力要求、source_semantics、scope_id、operation_id | Hub → Worker |
| `Observation` | record_id、hostname、original_url、observed_year、date_semantics、record_role、source_ref、locator、rule_revision | 解码与语义提取 → Review / CaptureEvidence |
| `EvidenceTask` | canonical_hostname、missing_year_mask、origin_refs、provider_scope、方法、优先级、成本账本 | 保留记录 → 补证执行器 |
| `ReviewableEvidence` | 精确 host-year、证据类别、实际日期字段、原始证据定位/摘要/必要内容、来源与审核规则版本、operation lineage | 原生解析/补证 → 统一审核 |
| `SettlementBatch` | batch_id、manifest hash、authority_id、review_policy_sha、A revision、Parquet ref、scope/来源身份、计分模型 | Worker/审核服务 → 中央 |
| `OutcomeReceipt` | batch/operation/scope、状态、覆盖范围、固有/边际集合或摘要、成本事件、证据统计、提交 revision | 中央与各阶段 → 反馈学习 |

原件身份、操作身份与证据身份分别建模。镜像、重复下载、重启、重复 ACK 和同原件不同解析版本共享稳定身份，版本变化由明确 revision 表达。一个 host-year 可以拥有多个见证；权威奖励由全局唯一键决定。

### 2.2 状态推进与恢复

`proposed → dispatched → acquired / inspecting → parsed → reviewed / evidence_pending → settled`。

原件、范围、补证和审核采用各自现有状态，逻辑操作记录聚合当前进度。部分审核完成的任务同时保留未解决记录范围。遇到等待条件，任务进入 `paused_budget`、`waiting_provider`、`parser_required`、`review_required`、`waiting_access`、`retry_due` 等明确状态，附对应恢复事件、下一步操作、范围位置和已有成本。已经完成的具体对象由稳定收据识别。重新接管时复用原任务身份和检查点。

## 3. P0-A：统一版本、身份与前置过滤

### 3.1 T00 集成基线与迁移

1. 从最新 main 建立集成分支（建议 `feat/eed-scale-integration`），合入规则工厂分支，逐项协调 `source_frontier.py`、`source_pages.py`、`source_watch.py`、InstallShield 适配及 CI。
2. 将 `74d622c` 的 CaptureEvidence、inspect、原生集合补给和独立规则工厂同时纳入测试矩阵；保留双方新成果。
3. 保存当前节点配置、源库/队列 schema 版本、A 指针、任务/结果收据统计和实际代码版本。使用在线兼容迁移与显式备份。
4. 为新模块设置配置级采用开关，默认 shadow 或与既有执行一致的兼容模式；发布按 Hub、控制节点、单 Worker、其他 Worker 的顺序推进。回退切换版本并继续原租约、检查点与权威账本。

**验收：** 现有 tests、分支新增 tests、Windows/Linux 必要回归、inspect 续领、旧结果重审、重复 complete/review/settlement 幂等通过；各任务与账本身份保持一致。实际部署时记录三节点版本及 `ready/work_active`。

### 3.2 T01 精确 hostname 和年度契约

复用 `core.VERSION = exact-host-v1`、`host()`、`url_host()` 和 `audit_binding()`，让所有入口调用同一规范化契约。现有函数对 host 执行 ASCII 语法、长度及小写校验；URL 解析接受 HTTP(S)、抽取 hostname、验证端口并规范一个 DNS 根点。保留原始 URL 用于证据复核。采用基线及官方计分器样本确认特殊输入的真实口径。

| 测试输入 | 目标行为 |
|---|---|
| `HTTP://WWW.EXAMPLE.COM:80/a` | `www.example.com` |
| `https://example.com./a` | `example.com` |
| `www.example.com` / `example.com` | 两个精确主机 |
| `a.example.com` / `b.example.com` | 两个精确主机 |
| IPv4/IPv6、非法端口、异常字符、多重尾点 | 按当前基线契约隔离并记录具体类型 |
| Unicode/IDN、Punycode、FTP、裸 `www.TLD`、疑似 OCR 截断 | 依据正式规则和基线字节口径建立确定性测试及专门的隔离/恢复路径 |
| 1996—2001 之外或日期语义待判定 | 保留实际年份/语义，进入相应范围诊断或补证 |

以六份年度基线完整摘要、官方模型、版本和实际年度统计为索引构建输入。构建期间校验排序、规范化、数量；新结构与 `BaselineIndex.contains()` 做全量或按完整构建流的逐键一致性验证，加上边界、相近键、随机域名及故障测试。权重按官方定点精度进行批量求和；先验证 Decimal 与列式整数/DECIMAL 的精确等价。权威计分沿用官方口径。

### 3.3 T02/T03 六年掩码与可选过滤加速

对 hostname h 定义六位掩码（bit 0 对应 1996，bit 5 对应 2001）：

```
Bmask(h) = OR(bit(y) for (h,y) in B)
Amask(h) = OR(bit(y) for (h,y) in A_snapshot)
missing(h) = 0x3f & ~(Bmask(h) | Amask(h))
```

建议增加 `baseline_mask(h)`、`accepted_mask(h)`、`missing_mask(h)`、`batch_membership(keys, authority, a_revision)`，放入 `baseline_index` 或共享薄适配层。A 增量发布包含 addition/retraction 和 revision；节点检查摘要、连续性并周期接收 checkpoint。快照过期时使用明确的当前 revision 重核验将被抑制的候选；中央始终使用当前 A 做最终判定。规则纠错产生的撤回范围触发相关保留记录重新入队。

| 索引形态 | 默认执行方案 | 优化条件 |
|---|---|---|
| 冻结 B | 复用 SHA 校验的 `BaselineIndex`，按年索引、mmap/块缓存、批量排序读取 | 多节点/多盘共享同一权威摘要，各盘本地持有完整 B |
| 六年查询 | 基于现有年度索引计算 6-bit mask；对批量 hostname 做缓存 | 高重复或跨年补证密集时，构建精确 host→mask 的排序分片 |
| B 的加速层 | 可选 Binary Fuse 8/16-bit，按年只读分片 | 通过真实碰撞率/随机 IO 对照选用；构建失败或身份变化走精确索引 |
| 动态 A | 精确 host→mask，版本化 delta/checkpoint | 按真实增长与内存选择分片、缓存和批量查询 |
| 大规模结构化输入 | 排序归并或 DuckDB 精确字符串 JOIN | 按批量大小、冷/热缓存和磁盘成本切换 |

以约 1.4007 亿 host-year 估算，64-bit 指纹数组约 1,121 MB；假设 Binary Fuse 采用约 9/18 bit 每键的配置，则约 158/315 MB（十进制 MB）。实际构建峰值、指纹配置、误报率及载入资源通过基准测量。近似结构的未命中可快速判定基线外候选；命中转入精确确认，权威筛选使用完整字符串。过滤构建校验每个权威键的召回；哈希碰撞由精确查询消解。

算法选择根据下式的实测代价：

- 精确随机查询：`T_exact ≈ N × t_e`；
- 近似加速：`T_fuse ≈ N × (t_f + p_positive × t_e)`；
- 批量查重：`T_batch ≈ T_sort + T_merge/Join + T_IO`。

以低/高碰撞、均匀随机、排序批次、重复热点、多年掩码、冷/热缓存作为工作负载，建立自动选择阈值。高碰撞时优先评估排序归并及精确索引；低碰撞随机访问优先评估近似过滤；集中重复时启用六年掩码缓存。Python 绑定或成熟 native 实现通过 Linux/Windows 安装、构建、序列化和重载测试后采用。

### 3.4 三道过滤下沉与渐进读取

| 阶段 | 输入及默认执行 | 条件处理 |
|---|---|---|
| Frontier/原件清单 | 有明确 URL、原生年份且覆盖可解释的索引，批量精确查 B/A，计算残余 | 完整清单且残余为空时完成该净增范围；保留来源导航价值；抽样低产时降级为待复查范围 |
| `source_execution._write_result`/流式适配 | 格式解析产生可信 hostname/日期后，按微批做精确筛选与分类；局部唯一键压缩 | 目录版次依赖、日期语义待确认、未定年引用与来源链接进入保留路径；已撞 B/A 记录按统计/学习/重审需求保存紧凑见证 |
| CaptureEvidence | `missing_mask & evidence_scope_mask` 形成实际查询年；合并同 host、同范围任务；执行前复查 A | mask 为零时记录已覆盖与来源关系；补证结果到达后复查最新 A；等待当前 A 的同步完成或使用中央精确查询 |

`source_execution` 的 parser JSONL 是原件解析及重审资产。前置过滤初始作为分类 sidecar/索引插入；随后依据可复核证据、源内唯一键及已绑定规则压缩重复结果。解析/资格/来源关系记录通过明确的用途分级保存。原件完整消费回执继续绑定完整输入和结果摘要。

**渐进原件读取：** 清单 → 分层样本 → 估计产率/成本 → 选择范围 → 扩大读取 → 完成或暂停剩余范围。对于 ISO、ZIP、独立 Parquet 等随机寻址格式，使用原生目录/metadata/Range；对于 WARC、CDX、gzip、TAR、MBOX 等顺序格式，使用现有下载解析重叠及可复用前缀，按格式选择可安全继续的检查点。现有 inspect 初值为 8 MiB 步长、128 MiB 累计、2,048 范围请求和一个槽；按实际原件收益、格式、空间和提供者预算提升或转移。完整、部分、低产抽样、访问等待分别计量。

原件级退休分为：完整覆盖后确认该范围处理完毕；抽样边际价值低时保存 `paused_low_yield` 与续读位置；有新证据、版本或收益模型变化时重新开放对应范围。前缀集中度使用文件/分片/成员层级的真实抽样框估计。

## 4. P0-B：建立批量证据获取与自动结算闭环

### 4.1 复用 CaptureEvidence 并修复接合

现有 `CaptureEvidence._scan_sources()` 以 `review_pending` 的任务为入口，`_suggest()` 处理导航 HTML 和部分 PDF 文本，`_probe()` 提供 IA/Arquivo 的有限查询及回放，`export()` 导出保留证据。改造如下：

1. 以 **未解决记录范围** 为扫描和调度主体，覆盖部分已结算来源的残余；扫描身份绑定 job、parser SHA、记录范围和审核版本。
2. 扩展已有正式解析输出的 `pdf_link`（注解）、WinHelp `directory_url_control`、明确网站条目及合法历史文本引用；保留原 URL、主机匹配、页/成员位置、条目角色和年份依据。
3. 构造精确 hostname 的多来源关联与六年剩余掩码；通过标准任务身份对重复来源引用聚合。每个 origin 的原始定位和操作 lineage 独立保留。
4. 将查询或回放形成的真实记录转换为 `ReviewableEvidence`，走既有来源规则审核与中央结算。使用 `source_review` 的证据验证函数/适配层扩展原生捕获证据入口，继承权威绑定和 sidecar 规则。
5. `source_settlement` 将资格、B/A 成员关系、净增、补证成本和记录来源回传 `discovery_feedback`；反馈事件按稳定 ID 幂等处理。

建议使用独立异步证据执行 lane，挂入现有 Hub/许可与任务状态管理。下载消费者继续解析原件；provider 调度保持原有网络所有者、节奏和冷却。独立证据进程的并发用于不同许可源、缓存查询与审核 IO 重叠，实际 HTTP 速率由提供者规则和响应头决定。

### 4.2 四级证据路径

| 级别 | 输入 / 机制 | 进入下一层的条件 |
|---|---|---|
| L0 原生证据 | CDX/WARC/HTTP 观测、同期合格目录条目等原件自带证据 | 缺少明确目标年度或必要字段时转 L1/来源重审 |
| L1 本地档案匹配 | 现有 CDXJ、已获取查询缓存、已保留档案分片的批量 join | 本地覆盖不足时转 L2 |
| L2 外部档案查询 | 按 exact URL、host、合适的 domain/prefix 范围聚合 | 有合格索引记录直接送审；需要正文/字段时转 L3 |
| L3 精确补证 | 按已核实捕获记录回放、互补档案馆、来源限定目录规则 | 形成真实证据或记录明确待解决条件，按收益重新调度 |

本地索引采用 `hostname, year, timestamp, original_url, status, mime, digest, archive_provider, origin_family, source_ref, locator, query_scope_id`。按年与稳定 hash bucket 分片 Parquet，使用 DuckDB 精确 join；热数据可由 SQLite/精确索引服务提供查找。查询响应存证和索引条目共享内容身份，历史查询成本保留一次。按真实收益选择接入的档案索引，控制本地存储。

### 4.3 查询聚合、空结果缓存与 TLD 粗筛

**聚合查询：** 将同一 provider、规范化查询范围及年份窗口中的候选按成本模型合并；小型域可使用 `matchType=domain`，返回记录逐条恢复 exact hostname/year。大型共享托管域优先采用 exact host 或更窄 prefix；根据首批响应、行数上界和分页成本动态调整。查询覆盖以实际请求和分页契约为准；逐年完整查询沿用 `annual-cdx`、响应缓存和续取标记。域级 `collapse=timestamp:4` 仅适合作为范围探查，完整主机年度恢复采用原始可区分键及逐页处理。

**空结果缓存（negative cache）：** 键为 `(provider, query_scope, year_mask, filters, provider/index version)`；值包含完整性、response_ref、cursor、观察时间、有效期、返回原因。完整成功且空结果的查询在其有效范围内复用；有限 limit、截断、429、503、连接中断、授权等待分别进入 `sample_empty`、`resume_due`、`waiting_provider`、`waiting_access` 等状态。遇到索引版本、覆盖窗口或有效期更新时精确刷新。采用本地唯一键与共享请求身份避免跨原件重复撞同一空范围。

**历史粗筛：** 官方计分 TLD 集和有据可查的历史后缀表决定可贡献年份。明确晚于 2001 才具备相应后缀的候选进入年代隔离。现代服务名称等弱特征作为排序信号，采用具体历史记录确认。原始 URL、候选年份、来源角色和证据类型保留可追溯。

**优先级：** 依据目标 TLD 权重、缺失年份数、独立观察祖源、补证成功率预测、查询成本与等待年龄计算预计每请求净 EED。对合格原生索引直接采用；回放需求由审核策略判断。

### 4.4 时间语义与证据资格合同

| 日期/载体 | 实际语义与处理路径 |
|---|---|
| WARC/CDX 捕获时间 | 同一记录 URI 与原生时间戳；验证实际状态、类型、定位等规则要求 |
| 同期编辑型目录 | 真实出版/版次与具名网站条目关系；来源限定裁决 |
| HTTP/Squid 日志 | 原生访问时间、方法、目标 URI、响应与数据定义；核对竞赛资格后审核 |
| ISO/目录文件记录时间 | 原件或成员年代线索；定位具体内部网页和条目 |
| Usenet/邮件/BBS 发布日期 | 具体通信记录日期和引用关系；补证路径或经明确规则认可的直接依据 |
| DNS/WHOIS | 主机或注册历史线索；与网站捕获证据关联 |
| Last-Modified/上传/馆藏入藏时间 | 内容修改或保管时间；通过原始对象关系寻找真正观察年份 |
| 产品年份、版权数字、邮编、电话、后世回忆 | 按字段语义分类为产品/文档/描述线索，提取网站候选后走补证 |

直接资格以证据所描述的网站、目标时间和真实载体之间的绑定为核心。现代馆藏页面可以指向可靠的同期原件，审核沿原始版次、成员或捕获定位取得依据。对每个审核规则保留 `source family/scope + rule revision + independent QA + evidence role + date semantics`。对原件已释放的重审，优先使用保留证据与定位，必要时按具体缺失范围恢复获取。

## 5. P0-C：效益指标、双奖励与延迟信用

### 5.1 T05 统一来源效益漏斗

`pipeline_metrics.record_batch()` 已支持来源族、节点、阶段微批统计和幂等事件。直接扩展计数器与已有 rollup。逐条数据先由微批计算唯一键与分母，随后写入事件/汇总。记录事件 ID、scope、ancestor lineage、authority/A revision、规则版本、时间窗口和 recorded/fixture 类型。

| 指标 | 定义 / 分母 | 决策用途 |
|---|---|---|
| 原始吞吐 | 原始行/s、原件字节/s | 定位 IO/CPU 瓶颈 |
| 唯一候选键 | 同一 scope 的 distinct `(h,y)`；未定年另列 host/引用 | 估算后续工作量 |
| 证据资格率 | 合格键 / 已完成裁决的唯一候选键 | 评估原生证据或补证转换 |
| 候选碰撞率 | 候选键命中 B / 对 B 完成精确查重的候选键 | 早期来源筛选 |
| 合格碰撞率 | `count(Q_s ∩ B) / count(Q_s)` | 评估来源与基线的重叠 |
| 固有 EED | `W(Q_s ∖ B)` | 学习矿藏密度、相似来源推荐 |
| 净 EED | `W(Q_s ∖ (B ∪ A_t))` | 实际结算、资源选择 |
| A 重叠率 | `count(I_s ∩ A_t) / count(I_s)` | 当前剩余价值、退休 |
| 网络效益 | EED / 实际接收 GB（另列上行 GB） | 网络调度 |
| 算力效益 | EED / Core-Hour；采用进程/线程实际 CPU 时间或有效 CPU 计量 | 计算调度 |
| 请求效益 | EED / 实际档案、原件、目录请求数（分类） | provider 配额 |
| 存储效益 | EED / 持久净新增 GB；峰值工作空间独立报告 | 回收策略 |
| 补证收益 | 成功资格键、固有/净 EED、每请求收益、成熟成功率 | 方法选择与来源反馈 |
| 阶段时延 | ready、pending、inflight、等待原因、队列年龄分位数 | 资源均衡 |

成本来自实际请求、字节、CPU、活动时间、等待时间、磁盘及已知费用；并行任务 effort 与全节点 wall time 独立。零分母使用明确的 `undefined`/`no_cost_observed` 状态；未知成本独立记录。候选/已审核/已结算口径分别展示，来源族与采集祖源均可聚合。同一原件版本产生多次审核时使用 scope/revision 对齐。

抽样筛选情况下，候选碰撞率采用实际查重；合格碰撞率和固有价值采用有标签的分层审计估计，并报告样本框、分母、置信区间及覆盖范围。全量合格键可直接复算真实值。99% 高碰撞作为初始降级触发信号，最终资源选择依据剩余容量、净收益区间和成本；体量巨大的来源保留价值充足的具体分片。熔断状态支持定向恢复。

### 5.2 双奖励消解先占偏置

两个来源 X、Y 各含 1000 个合格基线外键，重叠 900，假设单位权重为 1。X 先结算时，X/Y 固有价值均为 1000，实际边际贡献分别为 1000/100，联合净贡献 1100。对调结算顺序后，两者固有价值保持一致，边际贡献随 A 更新交换。

`discovery_feedback.py` 增加按真实 scope 计算的 `intrinsic_key_count/eed`、`marginal_key_count/eed`、`a_overlap_count/eed`、`b_overlap_count` 和 maturity。现有 `discovery_reward_arms` 等滚动汇总增加对应维度或兼容视图。`discovery_learning.py` 保留中间标签 `source_located`、`core_year_content`、`evidence_bearing`，再将双奖励用于操作选择模型。A 命中来源的固有价值依赖该来源自身的资格确认；省略深入审核的记录通过分层审计估计。镜像、同 record 衍生物和重复 ACK 采用已有来源身份与撤回/替换统计。

训练端分开四类信号：固有矿藏价值、当前边际价值、桥梁发现价值、资源成本。桥梁发现价值通过真实子来源、已确认原件和后续审核反馈建立；祖先学习信用采用确定性归一化的路径权重（如按最短见证路径衰减后归一化），权威账本仅使用唯一净增。多父来源的 credit 分配记录版本和关系，支持重放。

### 5.3 T07 延迟奖励、成熟 cohort 和纠错

贯穿所有任务的 `operation_id/scope_id` 连接发现、下载、解析、审核、补证及中央结算。采用现有 discovery nodes/edges、成本事件、批次和 epoch 记录，补齐映射表或 receipt 字段。对 `proposed/dispatched/consumed/evidence_pending/reviewed/settled` 状态分别报告已付成本、完成范围、pending 年龄、预计结果。

```
confirmed_reward(a,t) = W(截至 t 已确认的真实集合)
predicted_pending(a,t) = E[尚待审核/补证范围的未来边际 EED | 当前观测]
planning_value(a,t) = confirmed_reward(a,t) + predicted_pending(a,t)
```

实际统计采用 confirmed；预测仅进入调度与容量模型。模型分别展示成熟 cohort 的单位成本收益、全部已付成本、待结算成本、待定范围和延迟分布。来源结果晚到时追加同一操作的 outcome，更新充分统计，使用稳定收据去重。部分完成的数据按真实覆盖范围训练；未知标签进入待定队列。结算顺序变化的收益变化由 A revision 表达。

规则纠错通过证据/审核版本的影响查询确定受影响键，再查看替代有效见证；追加 correction/retraction 事件、更新权威 A、重建相应训练统计和节点增量。原历史收据留作审计，当前贡献以有效状态为准。

## 6. P2-A（与 P0 并行）：高密度来源供应与主动发现

### 6.1 观察机制划分与成熟组件

来源平台作为入口；原始观测祖源、实际载体和证据机制作为资源选择与统计主体。同一历史抓取数据的不同转存站共享采集祖源。按证据形成机制组织六类矿脉。

| 来源族 | 优先挖掘对象 | 推荐组件 | 证据转化路径 |
|---|---|---|---|
| 原始网页捕获 | 国家/区域档案、历史爬网、研究 WARC/CDX、离线抓取集合 | warcio、pywb/CDX 模型、DuckDB、PyArrow | 原生捕获证据审核；批量差集 |
| 网络访问观测 | Squid/代理访问日志、历史 HTTP 测量、真实请求/响应记录 | 流式文本、CSV、分片列式扫描 | 依据数据定义核原生日期、URI、响应及网站资格 |
| 离线互联网 | 目标期网页合集、离线浏览光盘、杂志附盘、Shareware | PyCdlib、xorriso、已有 WinHelp/InstallShield、后续 HFS 适配 | 内部网页与 URL 映射、目录版次、直接或补证 |
| 同期编辑目录 | 政府、学术、商业、行业、区域网站名录、年度指南 | pypdf、lxml、规则工厂 | 网站条目及版次证据；精确选择字段 |
| 历史通信网络 | Usenet、邮件列表、BBS、FidoNet 等可公开档案 | mailbox、原生消息边界、文本状态机 | 同期引用、目标 URL、批量补证或来源限定资格 |
| 互联网基础设施 | DNS/WHOIS、FTP 镜像目录、`ls-lR`、`INDEX.TXT` | 原生索引、流式状态机、批量查重 | 主机/服务历史线索，关联网站证据 |

前两类优先验证可产生大批原生证据的对象；离线互联网及同期编辑目录提供差异化观测机制；通信与基础设施承担候选拓展和低成本补证。先验优先级由具体库存、访问条件、资格率和新颖率更新。Crossref、DataCite、Zenodo、IA 馆目、Wikipedia、finding aid 主要负责发现上述来源母体。

沿用项目正式规则与既有来源处置：Common Crawl 候选保持排除状态；已完成的 LAW WebBase、具体 DMOZ 版次与已消费字节保持退休；出现明确新版本、新成员或已知漏提取记录时，对应范围进入残余恢复。邮件、外部数据申请和付费访问采用现有用户授权流程；可公开资料、已有原件和保留结果作为默认供给路线。

### 6.2 首批具名来源操作（真实链路验证）

| 路线 | 首个执行操作 | 取得的结果与扩展路径 |
|---|---|---|
| Minami 离线网页系列 | Archive95 Backlog → Discmaster 系列 → IA `minami-00`；核对已消费账本与具体 `Minami 00.iso` | 按内部 URL 映射、网页和版次试解析；合格记录/明确覆盖缺口反馈后枚举其余真实期次。既有文档记录该 ISO 442,984,448 B；身份核实使用实际 metadata |
| Internet Scout | 官方 past issues 枚举 1996—2001 真实期次，优先保留的未审范围 | 期次出版日期、网站标题、原文 URL、相邻评述、定位；采用来源限定目录规则，按实际期次增量推进 |
| GovInfo GOVMAN | `GOVMAN-1997-05-30` 的真实 package/granule，定位 Electronic Access（既有核查页 633–635） | 机构年版与具名网址，保存实际页码；枚举目标期真实 granule、区分现代导航与原始条目 |
| Arquivo / UKWA / JISC | 核对实际目录、未消费分片、已有本地索引和原始采集祖源 | 优先批量目标年索引；Arquivo 官方清单中的 `IA.cdxj` 是一条具体索引研究路线，约 46G 为历史核查的完整条目大小；依据目标年分片和净产率决定读取规模 |
| UMN 1996–2000 Link Lists | 获取实际 manifest、README、可用文件定位 | 核原生日期、链接角色、exact host 恢复；确认资格机制与范围后批量处理 |
| 旧代理/通信/镜像项目 | 由研究 Agent 沿明确论文项目、机构数据目录、系列索引和同源关系寻找具体文件 | 对每个具名原件输出版本、实际链接、访问条件、数据定义、剩余范围及抽样方案 |
| 已保留目录/介质结果 | 扫描 `review_pending` 及部分 settled 残余；核现有 New Riders/Harley/Bookshelf 等真实任务 | 复用解析资产，先重审/补证，再按有据可查的漏提取范围恢复成员 |

每条路线先检查生产 acquisition/operation ledger，已完成范围复用收据，待完成范围绑定真实原件。Minami、Scout、GOVMAN 三条用于验证不同证据机制的全链闭环；批量原始观测与索引路线承担规模化容量探索。所有路线的真实新增容量以当前 B/A 审核和抽样结果更新。

### 6.3 来源供应图与六类操作

复用 `discovery_nodes/edges`、`source_inventory`、`source_research_assets` 和原生关系。节点层级：机构/项目 → 馆藏/系列 → 期次/版次 → 原件/清单 → 分片/成员 → 证据记录。关系包括 `contains`、`edition_of`、`has_file`、`derived_from`、`mirror_of`、`cites`、`next_page`、`observed_in`、`captured_by`。每条真实边绑定原文见证、定位、对象版本和关系类型。

| 操作 | 参数化动作 | 完成标准 |
|---|---|---|
| `discover_collection` | family × 机构/区域/主题 × QueryPrimitive × 历史/访问约束 | 找到具有真实定位与历史关联的馆藏/项目，或形成明确的已查范围 |
| `enumerate_editions` | 具体系列 × 目标年份 × 原生分页/目录 | 实际期次清单与分页范围完成；每一期单独状态 |
| `bind_original` | 版次/record × manifest × file/member | 原件 URL、版本、大小/摘要、格式与来源关系绑定 |
| `inspect_remaining` | 原件 × 未读分片/成员 × format adapter × 预算 | 覆盖位置、证据统计、继续/暂停条件及实际成本 |
| `recover_evidence` | 已保留记录 × 缺失年份 × 资格/补证策略 | 审核结果、补证回执、净贡献及残余范围 |
| `refresh_manifest` | 可变清单 × ETag/Last-Modified/实际内容版本 | 增量新增原件或更新记录，保留版本与刷新收据 |

操作由横向（同类机构）、纵向（馆藏到原件）、时间（同系列全期次）、血缘（原始采集者与独立项目）、内容回流（已有原件导航）、残余恢复六种遍历方式生成。已知某年版次作为扩展依据，同年其他真实期次保持独立枚举。原生 API 明确关系优先直接投影；HTML 目录使用真实 DOM/tag-path 与规则工厂。

### 6.4 剩余容量估计器与退休条件

建立 `SourceInventory` 逻辑视图：`scope_id, family, origin_family, object_version, remaining_ranges, size/records, qualification_mode, observed_outcomes, cost, coverage, estimate_version, next_operation`。沿用已有来源库、库存及研究资产状态。对具有唯一键抽样框的来源定义：

`Z(h,y) = w_TLD(h) × 1[qualified] × 1[(h,y) ∈ D_s(t)]`。

`V_remaining(s,t) = N_remaining(s) × E[Z | remaining scope, A_t]`。

也可写为 `N × q × n × mean_weight_new`，其中 q 为已定义候选键的资格率，n 为合格键的全局新颖率，平均权重条件于实际新增合格键。优先直接测量 Z 的联合结果。不同来源的估计库存通过精确重叠或分层重叠估计求联合规模；同一祖源、版次与相邻分片独立标记。各来源库存下界与样本区间作为调度依据。

| 信息条件 | 默认获取估计的方式 | 后续执行 |
|---|---|---|
| 完整结构化索引 | 精确全量 B/A 差集，依据实际资格字段形成待审核/已合格范围 | 直接消费有价值分片 |
| 文件或期次清单 | 分年份、版次、文件/分片随机抽样；依据已知入样概率做整群估计 | 优先高潜真实范围，逐批更新 |
| 原件与成员表 | 分层抽取不同类型、大小、目录成员；按可解释范围测量 | 用 inspect 逐步扩展或调整预算 |
| 馆藏/论文线索 | 真实清单枚举与原件绑定；建立可获取抽样框 | Agent 输出具体操作或访问/格式研究工作单 |

初始探索可采用每个具名范围 20,000 个随机唯一键（框较小时全量），或按成员/版次做带入样概率的整群样本。样本量结合成本和目标下界调整；采用一侧 95% 区间、分层权重和多次观测的显著性预算。完整零产、部分抽样低产和待解决范围分别记录。容量持续更新：净收益低于资源机会成本时暂停；完整已消费范围退休；新版本、规则修复或证据补齐时按范围恢复。

## 7. P2-B：操作级决策、在线学习与 RSI

### 7.1 T06 从配方补给升级为操作生成器

现有 `source_supply_planner.refill()` 在 provider 队列空时主要从 `_questions()` 固定次序选择可用配方。重构为 `propose → choose/reserve → dispatch → finish`，复用 `DiscoveryEpoch` 和 `competition_cycle`。建议接口：

```python
proposals = propose(source_graph, inventory, outcomes, available_budget)
action, receipt = choose_and_reserve(proposals, policy, resources)
dispatch_to_existing_frontier(action, receipt.operation_id)
# existing jobs and evidence receipts eventually update the same operation
finish_or_update(operation_id, outcome_receipts)
```

提案生成在低水位、预计库存不足、提供者恢复、manifest 更新、真实收益反馈或规则修复后运行；只在资源可用范围物化可执行操作。保留已授权的续读、租约和分页检查点。水位采用 **预计可消费工作时长/字节/净 EED** 而非任务个数。例如初始设定 ready 库存为 6–24 小时工作量的软区间，按真实平均/尾部时长和空间容量调节；预取元数据和原件工作分开背压。一个 provider 的等待事件让其他可用 provider 与本地原件继续推进。

### 7.2 两级选择机制

**外层**选择来源族与操作模板 `(family, operator, constraint, scope)`；**内层**选择具体 API 请求、目录链接、原件或成员。内层复用当前增量 MultinomialNB、单类余弦、Beta 平滑统计与实际来源图特征。外层先用可解释成本效益排序，积累真实决策日志后对照成熟 contextual-bandit 实现。

建议外层分数：

`S(a) = E[marginal EED(a)] + β × U(a) − λᵀ E[C(a)]`

其中 U 为来源不确定性/潜在信息收益，C 为 CPU、字节、请求、存储、审核与 Agent 成本向量；λ 按资源紧缺度调整。需要比较同类可执行任务时，辅以 `E[ΔEED] / (ε + λᵀE[C])`。连续 EED、资格标签、来源相关性和延迟成本分别建模；二项模型用于对应成功事件，连续收益采用实测分布/回归或分层收益模型。

默认分配 65% 高收益来源消费、20% 新矿脉探索、15% 残余恢复与技术修复（可调初始比例）。冷启动探索按 15%–20% 的实际受限资源预算实施，可在新矿脉明显不足时提高。某类任务暂时缺少可执行项时，释放该类闲置额度给具备真实任务的类别。资源回到对应类别时按已付成本恢复配比。已进入有效续读的高收益任务保留合理资源份额。

### 7.3 策略学习、日志与成熟组件

| 能力 | 推荐实现与接入点 |
|---|---|
| 原生清单与结构化 metadata | 现有 `source_inventory`、extruct、提供者 API；沿真实关系展开 |
| 聚焦爬取/链接分类 | ACHE 的 focused crawling、入口学习和多样化理念，接入现有 `discovery_rank/learning` |
| 来源图与策展 | Hyphe 的图结构/状态方法，复用已有节点与边 |
| 结构路径学习 | 目录 DOM tag-path、link locator、template revision、角色；先以简洁路径簇排序，再对照已有文档调研的 sleeping-bandit 研究 |
| 可变馆藏 | ETag、Last-Modified、原生分页，按确切机构端点适配 OAI-PMH/IIIF/ResourceSync |
| 操作级策略 | Vowpal Wabbit ADF 作为动态 action-set contextual bandit 对照，MABWiser 的 LinUCB/LinTS 作为可选离线对照；依据数据选择单一生产内核 |
| RSI | 现有 RSIforme ResearchController、`competition_cycle`、明确操作评价器；围绕真实 recorded 结果搜索受限策略 |

决策收据保存候选集身份、可用约束、特征版本、选择模型、决策时间、实际选择概率（随机策略）、预算、操作/任务映射、反馈版本及延迟结果。确定性策略记录选择规则及排序；概率评估使用真实随机决策记录。对照实验采用相同来源范围与预算、冻结身份和真实结果，评价全局净收益、固有价值、成熟延迟、资源成本及覆盖多样性。

### 7.4 Agent 自进化的四类工作单

| 角色 | 输入 | 输出与验收 |
|---|---|---|
| Source Research | 来源缺口、具体图节点、现有覆盖、产率/成本 | 带真实见证的 SourceOperation、范围、对象定位、预期证据类型、停止/扩大条件 |
| Adapter/Rule Encoder | 已绑定原件或失败样本 | 最小复现、可复用 adapter 或 finite rule、训练语料、字段主体/时间语义与资源预算 |
| Independent Quality | 候选规则、独立留出集、真实原件/证据 | 精确语义匹配、性能/资源验收、资格反例、来源覆盖与错误范围 |
| Steward / RSI | 实测成本、净收益、待办、候选策略/规则 | 采用版本、回退路径、定向重投影/重审、更新决策模型及后续操作 |

常规生产按确定性程序执行。Agent/RSI 用于工作单的研究、规则编制、策略搜索和维护；独立 QA 负责验收。研究配置绑定输入、候选范围、评价器、训练语料和预算。生产采用绑定真实对象身份及合格验收收据。

## 8. P1-A：统一解析架构与确定性规则工厂

### 8.1 T08 物理解码、语义提取、证据裁决三层接口

采用现有 `source_execution` 作为原件解析唯一主入口。物理解码输出带来源位置的流或记录；语义提取将其转化为 Observation；证据审核按来源限定规则构造 ReviewableEvidence。

```mermaid
flowchart LR
    A[原件和版本] --> B[物理解码 adapter]
    B --> C[带定位的原生记录/文本]
    C --> D[确定性语义规则]
    D --> E[Observation]
    E --> F[来源限定资格规则]
    F --> G[ReviewableEvidence]
    E --> H[补证任务]
    H --> G
```

| 格式/载体 | 物理解码 / 成熟组件 | 语义规则 |
|---|---|---|
| WARC、ARC | warcio、原生记录头 | 捕获时间、URI、响应和内容角色 |
| CDX/CDXJ | 现有流式字段解析 | 原始 URL、时间戳、MIME、状态、digest |
| Parquet/CSV/TSV | PyArrow、DuckDB、原生 CSV | 原生 schema、列与日期主体映射 |
| JSON | ijson、JSON Pointer | 局部结构化字段与对象关系 |
| HTML | HTMLParser、lxml、extruct | XPath、结构化 metadata、条目角色 |
| PDF | pypdf、页/annotation 定位 | 文字块、表格、目录与真实链接 |
| ISO9660/归档包 | PyCdlib、xorriso、原生 TAR/ZIP、成员定位 | 根据真实成员 MIME/格式继续分派 |
| HFS、其他历史介质 | 以具体原件和最小复现驱动成熟解码器评估与 adapter | 复用内部成员的通用规则 |
| WinHelp/MediaView/InstallShield | 已有格式 adapter，继续完善特定格式版本 | 文本块、URL 控件、目录角色 |
| README、FILE_ID.DIZ、BBS、ls-lR、INDEX.TXT | 字符编码与行/块边界解析 | 有限正则、状态机、字典、固定宽度字段 |
| Usenet/邮件/FidoNet | 原生 message/container 解码，mailbox 等成熟组件 | 原生头字段、消息时间、正文引用与角色 |
| 代理日志、非标准日志 | 原生记录分割、字段语义文档 | 时间戳、HTTP URI、方法、响应及位置 |

每种物理格式 adapter 按真实格式特征宣布 capability，并报告完整性、解码版本、成员位置和覆盖。历史二进制格式通过独立的解码 adapter 维护；同一语义规则可复用于多个格式解码后的文本。

### 8.2 规则工厂的有限语言与生产集成

合并开发分支既有 `runtime.py`、`workbench.py`、`store.py`、`tasks.py`、`research.py`、`research_evaluator.py`。保留现有域/页型/路径 scope 和 metadata 投影方式。工厂扩展至 `input_kind + record_scope + rule_revision` 的原件语义规则。现有结构化 metadata、JSON script、JSON Pointer、XPath、lookup 通道保留原合同，增加如下有限通道：

| 通道 | 语言与限制 |
|---|---|
| `line` | 有界行长度、有限字段分隔与命名捕获 |
| `text_block` | 声明式记录起止、最大块大小、块内局部字段 |
| `fixed_width` | 固定字段位置与宽度、编码映射 |
| `state_machine` | 有限状态集合、明确转移与输出、终止条件 |
| `table` | 有界列/行、真实表头、字段映射 |
| `lookup` | 明确字典、日期格式、枚举映射；未知值进入明确状态 |

以下为拟议 DSL 示例，具体语法以实现后的版本化 schema 为准。该规则提取日期与链接及其角色，资格由来源审核规则裁决。

```json
{
  "schema": "creeperman-text-rule-v1",
  "id": "historical-directory-text",
  "version": 1,
  "input_kind": "decoded_text",
  "scope": {"origin_family": "named-edition", "member_pattern": "DIRECTORY/*.TXT"},
  "channel": {
    "mode": "text_block",
    "record_start": "^[0-9]{4}-[0-9]{2}-[0-9]{2}",
    "fields": {
      "date": {"type": "date", "format": "yyyy-MM-dd", "semantic": "directory_edition"},
      "url": {"type": "http_url", "required": true, "role": "directory_entry"}
    }
  },
  "limits": {"max_record_bytes": 16384}
}
```

拟议接口 `run_rule(spec, decoded_record, context)` 复用 `parser_factory.runtime` 编译和版本管理，返回现有标准 Observation 或来源 metadata 记录。`source_execution._member_parsed`、`_parsed`、`_write_result` 通过确定性适配层调用已采用规则；Pages/Frontier 的完整 HTML 仍沿既有投影入口。原生解析输出及 `reference_signature`、profile、manifest 校验保持一致。

`date_semantics`、日期主体、目标 URL 和角色必须随字段一起输出。通用规则的结果进入待审核状态；具体来源审核规则处理年份资格。完整记录包含原始 URL、精确 hostname、实际日期值、标准日期、证据位置（成员/页/行/字节）、原件摘要、来源身份和规则版本。

### 8.3 T09 独立 QA、性能门禁与影子采用

推荐 Google RE2/兼容线性匹配实现作为 Agent 生成正则的执行后端；仅开放明确支持的正则子集、局部字段及资源限制。状态机、XPath、JSON 解析和物理解码同时受到输入大小、输出条数、内存与进程超时控制。Python、Linux、Windows 依赖安装与版本通过实际运行测试确认，能力声明在 worker 领取之前完成。

| 质量门禁 | 验收方案 |
|---|---|
| 语义 | 独立留出集完整记录精确匹配，包括日期主体、链接角色、原文位置、字段缺失、合法空态 |
| 样本独立性 | Encoder 使用训练样本；Quality 持有真实独立留出；构造 fixture 与 recorded 分开 |
| ReDoS | 长重复字符串、近似匹配失败尾部、嵌套块、超长行、畸形编码、正则拒绝分支；测量随输入长度的增长 |
| 性能 | 普通有界 16 KiB 文本记录以 2 ms 为建议初始目标；在固定测试硬件上报告中位、P95/P99、最大值和吞吐；按格式与长度设定预算 |
| 资源 | 内存峰值、最大输入、最大输出、深度、临时磁盘、解压比；Worker 进程 watchdog 负责隔离、恢复与重新领取 |
| Fuzz | Hypothesis 或固定种子生成畸形输入、截断与编码反例；记录触发样本和对应规则身份 |
| 可复现 | 固定原件/样本、rule revision、引擎版本、依赖与输入摘要；输出及资格结算一致 |
| 发布 | 影子对比 → 独立核查增量和差异 → 小范围采用 → 正式启用；回退切换规则版本及定向重投影 |

当输入超过声明范围时，按明确的 `record_too_large`、`decode_required`、`rule_contract_failure` 或 `resource_budget` 状态进入相应维护任务；格式支持缺口进入 Adapter，模板缺口进入 Encoder，日期/证据歧义进入 Quality。QA 通过的规则绑定 exact scope 和真实版本，采用由 Steward 执行。

影子阶段优先使用已保留样本与抽样原件，控制重复解析成本。生产正常执行一次采用规则；需要对照的范围由实验配置单独声明。已有 Discmaster、馆目 HTML、真实 PDF/Help/文本目录作为首批语料扩充候选。规则重审沿现有 `source_retained_review` / `source_directory_rules` 机制进行。

## 9. P1-B：统一消费、列式微批结算与分布式资源

### 9.1 T11 消费路径收敛

| 现有服务 | 收敛目标 | 迁移方式 |
|---|---|---|
| `source_worker` / `source_hub` | 统一 SourceTask、租约、网络许可、结果确认与回收入口 | 保持现有主线并扩展能力字段 |
| `optical_worker` / optical hub | 光盘成员定位、Range、特殊原件传输 adapter | 兼容旧入口，逐步迁移任务身份、manifest、结果确认；特殊读取保留 |
| `replica_worker` / replica hub | 本地多盘 CDXJ 批量扫描 adapter | 统一结果提交与证据契约，保留盘内高效 B/A 扫描 |
| Temporal | 特定离线批处理及旧作业兼容 | 通过显式作业入口运行；常驻 crawler 使用原生队列 |

每个节点登记 CPU、内存、磁盘位置/空间、缓存原件、可用网络、parser capability 和当前负载。调度优先数据就近、能够复用原件、已具备正确格式能力的 worker；断线节点由租约回收和持久 journal 接管。跨节点传输采用已有 Tailscale HTTPS 认证与中心预算协调。每个 provider 使用实际网络许可、robots、Retry-After 与持久冷却；节点扩容主要提高本地处理、不同许可源及独立原件并行度。

### 9.2 T10 Parquet 微批 + DuckDB 精确结算

保留 SQLite/WAL 负责本地控制平面、小型事务和权威账本兼容。高容量候选、审核和差集采用数据平面的压缩 Parquet 与 DuckDB。当前 `source_review.review_to_file()` 按本地 SQLite sidecar 分组，`source_settlement.Coordinator._records/consume()` 读取通过验证的审核记录；先在这两个实际入口添加批量通道。

| 数据层 | 职责 |
|---|---|
| SQLite | 来源、任务、租约、策略状态、版本、事件、发布指针、幂等收据 |
| Parquet | 局部 unique host-year、审核状态、证据 ref、日期语义、原始定位、来源/操作 lineage、authority 与 rule revision |
| DuckDB | 批量精确 JOIN/ANTI JOIN、按 TLD 权重聚合、数据分片扫描、外存执行 |
| 中央 Coordinator | 校验 manifest、当前权威 B/A、证据与规则、单一事务提交、发布 A delta/checkpoint |

建议初始测试 10 万–100 万行一批，另设 1 万、1000 万行基准；以批量处理延迟、内存、上行、磁盘和 writer 压力自动调节。网络传输采用现有授权上传、内容摘要、续传及 ACK。批文件按 `(year, hash_bucket)` 或真实范围分区；hostname 始终保存精确字符串，hash 作为分区/加速索引。每个微批内对键去重，并保存相应证据多值关系或独立证据表。

拟议差集 SQL（具体字段依实际 schema）：

```sql
WITH q AS (
    SELECT DISTINCT hostname, year
    FROM read_parquet('reviewed_batch.parquet')
    WHERE review_status = 'verified_web_year'
)
SELECT q.hostname, q.year
FROM q
ANTI JOIN baseline b
    ON q.hostname = b.hostname AND q.year = b.year
ANTI JOIN accepted a
    ON q.hostname = a.hostname AND q.year = a.year;
```

`qualified` 与 `verified_web_year` 由已验证审核记录提供，中央再次核对批次、证据/规则/authority 绑定。实际计算还包含 I/C 集合、A overlap、完整/部分 scope 和官方精确权重。DuckDB 的实际 JOIN 方式（hash/merge、分区、spill）由执行计划、内存、磁盘和真实分布决定。

### 9.3 原子性与迁移协议

1. Worker 生成临时 Parquet，完成 schema、行数、摘要、证据 ref 和审核策略校验后原子发布到 outbox。
2. Hub 按已有上传协议接收并检查摘要/长度；以 batch ID + manifest hash 登记 durable receipt。断线后复用已完成传输或续传进度。
3. Coordinator 以当前权威 A revision 执行批量精确差集；单一写入者提交新键、见证关联、奖励与回执。若版本变化，重算受影响批次。
4. 原子发布 A 更新，持久化全局 revision；Worker 收到完成 ACK 后释放临时批文件及符合回收条件的原件。
5. 重放已提交 batch 返回同一收据；摘要或内容版本变化进入明确的新批/纠错流程。

初期列式计算采用 shadow/兼容模式，`discovery_seen` 保持权威 A，DuckDB 输出与现有 Coordinator/Decimal 对照。通过真实吞吐对照后，选择 SQLite 事务批量插入、分区权威表或单写者 DuckDB 数据库；最终采用一个权威提交者及一个逻辑 A。若选 DuckDB 权威存储，先完成双读一致性、备份、恢复、原子 revision 和旧 receipt 兼容，切换由明确版本迁移事件控制。

A 发布先测现有累计快照重写开销，再实施增量 delta + 周期 checkpoint；支持 additions/retractions。按节点实际版本同步，完整性缺口触发 checkpoint 恢复。多个 worker 并行提交的奖励由中央序列化确认，节点局部 A 是效率优化。

### 9.4 存储生命周期与带宽

| 数据对象 | 生命周期与空间策略 |
|---|---|
| 已确认完成原件 | 原件获取、完整校验、结构化证据持久确认、回收；沿既有完成回收协议释放最后一份副本 |
| 在途/暂停原件 | 保留可复用区间与检查点；按价值和空间预算调整；退出范围记录位置与既有成本 |
| 完整 parser / source review | 按可复核性、来源图、重审需求分级保存；采用列式压缩、内容寻址、重复见证合并 |
| 命中 B 的重复数据 | 以用途为条件保存必要统计、合格抽样、来源导航和见证；源内重复压缩 |
| 命中 A 的重复数据 | 保留固有价值、替代证据与 lineage，按 scope 去重压缩 |
| 已合格新增证据 | 长期保存实际可复核内容、原文位置、原件摘要、规则身份和历史提交回执 |
| 未定年/待补证 | 紧凑记录、来源定位、缺失年份、覆盖状态和预期成本；完成后转对应审核资产 |
| 已确认中间 Parquet、临时成员 | 完成 ACK 后回收；保留收据与必要审核资产 |
| 反馈和指标 | 微批聚合、版本化模型、有限窗口；保留足以复算关键真实结算的收据 |

空间优先采用原件就近、按盘完整 B、副本去重、Range 缓存和按需复用。已有顺序格式边下载边解析；ISO/Parquet/ZIP 等按格式使用完整文件、内部可寻址成员或有预算 Range。对已绑定原件采用经校验的同一增长文件，减少重复磁盘写入。压缩与去重保留原始证据中支持年度资格的必要信息，使原件释放后仍可追溯和重审。

## 10. 全局产能控制与 30 万 EED / 日的量化路径

### 10.1 目标反推

定义 N 为每日不同候选 `(hostname,year)` 数量，q 为资格率，n 为合格键相对当前 B/A 的新颖率，w̄ 为新增合格键平均 EED 权重。目标：

`R_day = N × q × n × w̄ = 300,000`。

因此 `N_required = 300,000 / (q × n × w̄)`。下表以 q=0.60、w̄=0.65 作为条件场景，逐步使用实测参数替换。

| 全局新颖率 n | 每日所需不同候选键 | 24h 平均键/s | 7 日不同候选键总规模（条件估计） |
|---:|---:|---:|---:|
| 10% | 7,692,308 | 89.0 | 53,846,154 |
| 5% | 15,384,616 | 178.1 | 107,692,308 |
| 1% | 76,923,077 | 890.3 | 538,461,539 |
| 0.1% | 769,230,770 | 8,903.1 | 5,384,615,385 |

新颖率由 0.1% 提升至 10%，条件输入需求下降 100 倍。真实产能控制器持续更新 q、n、w̄、候选重叠和原始行到唯一键的膨胀系数 κ。若每天有效工作 H 小时，必要的原始记录处理速度为 `κ × N_required / (3600 × H)`。吞吐基准目标采用该真实需求的两倍处理能力作为建议余量；有效网络、审核、供给和磁盘容量也分别满足约束。

**外部 API 路线的容量换算：** 若每次实际档案请求有 40% 的概率产生 1 个净新增键，平均权重 0.65，期望每请求 0.26 EED，独立承担 300,000 EED 需约 1,153,847 次请求/日。此条件场景说明原生批量证据、聚合索引和本地补证是主要扩容路径；外部档案 API 以实际提供者允许的请求预算和每请求产出分配。域级查询聚合产生多键时，使用实测每请求净 EED 重新换算。

### 10.2 存量、供给与处理能力联立

定义：

- `Inventory(t)`：当前剩余来源范围的联合可实现净 EED 容量估计（按 B/A、证据和重叠更新）。
- `Supply(t)`：单位时间新发现并绑定的预计可消费净 EED。
- `Processing(t)`：按实际资格率、新颖率、权重及资源约束折算的端到端净 EED 处理能力。
- `Actual(t)`：权威账本在时间窗口内的真实净结算。

日目标同时依赖可消费库存、有效供应、网络/CPU/审核/结算能力。以真实的 72h 试运行和 7 天连续观察分别验证短期与持续性。72h 容量窗口对应 900,000 净 EED；7 日目标对应 2,100,000。先按具体原件、完整索引或可解释抽样估计建立联合库存下界，随后用真实结算验证预测。

来源估计可参考既有 12 月 8 日计划的条件示例：在固定 `.com` 唯一键抽样框中随机抽取 20,000 次，360 次同时合格且全局新增，采用 0.6321 的示例官方权重，计算一侧 95% Clopper–Pearson 下界约 0.01648 的新增概率，约 0.01042 EED/候选键；再结合实际日供给 3000 万候选键的条件，得到约 31.25 万 EED/日的收益下界估计。抽样假设、来源覆盖、重复权重、持续供给及真实 A 更新分别记录。对有限版次/分片使用适合的设计估计，持续刷新结果。

### 10.3 自动资源反馈

| 当前限制（依据实测指标） | 自动调度 / 维护动作 | 验收 |
|---|---|---|
| 可消费库存低、ready 小于水位 | 提升 `discover_collection/enumerate_editions/bind_original` 的提案额度；研究 Agent 拓展具名来源 | 产生有见证的原件与可执行范围；库存预测更新 |
| 新颖率低、来源重叠高 | 按采集祖源切换，扩大高潜来源探索；暂停低边际范围 | 相同成本下真实或有据估计的净 EED 提升 |
| 资格率低 | 将日期/角色/来源缺口分流至规则 QA、原件内部检查和补证 | 成熟 cohort 资格率及净收益改善 |
| provider 冷却/等待 | 依据真实许可切换独立 provider、本地索引、保留结果 | 减少等待占比，遵守访问和冷却条件 |
| 网络紧缺 | 选择高密度索引、前置精确筛选、Range 与局部处理；减少重复传输 | GB/EED 与请求/EED 改善 |
| CPU 或内存紧缺 | 依据 adapter 峰值/吞吐调节槽位、批大小和节点分配；优化热点 | 实际 CPU-hour/EED、P95 延迟与内存峰值改善 |
| 结算写入/发布压力 | 列式差集、批量提交、A delta/checkpoint、单写者优化 | 写锁等待、批次提交与 A 发布时延下降 |
| 磁盘空间紧缺 | 原件/中间结果回收、紧凑证据、按盘分配、价值驱动暂停 | 释放字节、峰值空间和重审可用性同时达标 |
| 规则失败积压 | 自动形成具体 scope 工作单；Agent/QA/RSI 维护 | 新版本通过验收并定向重投影 |

### 10.4 部署与容量调整

现有 Azure 作为控制、全局供给、provider 许可和权威结算节点；AWS 作为 Linux 批量原件、索引扫描和格式处理节点；Windows 作为本地多盘及历史介质处理节点。各节点可同时承担兼容的通用消费和局部审核角色。Agent/QA 工作区负责来源研究和规则维护，使用真实配置和独立评价器。

记录真实 CPU 配额、可用内存、盘空间/吞吐、网络、活跃与等待时间，计算异构节点的有效处理能力总和 `Σ μ_i × u_i`。同质节点在计算是唯一限制的条件下，参考节点数量 `ceil(2 × N_raw_day / (86400 × μ × u))`，其中系数 2 是建议容量余量。按真实供给、网络和成本选择扩容时机与机器类型。每阶段输出实际总成本/EED（含计算、网络、存储、Agent 与已知服务成本）。

## 11. 实施任务树、依赖与交付合同

每个工作包使用单一职责、既有代码接口、真实输入、测试与采用记录。任务依赖用于组织工作；来源研究和真实样本验证自 T00 同步开展。多个工作包可在相同集成基线下并行开发，合并时统一契约版本。

| ID | 优先级 | 代码落点与核心改动 | 可验收交付 |
|---|---|---|---|
| T00 | P0 | 集成两个分支；`source_frontier/pages/watch`、InstallShield、CI、规则工厂及 CaptureEvidence | 集成 commit、兼容迁移、Linux/Windows 回归、原状态保全 |
| T01 | P0 | `core.py`、`baseline_index.py`、各入口规范化；生产基线和节点状态采集 | 权威身份测试、完整基线校验、初始真实漏斗/资源快照 |
| T02 | P0 | `source_frontier`、`source_execution`、`source_review`、现有索引 | 清单/记录级精确过滤；候选/合格口径与保留见证；基准对照 |
| T03 | P0 | 六年 mask、A 同步、`source_capture_evidence` | 精确掩码接口、完整年份测试、请求减少、revision 恢复 |
| T04 | P0 | `source_capture_evidence`、`source_review`、`source_settlement`、provider adapter | 残余扫描、四级证据路径、查询聚合/空缓存、自动审核/结算 |
| T05 | P0 | `pipeline_metrics`、`discovery_feedback`、审核统计 | 真实来源漏斗、碰撞率、双奖励、成本分母及可复算收据 |
| T06 | 核心并行 | `source_supply_planner`、`discovery_epoch`、`source_inventory`、Catalog/Pages | 操作提案/选择/派发、真实库存、两级决策与来源供给 |
| T07 | 核心并行 | `discovery_learning`、`discovery_feedback`、`competition_cycle` | 延迟信用、成熟 cohort、策略日志、真实反馈影响下一轮操作 |
| T08 | P1 | `parser_factory`、`source_execution`、原有格式 adapter | 文本规则通道、统一 Observation、真实目录/介质规则样本 |
| T09 | P1 | `parser_factory/workbench`、`research_evaluator`、runtime | RE2/有限 DSL、Fuzz、性能门禁、shadow/回退与版本采用 |
| T10 | P1 | `source_worker`、`source_review`、`source_settlement`、现有 transfer | Parquet 微批、DuckDB 影子与批量差集、权威提交及 A 增量 |
| T11 | P1 | `source_worker/hub`、optical/replica 兼容入口、`local_node` | 单一任务/证据/ACK 契约、跨节点恢复、空间回收、角色统一 |
| T12 | 规模验收 | 现有 benchmark、pipeline_metrics、真实生产账本 | 真实来源容量、全链吞吐、72h/7d 净产量、成本和迭代反馈 |

```mermaid
flowchart TD
    T0[T00 版本集成] --> T1[T01 统一身份与基准]
    T1 --> T2[T02/T03 前置过滤]
    T1 --> T4[T04 补证闭环]
    T1 --> T5[T05 价值计量]
    T0 --> T8[T08/T09 规则工厂]
    T0 --> S[具名来源研究与试解析]
    T4 --> T7[T07 延迟反馈]
    T5 --> T7
    T5 --> T6[T06 操作生成]
    S --> T6
    T7 --> T6
    T2 --> T10[T10 列式结算]
    T4 --> T10
    T8 --> T11[T11 消费收敛]
    T10 --> T11
    T6 --> T12[T12 真实全链规模验收]
    T11 --> T12
    T12 --> T6
```

### 11.1 逐阶段执行顺序

| 阶段 | 主要任务 | 阶段输出与推进条件 |
|---|---|---|
| A：统一版本和基准 | T00、T01；同步 S 具名来源研究 | 集成分支、真实节点/来源快照、统一身份及可复算旧账 |
| B：提纯和闭环 | T02–T05；开始 T06/T07 接线 | 三道前置过滤、补证自动结算、双奖励、保留结果真实端到端案例 |
| C：主动来源供应 | T06/T07 与具名原件验证 | 高层操作生成、成熟反馈、实际选择日志、分层容量估计 |
| D：通用规则能力 | T08/T09，可与 B/C 并行 | 至少一类真实非 HTML 历史文本模板与独立留出；格式/资格维护工作单 |
| E：批量数据平面 | T10/T11，可在契约稳定后并行 | 真实微批对照、跨节点幂等、A 增量、空间生命周期 |
| F：规模化 | T12 | 依真实库存、吞吐和结算按 1 万、5 万、10 万、30 万 EED/日逐级观察；72h 与 7 天目标验收 |

每阶段交付实际代码、测试、运行配置、输入/输出样例、收据与迁移说明；文档、合成 benchmark 和生产结果分开标识。每项状态包括 `implemented`, `validated_fixture`, `validated_recorded`, `adopted`, `production_observed`，按真实证据推进。

### 11.2 每个 Agent 工作包统一交付格式

```yaml
work_package: T04
base_commit: <integrated-commit>
objective: retained_evidence_to_authoritative_settlement
inputs:
  - <actual-source-scope-and-witness>
interfaces:
  - <existing-code-entrypoint>
outputs:
  - code_and_tests
  - recorded_or_fixture_receipts
  - migration_and_rollback
acceptance:
  - exact_authority_and_scope_binding
  - idempotent_submission
  - measurable_cost_and_yield
next_action: <actual-operation-or-integration-step>
```

每个工作包优先查询现有模块、状态和测试，选择最小接合改动；依赖复用、接口简洁、性能测量与真实业务结果作为实现质量的核心。Agent 发现具体缺口时提交对应最小复现、明确修复位置、可执行替代路径与验收样例。研究与工程工作单指向同一来源/操作身份，便于通过结算收据完成闭环。

## 12. 测试、基准与生产验收矩阵

### 12.1 正确性测试资产树

优先复用仓库已有测试、benchmark、recorded 资产和工程 fixture，在既有测试目录增加对应边界样本。实际生产结果单独存放。

| 测试族 | 核心场景 | 预期观察 |
|---|---|---|
| Identity / Authority | 大小写、端口、根点、www/子域、非法输入、官方权重、六年 B | 精确键/分数一致；隔离类型可解释 |
| Filter | 全量 B 一致性、近似结构命中/假阳性、A delta/retraction、六年全满、低/高碰撞 | 精确差集完全一致；过滤耗时/后续工作量可测 |
| Scope/Inspection | 目标记录位于文件尾、地域集中、部分范围、Range 续读、完整 EOF、旧缓存 | 范围状态与实际覆盖一致；逐层恢复与完整提交 |
| Evidence | 部分 settled 残余、PDF annotation、Help URL 控件、目录版次、索引直接审核、回放、空查询、分页、现代回忆 | 真实日期与来源主体绑定；有效见证进入同一结算 |
| Discovery | 同年第二期、可变 manifest、304、已退休版本、新版次、provider 队列忙时生成、资源背压 | 正确任务物化、重复请求减少、实际反馈影响新操作 |
| Reward | X/Y 重叠反转、镜像衍生、晚到补证、部分覆盖、取消/纠错、重复反馈 | 固有价值顺序不变；权威净贡献唯一；信用可重放 |
| Rule factory | 真正训练/独立留出、畸形/截断/登录页、文本编码、长正则、状态机、规则回退 | 语义、资源与版本门禁通过；恢复路径可执行 |
| Transfer / Batch | 重复上传、摘要损坏、断线、重启、并发提交、A revision 变化、checkpoint 缺段 | 唯一权威提交、完整恢复、证据可复核 |
| Storage | 原件释放、持久见证、Range 缓存、临时成员、磁盘压力、重复副本 | 真实释放字节；保留已结算证据与可恢复范围 |

资格审计采用独立真实标签、分层抽样和权重统计。均匀独立抽样且观察零错误时，一侧 95% 键错误率上界低于 0.1% 约需 2,995 个样本；低于 0.01% 约需 29,956 个样本。采用 EED 权重分层或加权样本审计计分风险。发现明确错误时按规则/证据范围隔离、纠错并验证替代见证。

### 12.2 性能对照设计

| 实验 | 固定输入与对照 | 指标 |
|---|---|---|
| B/A 查询 | 精确索引 / Binary Fuse+精确 / 排序归并 / DuckDB；同一基线和键批次 | 查询/s、CPU、RSS、磁盘读取、构建/加载时间、精确差集 |
| 前置过滤 | 同一真实 source scope、规则与 B/A；兼容路径 / 前置路径 | 结果等价、节省读取/审核/传输/API 成本、来源发现保留率 |
| 流式解析 | 现有完整文件 / 下载解析重叠 / 有界 Range；相同完整或指定范围 | elapsed、CPU、峰值磁盘、原件字节、解析结果 |
| 规则引擎 | 原生 adapter / 新规则影子；同一真实样本 | 精确语义、召回增量、P95/P99、错误与恢复成本 |
| 补证 | 单 host/year / 年度 mask / 合并查询 / 本地索引优先；相同候选范围 | 实际请求、返回字节、合格键、净 EED、队列年龄 |
| 结算 | JSONL+当前 SQLite 路径 / Parquet+DuckDB；1万/10万/100万/1000万行 | exact keys、精确 EED、批延迟、写锁、内存/IO、上行字节 |
| 来源策略 | 固定配方 / 现有学习排序 / 操作级价值模型 / contextual bandit；真实预算和可比来源范围 | 固有/净 EED、源族多样性、成熟收益、发现库存、资源消耗 |
| 全链 | 至少三种真实证据机制加批量结构化索引；固定权威版本 | 有效输入/s、实际 EED/day、成本/EED、阶段背压与稳定性 |

性能优化以相同逻辑范围的等价结果为基础，报告实际负载与条件。合成样本用于验证容量、故障和行为；生产吞吐由真实记录的实际运行得到。基准命令复用现有 `benchmark_source_processing.py`、`benchmark_source_streaming.py`、`benchmark_source_review_passes.py`、索引和传输基准，必要时扩展输入模式。完整采集一份全链结果 manifest。

### 12.3 发布验收与产能里程碑

| 类别 | 接受标准 |
|---|---|
| 资格与精确性 | 全部既有和新增关键合同测试通过；真实审核依据可定位；批量/原路径精确键及分数一致 |
| 幂等与恢复 | 同一 job、manifest、review、batch、outcome 重放保持同一权威奖励；跨节点接管继续已有进度 |
| 前置过滤 | 精确核验和独立对照确认新增合格键完整；节省成本按实测记录 |
| 规则维护 | 真实独立留出、Fuzz、资源门禁、版本采用和回退通过 |
| 证据闭环 | 至少一条保留引用→真实补证→来源审核→中央净结算→原操作反馈的 recorded 案例 |
| 自进化 | 至少一个真实反馈改变随后提出/选择的来源操作；决策与成本收据可复查 |
| 供应 | 真实清单、分层样本、资格及重叠支持 72h 所需约 90 万 EED 的联合容量估计；建立后续补给策略 |
| 处理 | 针对实测来源 q/n/w̄/κ 的必要输入需求，达到建议 2× 全链处理容量；资源稳定 |
| 实际目标 | 按 1 万、5 万、10 万净 EED/日逐级测量；最终 72h 实际达到 90 万并进入连续七天每日 ≥30 万、合计 ≥210 万验收 |
| 可持续性 | 真实成本/EED、剩余库存、来源更新和补给速率共同支持下一个运行窗口 |

里程碑是规模观察和验收点，资源调度根据真实库存和瓶颈连续调整。某一阶段的容量缺口触发第 10.3 节对应操作，优先解决来源供应、证据转换和单位成本，再扩展实际受限资源。

## 13. 默认配置与操作员巡检

以下为拟议的逻辑配置草案，具体键名在集成实现后绑定已有 `local_node.runtime_plan`、source hub/worker、discovery policy 与服务 CLI。现有实际配置值优先保留，新增默认值采用基准和真实反馈调节。

```yaml
runtime: crawler
objective:
  net_eed_day: 300000
  supply_window_hours: 72
  processing_headroom: 2.0
allocation:
  productive_sources: 0.65
  cold_start_exploration: 0.20
  residual_and_repair: 0.15
  ready_work_hours_soft_range: [6, 24]
filter:
  normalization: exact-host-v1
  exact_baseline: required
  binary_fuse: benchmark_selected
  annual_mask_bits: 6
  a_sync: versioned_delta_and_checkpoint
inspection:
  step_bytes: 8388608
  initial_max_bytes: 134217728
  initial_max_requests: 2048
  initial_slots: 1
  adaptive_expansion: true
capture_evidence:
  local_index_first: true
  query_aggregation: adaptive_scope
  empty_cache: complete_scope_versioned
  evidence_policy: configured_authority
parser_factory:
  adoption: shadow_then_scoped
  text_rule_engine: bounded_linear_match
  nominal_text_record_max_bytes: 16384
  nominal_text_record_target_ms: 2
settlement:
  batch_rows_test_range: [10000, 100000, 1000000, 10000000]
  columnar: shadow_then_adopt
  authority: single_coordinator
```

运行巡检沿用 `local_node --config ... service-plan`、`node_supervisor --config ... status`、`source_frontier ... status`、Hub `/v1/status` 和实际服务 heartbeat。新增统一日报应包含：

- 当前代码/authority/A/审核版本、各节点 `ready/work_active`、真实最后进展时间及资源容量。
- 24 小时权威净 EED、唯一新增 host-year、七天滚动净值、各来源族/祖源的固有与边际价值。
- 待消费原件及预计净库存、ready/inflight/pending 数量与年龄、来源供给及真实瓶颈。
- 按 provider 的实际请求、返回/上传字节、429/授权等待、缓存/聚合收益及恢复时间。
- CPU-hour、峰值 RSS/磁盘、回收字节、批次提交与 A 发布延迟，单位 EED 成本。
- Agent 工作单、规则采用、实际待重审/补证范围，以及控制器提出的下一批可执行操作。

生产日报以真实结算窗口为核心；历史累计和合成结果独立展示。每一条阻塞状态都有对应下一步操作、责任模块及恢复条件。

## 14. 仓库依据与实现参考

### 14.1 已核查仓库身份和前期方案

- 主线：<https://github.com/Qesire/Creeperman/commit/74d622c3f967f1cb39aff66d54bab300e9862980>
- 规则工厂/发现设计分支：<https://github.com/Qesire/Creeperman/commit/7ca1ea84521f0ce39923fc71941f6f64ee4e9827>
- 当前架构与历史结果：[README](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/README.md)，[当前证据与决策](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/CURRENT_EVIDENCE_AND_DECISIONS.md)。
- 持续部署：[STREAMING_DEPLOYMENT](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/STREAMING_DEPLOYMENT.md)，[分布式 tailnet](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/DISTRIBUTED_TAILNET.md)。
- 内部试解析：[SOURCE_CONTENT_INSPECTION_2026-12-07](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/SOURCE_CONTENT_INSPECTION_2026-12-07.md)。
- 流式消费与学习：[SOURCE_STREAMING_AND_LEARNING_2026-12-04](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/SOURCE_STREAMING_AND_LEARNING_2026-12-04.md)，[SOURCE_ONLINE_LEARNING_2026-12-04](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/SOURCE_ONLINE_LEARNING_2026-12-04.md)。
- 解析工厂：[PARSER_RULE_FACTORY_2026-12-07](https://github.com/Qesire/Creeperman/blob/7ca1ea84521f0ce39923fc71941f6f64ee4e9827/docs/PARSER_RULE_FACTORY_2026-12-07.md)，[PARSER_FACTORY_AGENT_HANDOFF_2026-12-07](https://github.com/Qesire/Creeperman/blob/7ca1ea84521f0ce39923fc71941f6f64ee4e9827/docs/PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)。
- 高层发现：[DISCOVERY_STRATEGY_AND_COMPONENTS_2026-12-08](https://github.com/Qesire/Creeperman/blob/7ca1ea84521f0ce39923fc71941f6f64ee4e9827/docs/DISCOVERY_STRATEGY_AND_COMPONENTS_2026-12-08.md)，[EED_300K_PER_DAY_PLAN_2026-12-08](https://github.com/Qesire/Creeperman/blob/7ca1ea84521f0ce39923fc71941f6f64ee4e9827/docs/EED_300K_PER_DAY_PLAN_2026-12-08.md)。
- 竞赛规则：[正式任务包及计分模型入口](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/docs/competition/README.md)。

### 14.2 成熟组件入口（待集成项以基准和锁定版本验收）

| 组件 | 参考入口 | 采用职责 |
|---|---|---|
| Binary Fuse / Xor | https://github.com/FastFilter/xor_singleheader | 静态 B 可选近似筛选；精确索引确认 |
| DuckDB | https://duckdb.org/docs/stable/ | 列式扫描、JOIN/ANTI JOIN、外存批计算 |
| Apache Arrow | https://arrow.apache.org/docs/python/parquet.html | Parquet 编解码与分片 |
| RE2 | https://github.com/google/re2 | 有限正则与线性匹配 |
| Hypothesis | https://hypothesis.readthedocs.io/ | 可复现 Fuzz / property-based tests |
| warcio | https://github.com/webrecorder/warcio | WARC/ARC 原生流解析 |
| PyCdlib | https://clalancette.github.io/pycdlib/ | ISO 成员、范围与目录解码 |
| pypdf | https://pypdf.readthedocs.io/ | PDF 页、文本及链接提取 |
| IA CDX | https://github.com/internetarchive/wayback/tree/master/wayback-cdx-server | 历史捕获索引、范围及分页 |
| Arquivo.pt | https://arquivo.pt/api | 互补档案索引与取证接口 |
| ACHE | https://github.com/VIDA-NYU/ache | 聚焦发现、链接学习理念 |
| Hyphe | https://github.com/medialab/hyphe | 来源图与状态管理理念 |
| Vowpal Wabbit | https://vowpalwabbit.org/ | 动态动作集 contextual bandit 对照 |
| MABWiser | https://github.com/fidelity/mabwiser | LinUCB/LinTS 策略原型对照 |
| RSIforme | https://github.com/Qesire/RSIforme | 既有规则及操作策略研究、评价与采用 |

上述参考用于明确实现边界与后续依赖锁定。优先复用当前仓库已经采用的库和接口；新增组件通过真实负载、平台兼容、版本/许可和资源收益对照后进入生产依赖。

## 15. 最终工程形态与交付定义

Creeperman 形成统一的五子系统主干：

1. **Discovery**：主动找到具体、可定位、具有可解释剩余价值的历史来源。
2. **Consumption**：按照精确过滤、真实资源约束和分布式租约高效读取。
3. **Extraction**：采用可持续增长的确定性规则库和成熟格式解码器。
4. **Evidence**：将原生捕获、同期目录和批量补证统一转化为合格网站年度证据。
5. **Settlement**：精确、原子、幂等地计算全局净 EED，并反馈给来源决策。

整个系统的进化闭环以实际业务结果驱动：来源不足触发新的来源操作，解析缺口生成具体维护工作单，资格缺口触发成本分层的补证，低边际收益触发资源转移，性能瓶颈触发可量化优化。每次运行的真实证据、来源关系、成本、成功和具体失败状态共同构成下一轮决策的输入。

**首批启动顺序：** T00 集成 + T01 权威基准与真实状态快照 + 具名来源研究；随后并行完成 T02–T05、T06/T07 和规则工厂的真实文本模板；以统一契约接入 T10/T11，依据真实库存与实测吞吐执行 T12。

**本文件的交付边界：** 2026-12-09 实施规格。仓库代码采用、分支合并、三节点生产部署、真实原件处理以及新增 EED 均由对应工作包的实际提交和收据确认。建议保存为 `docs/INTEGRATED_IMPROVEMENT_PLAN_2026-12-09.md`，并以本文件作为后续 Agent 实施总纲。
