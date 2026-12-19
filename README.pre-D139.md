# 历史说明（D125 及以前）

本页保留当时的项目说明、交叉引用与验收口径。当前部署、命令及指标见 [README](README.md)。

为 Internet Digital Ark 竞赛恢复并审核 1996—2001 年的 exact hostname-year，以可复核网站证据形成基线外年度贡献，并让来源收益与失败记录指导后续操作。

## 当前结论与执行入口

**解析规则工厂开发分支：** [编译期生成规则、运行期确定性解析](docs/PARSER_RULE_FACTORY_2026-12-07.md)已接入 Pages / Frontier；[Agent 维护与来源发现接线](docs/PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)进一步提供明确任务、训练自检、固定 RSI 研究接口、独立发布验收及按任务采用。附完整离线演练；真实域规则和生产效果按各自样本验收，不改变下述历史贡献。

**正文规则续修：** [PyBot 式正文规则、独立验收与真实队列采用](docs/TEXT_RULE_FACTORY_REPAIR_2026-12-10.md)接通文本训练、留出、固化和 `adopt-text`；共享完整网址判定阻止截断与虚构主机，运行要求 RE2。CSV 原生证据与伴随规则共用一次解码，普通正文日期仍不授网站年度。

**持续运行使用 [多来源部署手册](docs/STREAMING_DEPLOYMENT.md)。** `runtime=crawler` 按控制节点、消费节点和每盘数据职责组合馆藏 API、普通网页、CDXJ 与可选光盘处理器。启动计划、真实工作状态和停止恢复使用同一套入口。[2026-12-03 生产修复与验证](docs/PRODUCTION_REPAIR_2026-12-03.md)

**所有节点都可消费来源并就地审核。** `source_hub` 把具体文件和已有原件接入租约队列；Azure、AWS、Windows 的 `source_worker` 下载、解析、按唯一 hostname-year 粗筛，并在资产和规则齐全时完成本地 B/A 精查与裁决。可完整归纳的 CDXJ 只回传审核证据，完整解析文件和完成收据保留，已消费原件自动释放。`source_settlement` 确认全局净贡献，`pipeline_metrics` 按批记录阶段效率。目录版次可绑定保留结果后指定任务重审，Bookshelf 的 WinHelp/MediaView 正文也已接入统一解析。旧来源库支持带备份的显式紧凑迁移。[三节点接入](docs/SOURCE_CONSUMPTION_2026-12-03.md) · [本地审核与结算](docs/SOURCE_LOCAL_REVIEW_2026-12-03.md) · [目录版次与 Bookshelf 修复](docs/DIRECTORY_EDITION_REVIEW_2026-12-06.md)

**顺序来源默认边下载边解析。** 解析进程读取同一份增长中的原件，完整校验后才发布结果；已知大小、只有 MD5 的包无需第二份结果级暂存。默认选源会从实际解析和审核反馈更新路径及来源族模型，同 record 衍生物不重复扩大训练支持。[流式消费、空间成本与部署](docs/SOURCE_STREAMING_AND_LEARNING_2026-12-04.md) · [在线学习与样本口径](docs/SOURCE_ONLINE_LEARNING_2026-12-04.md)

**截至 2026-12-01，本地审核累计 490 个主机年度、317.1713 EED。** PC Press 批次之后，两张 PC User 附盘的目录与指南合计新增 38 项、36.3812 EED。逐批计分和取证方法见[结算与取证记录](docs/ARCHIVE_RESULTS_2026-12-01.md)。

- **[当前证据、累计结果与来源决策总表](docs/CURRENT_EVIDENCE_AND_DECISIONS.md)**：后续 Agent 的第一阅读入口；当前优先级以此为准。
- [已排除、降优先级和受阻范围](docs/CURRENT_EVIDENCE_AND_DECISIONS.md#已排除降优先级和受阻范围) · [前期逐批台账与年度计分](audit/archive_results_20261201.json) · [11 月 30 日采集与决策机器摘要](audit/collection_decisions_20261130.json)
- [正式竞赛材料](docs/competition/README.md) · [执行约定](AGENTS.md) · [本地操作手册](docs/HANDOFF_LOCAL_AGENT.md)

### 已有规模与贡献

| 对象 | 已记录结果 |
|---|---:|
| 六年冻结基线 | 140,073,629 host-year；76,430,446.4446 EED |
| 六来源联合候选 | 89,165,782 个不同 host |
| 本地累计合格贡献 | **490 host-year / 317.1713 EED** |
| 两批 DMOZ 明确贡献 | 111 host-year / 68.9130 EED |
| 1% 参考门槛 | 764,304.4645 EED |
| 剩余参考缺口 | 763,987.2932 EED |

从 155 项到本次 490 项，共增加 335 项、216.1838 EED。早期 18 → 44 的 26 项仅有累计收据。以上为本地审核结果。

### 来源现在怎样处理

| 决策 | 已有依据与范围 |
|---|---|
| 已产生净贡献 | IE 原生频道与具名映射、LoC 馆目拼写与同年原站捕获、PANDORA 逐项采集日期、PC Press 具名专题目录、PC User 附盘目录与指南 |
| 关闭已完成操作 | LAW WebBase 2001 全节点直接年度差集；已处理 DMOZ 版次/可恢复前缀；CRAN/FreeBSD 三个已检查版本 |
| 作为小量回收 | PC Press 762 个映射源主机、已有 20 项原件残差、已完整扫描的 Roteiro 索引。各自上界已限定其规模地位 |
| 保留资产，停止无差别扩展 | ISC/旧池及辅助年交集；未完成查询保留状态，不自动恢复已中止窗口 |
| 仅保留为研究线索 | 尚未绑定具体未消费原件的 JISC/UMN、IRCache、NTCIR 等；不因名称或字段修复升级为主生产任务 |

已证实的有效方法是：**明确版次原件及原生日期 → 年度差集 → 按来源规则直接审核 → 全局去重结算**。WebKB、Linux Gazette、两批 DMOZ 都已实际产出。现有已处理材料没有形成门槛级供给，继续投入需要具体新原件或确有遗漏的记录范围。

## 多来源运行与节点分工

| 节点职责 | 持续执行的工作 |
|---|---|
| 常驻控制节点 | 馆藏 API 发现、普通网页范围爬取、持久队列、当前 B/A 审核和传输入口 |
| 通用来源消费者 | 领取可识别格式的文件，在中心许可下直接下载；复用已保存原件，按 CPU 容量解析，断线后补交结果 |
| 每盘 CDXJ 消费者 | 在原件所在盘使用完整冻结基线筛除已知 host-year，投递剩余证据行 |

馆藏 API 与普通网页可以单独启动；CDXJ 消费可以单独部署。光盘目录是可选来源，不能承担整个系统的来源定义。`service-plan` 显示实际组件；`ready` 与 `work_active` 分开，队列空、预算耗尽、上游等待和最后真实进展均可观察。日预算 `null` 表示持续服务，`0` 表示暂停网络。[迁移命令与容量配置](docs/STREAMING_DEPLOYMENT.md)

运行 `python -m creeperman.source_watch` 可以让节点按预算持续查找新馆藏和原件，保留发现出处，并把具体来源写入可恢复的待查队列。[持续发现的启动命令与队列操作](docs/SOURCE_DISCOVERY_CRAWLER_WORKFLOW.md#持续发现来源)

巡检还可持续读取已审核 HTML 的本地原件，将实际出站导航链接带出处回灌；来自维基旧引文的主机先进入待补证导出。审核导出支持按已知托管平台、年份和失败原因分组，并保留每条原件定位。

国际网页考古项目的实证核查、可用数据及试采见[国际项目与来源审计](docs/INTERNATIONAL_WEB_ARCHAEOLOGY_2026-12-02.md)。历史合成负载、微基准与计数契约集中在 [audit/engineering](audit/engineering/README.md)，不进入生产贡献计数。

光盘目录 URL、已保存目录清单和未读成员由独立的持续消费者领取，支持同一进程在空闲后继续、Windows 节点补启动及队列心跳。[光盘目录的持续消费与恢复](docs/SOURCE_DISCOVERY_CRAWLER_WORKFLOW.md#光盘目录的持续消费与恢复) · [Tailscale 分布式节点部署与断线接管](docs/DISTRIBUTED_TAILNET.md)

来源发现写入有出处的候选，消费进程在生产者仍有工作时即可开始处理。CDXJ 原始行、唯一待审 host-year 和已审核净贡献分别计量，重复投递与重启不累加同一批结果。

没有光盘任务时，通用消费者仍领取 CDXJ、WARC、目录、邮件、文本及已有 HTML 等来源。没有可靠格式绑定的容器记录为 `parser_required`，保留候选和出处；CSV/TSV 的文本回退只提取实际链接。`source_queue export-review` 导出结果、节点审核版本及原件位置；缺规则的材料保留待审状态。已经符合配置来源规则的裁决可由 `source_settlement` 自动按全局 B/A 确认，节点局部差集不直接累加为生产 EED。

每块磁盘能保存一份完整基线时，CDXJ Worker 在原件所在盘精确筛除基线内主机年度，通过同一个 tailnet HTTPS 入口交付剩余捕获行。光盘 Worker 也能就地读取已有原件，缺少的正文再由 Hub 补发。[每盘部署与上行实测](docs/DISK_LOCAL_BASELINE.md) · [光盘传输配置与实测](docs/DISTRIBUTED_TAILNET.md#减少光盘原件的中心上行)

已有光盘镜像可以用 `--walk-local` 直接遍历目录树，再按成员名提取正文。只有 Range 缓存时，也能离线恢复已覆盖的成员。

## 已接通的证据与结算通路

持续采集由 frontier、租约和独立服务调度。已有 Temporal 批处理通路保留给明确提交的作业，只有实际 `submit` / `dispatch` 才会产生业务执行；服务进程存活不代表已有业务任务。[本机批处理与提交入口](docs/LOCAL_NODE_DEPLOYMENT.md)

低预算节点的分工已用三份真实索引做过离线传输对照。先报主机年度、按中心差集索取原行，在本批节约 82.29% 的双向应用层字节。设计文档列出生产接入点、原件保管和确认条件。[实测与接入设计](docs/EDGE_TRANSFER_DESIGN_2026-12-01.md)

- CDXJ 导入保留真实捕获时间、状态、MIME、digest、原始索引载荷和定位，观察再导入保持这些字段。
- `review-export --include all --store ...` 导出已有回放、CDX 索引和离线直接记录。记录保留来源类别与待审状态，已有合格索引/目录不必为了进入审核入口而补回放。
- `temporal-observations` 将已有元数据索引及其 manifest 绑定为可导入观察，复用先前的解析产物。
- `annual-review-export` 核对已存年度请求链、原响应摘要及 witness，直接导出待审；不重新发起档案查询。
- `competition-export --baseline B --audit baseline_summary.json --model q2_tld_top_langs.json --input reviewed.jsonl --input pending.jsonl --out working-export` 使用现有裁决与待审观察生成本地工作目录。核心年度 `main/YYYY.txt` 按冻结基线去重，扩展年度 `extended_years/YYYY.txt` 附独立证据账本，待审核观察写入 `candidate/records.jsonl`，`candidate/hostnames.txt` 保存排序去重后的精确主机名，并排除六年基线以及输入中已审核的主机。可用 `--accepted` 传入当前累计已接受账本，候选表同时扣除该账本的主机，年度表扣除同年同主机。所有输入记录和排除原因保留在 `evidence/records.jsonl`。报告绑定输入与产物指纹。核心 EED 表示按所传基线和结算账本计算的本地结果，扩展年度报告毛 EED，扩展净增量取决于适用基线。此入口使用输入中已经作出的裁决，生产增量继续用 `settle` 或共享结算核算。
- `settle --reviewed ...` 计算本批 `Q \ (B ∪ A)`；本批增量与累计 EED 分别报告。累计已结算账本必须使用实际最新版本。
- `annual-cdx` 的逐年完整分页早已实现；本轮修复提供者状态库绑定、续取标记与响应编码，并保留旧成功响应的缓存复用。

按来源规则的明确裁决仍与时间字段解析分开。普通外链、DNS、注册记录和未定日期不能自动成为合格年度记录。

## 安装与执行

```bash
python -m pip install -e ".[source,local,transfer,linear]"
```

需要归档、Parquet 或光盘镜像解析时安装相应的 `archive`、`parquet`、`media` extra；运行 Temporal 作业安装 `worker`，运行测试安装 `test`。

生产操作沿用 `source_frontier/source_pages → extract/temporal_index → catalog/review-export → 来源裁决 → settle → competition_cycle`。具体命令见[本地操作手册](docs/HANDOFF_LOCAL_AGENT.md)。RSI 的实际生产反馈见[竞赛循环](docs/COMPETITION_RSI_LOOP_2026-11-29.md)；程序改进目标及剩余自动采用接合见[时间证据与程序改进](docs/TIME_EVIDENCE_AND_CRAWLER_REDESIGN_2026-11-29.md)。

## 历史证据与专题依据

以下文档保留其当时的执行范围；当前状态由上面的总表统合。

| 文档 | 内容 |
|---|---|
| [首轮 census](docs/LOCAL_CENSUS_2026-11-25.md) | 六来源、年度缺口、WebKB 与 Linux Gazette 实际贡献 |
| [辅助年交集与中止试验](docs/STRATEGY_AFTER_INTERSECTION_2026-11-25.md) | 完整交集、容量上界、停止条件 |
| [档案工程实测](docs/ARCHIVE_ENGINEERING_2026-11-27.md) | WebBase 全节点、首批 DMOZ、既有年度分页与正文复用 |
| [DMOZ 后续版次](docs/DMOZ_ARCHIVE_EDITIONS_2026-11-27.md) | 第二批 100 项、63.2063 EED 的原件与结算 |
| [PC Press 首批结算](docs/PCPRESS_BATCH1_REVIEW_2026-11-29.md) | 1,960 HTML、0 EED、残差与已发生请求成本 |
| [国际项目与字段核查](docs/COMPETITION_BREAKTHROUGH_ROUTES_2026-11-29.md) | JISC 字段修复、NTCIR 契约、独立日志线索；其路线优先级已被当前总表修正 |
| [来源与规则解释](docs/SOURCES_AND_AUDIT.md) | 原件、规则差异与证据边界 |
| [归档项目源码审计](docs/OPEN_SOURCE_COMPONENT_AUDIT.md) | 成熟项目的固定版本、实际机制和复用边界 |

不自动发送邮件或数据申请，不自动正式提交竞赛。按 exact hostname-year 去重，保留裸域、www 与子域区别；Common Crawl 语料不进入候选，不从基线根域生成子域，不倒填年份。原始语料、候选与逐项证据留在执行数据区，公开仓库只保存代码、方法和汇总收据。
