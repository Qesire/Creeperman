# Creeperman：发现策略、成熟组件与实施合同

核查日期：2026-12-08（UTC+8）。前置设计保留原核查截面。本地实施进展见[执行记录](#执行记录)。

开发分支核查身份：`feat/deterministic-parser-factory@c098d21cae895f0a3595e5e906861315dca333d5`。最新主线核查身份：`74d622c3f967f1cb39aff66d54bab300e9862980`。本次没有合并主线、打开生产数据库、下载整盘、部署服务或结算新的 EED。历史累计仍为 **490 hostname-year / 317.1713 EED**，不是当前日产率。

结构化合同见 [discovery_strategy_20261208.json](../audit/engineering/discovery_strategy_20261208.json)。本文件细化并调整 [30 万净 EED／日计划](EED_300K_PER_DAY_PLAN_2026-12-08.md)的发现实施优先级；容量情景仍是条件计算，不能代替来源库存证据。

独立代码、组件和来源复核，以及文档／合同检查的范围见[验证记录](../audit/engineering/discovery_strategy_validation_20261208.json)。其中两项纯内存函数探针验证设计时的分支行为。

## 执行记录

2026-12-08，本地 `codex/pr7-execution` 合入 PR #7 最新分支。主线 `74d622c` 已在祖先链上。此次暂停十分钟定时任务，生产保持原版本。

| 阶段 | 已执行与验证 | 剩余边界 |
|---|---|---|
| D1 补证反馈 | 部分结算来源的剩余引用继续补证。单次合格 CDX 查询可直接进入待审，管理员审核复核原始索引字节后进入中央 B/A 结算。隔离回归复用了同一个批次和请求成本。 | 旧版回放候选保留人工待审。 |
| D2 目录操作 | 在至多 24 项见证候选中比较目录系列、配置分区、馆藏枚举和周增量。用现有队列执行。低于每提供方两项时可预留一项。首轮回归先选 1996 年范围，一次真实结算流程的隔离反馈让同一目录起点改选 1997 年范围。延迟结算与原目录操作通过发现图关联，单独导出。 | v2 可从明确申报的目录页中选择，直接预留、执行并封存实际回执。普通目录调度继续独立运行。 |
| D4 增量和延迟 | 既有 IA 馆藏周窗口在完整清点后才推进。分页限额使窗口保持未完成，恢复后沿既有分页执行。结束回执保留实际请求、字节、时间与响应散列。排名只读取具有中央完成标记的去重批次，待审状态不进入成熟样本。 | `source_performance --supply-lead-time` 按需读取明确关联的 IA 首屏、详情、Hub 入队、首次领取与原件获取回执。自动补位仍按队列项阈值，按待处理时长补位和吞吐变化需要生产样本。 |

### 目录页的 RSIforme v2 回放

初始化具备明确预算和真实来源配置的 v2 epoch。用 `discovery_epoch declare-catalog` 按任务 ID 申报目录页，指定私有凭证目录、响应字节与执行时间上限。已有 `choose` 在同一写事务冻结所选操作并预留该页。随后用 `execute-catalog` 按所选 action ID 执行，继续使用目录的授权判定、提供方间隔和冷却。结果可用已有 `export` 导出到 RSIforme。目录请求需要显式允许。

该凭证只覆盖一个具体目录页。响应到达末页后，完整馆藏清点仍由目录规划器单独封存。网络限流、截断或解析失败保留实际成本和未完成原因。遭遇缺失成本或实际超预算时，账本保留阻断记录和已知成本，该 epoch 停止选择与回放，新的 epoch 可以继续工作。后续审核沿既有发现图和中央结算入账。

常驻控制进程可以从 `source_discovery.catalog_epoch_feed` 读取已准备的 epoch。它在同一目录调度循环选择、预留、执行和封存，和普通任务共用日预算、提供方冷却、并发池与心跳。每个交给服务的 epoch 只包含同一提供方的初始目录页。空名单暂停新的 v2 请求，已发出的 GET 由原进程收尾。该配置路径由节点启动时传入，配置文件清单可在新版进程运行期间更新。[常驻配置](STREAMING_DEPLOYMENT.md#catalog-v2-自动派发)

2026-12-08 20:17（UTC+8）只读巡检 Azure 时，现行 Catalog 心跳正常，过去一小时四个已配置 API 和 Wikipedia 均无请求，当前有效待办和在途请求均为 0。日预算为 `null`，各端点无冷却，心跳报告 `search_recipes_exhausted`。Hub 有 19 项已解析和 5 项 `inspection_paused`。当前断供先从带见证的新范围和暂停检查任务定位。现行生产样本还不能用于比较新版吞吐。

本地 7 组配对试验使用相同的两份响应、每次请求 25 ms 延迟和一项精确 Hub 入队。手动 v2 与自动轮次的入队中位耗时分别为 207.8 ms 和 221.4 ms。试验量到入队，实际中央净增为 0。[可复跑的基准](../audit/engineering/source_cycle_benchmark.py)

### 已探索来源

| 路线 | 实际取得 | 资格和差集 | 后续边界 |
|---|---|---|---|
| Minami 2000 第 0 期 | IA 元数据和同一强 ETag 下的六段 ISO 原始范围绑定第 0 期、原盘卷标、盘内菜单及 FredArt 原件成员。ISO 范围共 11,222 字节。既有入口已在隔离环境生成原件候选，并领取一项检查任务。 | 盘内菜单与 HTML 的 Teleport 原始链接支持 `www.fredart.com` 镜像关系。网站捕获年份仍待查。该键 1996、1997 年均在 B/A 之外，1998—2001 年均在 B。 | 通用检查还没有落实单成员限制，保持现有范围。可先核查已见证 FredArt 原始 URL 的 1996／1997 捕获。[原盘绑定审计](../audit/engineering/d3_minami_native_binding_20261208.json) |
| Scout 1996-11-08 | 原刊提取 8 个具名链接，完成 5 次精确抽查和 4 项排除检查。 | IBS、HighWire、Mars Global Surveyor 和 The Black World Today 的 4 个 exact hostname-year 在中央完整 B 中均已存在，当前 A 中均无对应键。零净增是这 4 个键的结果。 | 扩大到另一真实期次后再推广条目规则。保留原始 URL、期次、条目角色和页面定位。 |
| GOVMAN 1997 Office of Government Ethics | 1997 年 5 月 30 日版第 634 页 `Electronic Access` 字段给出 `www.access.gpo.gov`。GPO 页框和链接未继承条目角色。 | 该 1997 年精确键已在 B，当前 A 中无对应键。 | 另选独立机构原始条目做规则外样本。历史 package／granule 优先；官方 bulk XML 从 2011 年起。 |

三条来源各保留一份原始小响应，合计 53,101 字节。未下载 ISO 正文。中央 B/A 以只读方式核验抽检键，本轮无生产新增 EED。ACHE 和 Hyphe 的方法保留为下一轮目录内排序和来源策展的参考，Scrapy／Heritrix 用于队列状态对照。结构路径与 VW 仍需同范围、同预算的真实样本比较。

| 原始响应 | 字节 | SHA-256 |
|---|---:|---|
| [IA Minami 元数据](https://archive.org/metadata/minami-00) | 3,504 | `a6b51475175bafcdcfde6dfdf15686c0c26cb091242676404345bd6ace42f581` |
| [Scout 1996-11-08 原刊](https://scout.wisc.edu/report/1996/1108) | 45,007 | `818f32e34829dc309c7c56ba844316f1c959993f7e4a4a4951ac8fe5df388dd8` |
| [GovInfo OGE 年版条目](https://www.govinfo.gov/content/pkg/GOVMAN-1997-05-30/html/GOVMAN-1997-05-30-Pg633.htm) | 4,590 | `9b0763ecc62a354c48c577501395d81a32059ca6b98c956f06999aae639ba118` |

独立留出核验增加 Scout 1996-11-15 原刊和 GOVMAN 1997 的 GSA 条目。Scout 的相同期内条目编号在下一期对应其他链接。GSA 的栏目边界与 OGE 样本也不同。4 个新增核验键均在完整 B、均未出现在读到的 A，保持原有来源规则范围。定位与正文摘要见[独立留出审计](../audit/engineering/d3_historical_directory_holdout_20261208.json)。

FredArt 补证保留一个范围。原盘 HTML 明示的 `http://www.fredart.com/news/index.shtml` 只查 1996 和 1997，接受同一原始 URL 的 HTML 200 捕获记录。一次公开检索索引未返回命中。Azure 正式 CDX 服务处于等待目标状态，补证候选尚未交给该服务，暂无直接 CDX 回执。

指定 CDX 所有者可以从 `source_evidence.exact_capture_intent` 指定的私有 JSON 读取交接包，配套 HTML 与 JSON 同名。服务核对原盘成员哈希、字节定位和 Teleport 导航属性，并按当前完整 B/A 筛选每个带见证的查询年份。同年同主机已有任务时保留原任务。精确范围只使用现有 IA collector，每年最多一次物理查询。入队后收到不同路径、限流或中断时保留各自状态。符合的索引条目以 `retained_exact_reference_review` 导出，仍需走正式来源绑定与独立审核。

本地提交 `e4a0a67` 已在 Azure 隔离环境用生产 B/A 的只读视图核验真实 FredArt 包。1996 和 1997 两项均进入隔离待办，重放复用原记录，提供方请求为 0。真实进程演练确认，旁路 Catalog 可以更换进程代次，Hub、结算器和 Worker 的进程代次保持一致。无效候选在旧 Catalog 排空前被入口预检拦住。运行代码仍在旧版 supervisor 下，首次迁移的连续性需要单独验证。

2026-12-08 22:18（UTC+8），Azure 的 supervisor、Catalog 和 source-evidence 已启用旁路包 `5de4261`。启动旧钩子造成的 Hub 中断已恢复，结算器和两台 Worker 的进程代次保持一致。FredArt 两年各由正式 IA collector 执行一次，均返回 HTTP 200 和 3 字节的空结果，原精确范围没有产生候选。目录 v2 清单已加载为空，生产尚未登记竞赛策略；该次观测窗口没有可供计算吞吐的目录完成回执。

### 首轮生产结算及反馈

2026-12-08 23:41（UTC+8）执行了首个带 RSI v2 封存回执的生产闭环。两期 Scout 和 1997 年 GAO 官方目录的 29 个已核条目均命中 B，结束对应范围。Linux Gazette 第 72 期的编辑公告另有一个具名 WWW 镜像在完整 B 和当前 A 之外。验收使用同期公告的精确链接、日期和归档原文的字节定位，另一个具名镜像命中 B。临时编辑工具链接、FTP 和整期其他链接均排除。原件与逐项决策保留在私有生产工作单。[原刊归档](https://www.suramya.com/mirror/Downloads/gazette/www_root/issue72/lg_mail72.html) · [同期发行档案](https://sources.debian.org/src/lg-issue72/1-2/issue72)

生产先声明并预留保留目录操作，复用 54,754 字节原文，查既有年份 B 索引和当前 A，再生成正式 `settle` 产物。发现动作以审批清单为输出封存，证据审核动作冻结相同清单并关联该上游产物。中央导入后新增 1 个年度键、0.4530 EED。累计 A 从 493 键变为 494 键，发布版本从 4 推进到 5。同批重放复用原中央批次，无二次计费或反馈。已留存原文的生产处理没有新 HTTP 请求，发现和审核包准备耗时 473 ms，中央导入与封存耗时 59.08 ms。前置留存的 robots 和原文分别计 1 次请求。

下一轮保持同一个 RSI 策略及两项有见证的候选。去掉中央同来源族、同年份的收益排序时，固定见证顺序会选择 Scout；实际声明顺序使用完整中央批次的可去重收益，先选 Linux Gazette 第 73 期。该操作实际发出 2 次请求，读取 27,852 字节，包含许可等待共 2,051 ms。已封存完整原件结果，未找到符合本轮范围的编辑镜像栏目，没有增加年度键。两项策略事实各有回执：中央批次的收益进入 RSI 历史，中央来源族收益也用于形成下一轮候选的输入顺序。10 分钟任务仍暂停，Catalog 自动派发清单仍为空；这批走独立的、可恢复的保留目录执行路径。[第 73 期归档](https://linuxgazette.net/issue73/lg_mail.html)

接入已有正式审核批次使用 `evidence_review_epoch`。先冻结报告、逐项决策、节点、范围和已测成本事件，再预留 `evidence_review`。中央去重导入和 v2 封存可从同一批次恢复。重放时按中央实际收益计奖励。同一成本事件不得用于另一批；与已有 Catalog 预留重合的请求也拒绝再次归集。使用 `--baseline-index` 时复用完整 B 的权威索引，缺失或损坏就失败，避免在导入和回放中重新扫描全年度。

RSIforme 校验了发现、审核和后续选择的三份生产 epoch。审核回放只对 1 个精确主机年度查询 B，导出至执行完成耗时 378.53 ms，复算 4,530 个万分之一 EED 单位及 1 个净年度键，新增在线请求为 0。源定位的字节范围在导出视图中编码成可逆单行 JSON；原封存回执和哈希保持一致。修复已在两云暂存，真实回放由 Azure 中央账本提供。

## 1. 决策

采用**两层发现控制**：上层选择值得做的具体来源操作，下层在选定馆藏内沿真实目录关系找到原件。两层都使用现有 frontier、provider 预算、租约、消费者和结算账本。

上层的选择对象是“枚举某系列的未处理期次”“解析某版次的文件清单”“继续某原件的剩余范围”“审核某组保留条目”“刷新某个可变目录”，每项都绑定输入身份、见证、剩余范围和结束条件。下层利用原生 API、目录结构和链接上下文完成这个操作。

本轮代码核查显示：项目已有在线学习、来源反馈和高层操作合同，主要缺口是**高层操作选择尚未进入常驻补给过程**。当前模型可以重排已经入队的请求；补给规划器在平台队列空后，仍主要依固定配方次序生成下一项查询。真实收益因而难以决定尚未生成的下一项来源操作。[R1–R5]

按以下顺序实施：

1. 接通保留结果、补证、审核、中央结算到原发现操作的反馈。
2. 将补给规划拆为“提出有限操作 → 选择操作 → 生成现有队列任务”，接入现有 v2 操作合同。
3. 跑通三种不同证据机制的具名来源路线，建立真实结果和剩余范围。
4. 增加可变目录更新、延迟结果状态、结构路径排序和可比较的决策日志。
5. 在真实结果支持后扩大供给；更复杂的 bandit 排序器作为后续候选。

## 2. METHOD_SNAPSHOT

| 项目 | 本轮定义 |
|---|---|
| 目标 | 持续发现可获取、可解释、尚未完成的历史网站证据范围，并提高最终净 EED 相对于实际约束资源的产出 |
| 计分对象 | 1996—2001 的 exact hostname-year；保留 www、裸域及子域差别；采用正式固定 TLD 权重 |
| 最终判断 | 来源与年度资格成立后，由中央完整 B／当前全局 A 计算差集；节点可作可选初筛 |
| 已有执行底座 | Catalog、Pages、原生 inventory、intake、source_jobs／lease、inspect、正式格式解析器、retained review、settlement |
| 新设计范围 | 操作提案和选择的接合、来源图上的逐层推进、更新与延迟反馈、结构导航特征、决策可复查性 |
| 实际核查 | 静态读取两份代码身份；一手论文、官方文档及固定版本代码；三条公开来源关系；一次小型 IA metadata 响应 |
| 尚未验证 | 生产消费状态、三条路线的全局新颖率／净库存、改造后的运行收益、论文算法在 Creeperman 的效果 |
| 决定性验收 | 具体操作通过既有执行和审核产生真实结果，结果改变下一轮操作生成；重复提交不重复取件或记奖励 |

来源图有未知边，结果又会延迟到审核和结算才出现。同一系列的相邻版次可能高度重合，当前 A 也持续变化，因此不假设所有来源收益独立同分布，不把历史平均当下一版次的确定收益。

## 3. 现有工作要继承，断点要精确修复

### 3.1 已经具备的能力

现有 `discovery_learning` 使用规范化增量朴素贝叶斯；来源定位、核心期内容、证据承载是独立的中间标签。`discovery_feedback` 记录成本、消费和结果，未知／部分／失败状态已有区别。Catalog 与 Pages 已有学习排序、定期探索、真实目录详情优先、来源范围退休和恢复。主线另有真实 collection 成员关系、按入藏时间推进的非重叠周窗口和失败分页恢复。[R1–R4]

`DiscoveryEpoch.declare/choose_action/finish/export` 及 `competition_cycle` 已支持显式操作预留和完成回写，不能重新建一套同义的任务系统。`source_strategy.py` 负责保留 CDX/CDXJ 分片的筛查及 B/A 差集，不是全局来源控制器。[R5]

当前打包研究清单实际包含 **29 个 assets、38 项 operations**；这些是带范围的研究资产，不能当作 38 个尚未消费原件。旧文档的 28／36 是更早快照。[R6]

### 3.2 六个具体断点

| 断点 | 静态事实 | 应改变的行为 |
|---|---|---|
| 提案生成受空队列触发 | `source_supply_planner.refill` 检查对应 provider 的 queued／started；`_questions` 按系列、分区、collection 的固定次序产生配方，首个可用项入队后返回 | 在真实背压允许时提前提出多个有限来源操作，先比较操作，再物化被选项；已有有效续读仍受保护 |
| 缺年检索与期次枚举混用 | `_series_questions` 的 `if year in known: continue` 跳过已见年份；原生 inventory 可以枚举真实目录行 | “找到该系列一个 1998 年原件”和“该系列 1998 年所有期次已完成”分开；由 inventory 管理具体期次集合 |
| 请求学习没有覆盖操作选择 | Catalog／Pages 的实际选择仍主要是 request/node；高层 v2 action 入口没有作为持续补给的共同派发入口 | 把系列枚举、文件绑定、剩余 inspect、重审、补证、目录刷新纳入同一可执行操作比较 |
| 可变清单的更新覆盖不全 | 已有种子重访和 IA 新入藏窗口；成功 Pages URL 不因原件清单后来变化自动再次抓取，重投影只读旧正文 | 对明确可变目录／manifest 维护 ETag、Last-Modified、内容版本与增量；关闭的不可变原件仍保持关闭 |
| 延迟结果影响收益比 | 已结算收益与含待解析／待审的全部已付成本一起用于排序；未知标签没有误写 0，但慢来源仍可能被比值压低 | 同时报成熟完成批次的产率、全部成本和 pending 的阶段／成本／年龄；未成熟部分不冒充零产批次，也不从总成本消失 |
| 日志不足以比较新策略 | 默认 `select_unconfigured` 无完整 decision receipt；显式 policy 也没有完整候选帧与真实选择概率；每第五次最老项属于确定性探索 | 保存选择时可执行操作集、特征版本、约束、选择模式和派发映射；只有真正随机选择才记录其实际概率 |

这些是指定代码身份的断点，不是线上缺失量测量。独立纯内存核查确认：已有 2000 年系列见证时，补缺年函数只生成 1999／2001；HTML 导航和 PDF 文字链接通过建议入口，而注解独有 PDF 与 Help URL 控件未通过。其余链路结论来自静态核读，不是已执行的整链回归。已实现的日期语义、对象准入、原生清单、成本回执与旧范围退休继续复用。[R1–R5]

### 3.3 最新主线补证服务的接合

主线 `74d622c` 已有 `source_capture_evidence.CaptureEvidence`：从保留 parser 中抽取未定年引用，先查 B/A，再进行有限的档案查询、保存响应并导出证据。它不能再被列为“尚无补证组件”。但当前自动链没有将结果接回 `source_review → source_settlement → discovery_feedback`。[R7]

实施前需要处理三个边界：

- 目前入口筛选 `source_reviews.state='review_pending'`。一个任务可以已有部分合格记录而处于 settled，同时仍有未定年残余。后续以**未解决的记录范围**选取工作，不能只看任务总体状态。
- 当前 `_suggest` 主要覆盖导航 HTML 引用、带页码的文字 URL。补上正式解析器已经产生的注解独有 `pdf_link` 和 `winhelp_reference` 中明确的 `directory_url_control`。文字与注解已合并成文字类型的记录不一定受此缺口影响。保留原 URL、hostname 一致、定位、非空检索年份线索等现有检查，并排除软件下载资源；类型准入本身不授予年度资格。
- 自动 tick 会优先为 positive 索引候选安排 replay；现有 export 已可导出已保存的索引证据。应先把满足现行索引资格的记录送审，只有确实缺少必要字段或正文依据时再 replay。有限 limit 查询仍是探查；完整年度工作继续使用已有 `annual-cdx`，沿用当前窗口授权和 provider 预算。

每项补证绑定原始来源操作、parser 版本、记录定位、实际查询及响应；资格与最终净贡献分别回传。一次真实 EED 只在中央账本记一次，路径上的训练 credit 另记。

## 4. 发现策略如何运行

### 4.1 沿对象层级推进

```mermaid
flowchart TD
    M["机构与 finding aid"] --> C["馆藏与具名系列"]
    C --> E["具体期次与版次"]
    E --> F["原件清单与成员"]
    F --> R["可定位记录"]
    R --> Q["年度资格与 B/A 差集"]
    Q --> P["下一项来源操作"]
    P --> C
    P --> E
    P --> F
    R -. "明确缺证" .-> V["保留结果补证与重审"]
    V --> Q
```

每一跳保存 observed parent、响应／文档身份、定位和关系类型。`contains`、`edition_of`、`published_by`、`origin`、`download`、`related_series` 是不同关系。机构可合并为分析实体，计分主机保持原样。

母体页面可能缺少历史年份关键词，却是进入原件的必要桥梁。普通来源导航与历史网站条目分开：前者帮助找材料，后者经过具体规则后才可能支持年度资格。已看到的父子或反向关系可以展开；没有可查边时，不能假装拥有全 Web 的反链索引。

### 4.2 六类操作

| 操作 | 输入 | 必交输出与下一步 | 完成或停止的依据 |
|---|---|---|---|
| `enumerate_editions` | 实际馆藏／系列目录及已见版次 | 真实期次、分页与 edition identity；对未完成期次提出 bind 操作 | 清单完整、实际分页结束；截断／错误保留未完成状态 |
| `expand_related_source` | 具体条目的出版社、馆藏、Origin、相关系列关系 | 新母体或系列与每跳见证；转入枚举 | 已有相同对象则复用；无具体关系停为研究线索 |
| `bind_original` | 确定 item／package／record | 文件名、格式、大小、摘要、原件与派生件关系；进入已有 intake／inspect | 已有相同文件消费收据则复用；缺文件身份时回到具体 blocker |
| `consume_or_review_remaining` | 已获准原件剩余范围，或保留 parser 的明确记录范围 | 解析／审核结果、未完成区间、格式或语义 blocker | 完成当前范围；预算退出不是 EOF；已有结果不重新取原件 |
| `resolve_evidence_gap` | 明确条目及缺失的年份／角色／网站证据字段 | 满足规则的证据，或保留失败／部分状态；回送既有审核 | 现行查询授权、完整性与字段要求决定终态；超时不是永久零证据 |
| `refresh_inventory` | 明确可变的目录／manifest 和上次版本 | 304 或内容增量；只为新版本、新文件、未完成范围派生操作 | 相同内容无新原件；更新日期只表示清单变化 |

不以新 epoch、时间戳、镜像 URL 或重置任务制造“新操作”。操作身份至少绑定**来源对象、版本、实际范围、算子及修订**，并查既有 completion、retirement 和引用复用记录。保留补缺年查询的原用途；单纯删除 `year in known` 既不补足授权关系，也不会产生准确的同年期次身份。

### 4.3 复用 v2 操作合同

由现有 `coverage.input_sha256`、`operator_revision`、`record_locator`、`capture_or_edition`、`requires`、`cost_bound` 承接操作。新增适配层将来源库状态投影为这些字段，把选中操作物化到既有执行路径，并补齐异步派发与结果关联。[R5]

一次动作有明确边界，例如“读取一个有身份的 manifest”“完成已声明分页段”“审核一组确定的 parser 记录”。持续服务由这样的动作连续推进；不能把整个常驻服务放入一个永不 finish 的 epoch。当前 v2 的 `finish` 只接受 complete／incomplete，已封存结果不能改写，incomplete 还会阻断该 epoch。

因此，异步 pending 由**拟议适配层引用既有 job／review 状态**保存，不是现有 v2 的新 outcome 值。有限发现／解析操作真实完成后封存 discovery 结果，审核作为独立 `evidence_review` 后继，在实际结算后 finish。跨轮关联使用已有 `prior_parents` 的输入／产物绑定；不得先 finish(incomplete) 再改成 complete，也不倒填旧动作的事前预留。

提案生成不等于发请求。控制器在 provider 限速、在途任务、存储和消费者能力允许时，维护一个有限的可比较操作窗口。请求量沿用实际配置，不加回演示用日总量上限，也不先把所有查询配方灌入队列。

### 4.4 第一版选择规则

按下列顺序取得可执行集：核对当前范围授权和关闭记录；保留有效续读；移除同输入／同范围的重复提案；为每个候选标出所需资源、已付成本、未解决前置条件和结果成熟度。

对已成熟、可比的来源范围，目标量为：

\[
\Delta(a\mid A)=\sum_{k\in Q(a)\setminus(B\cup A)}w(k).
\]

`Q(a)` 是该操作范围实际具备资格的键；`w(k)` 是正式权重。未执行操作只有估计，不能用馆藏页数、链接数或三个 NB 分数相乘来充当预测 EED。来源族结果可作先验，下一版次还要结合内容复用、已完成范围和当前 A 的重叠情况。

第一版继续使用现有分层排序和探索节奏作为对照，将其作用对象提升为来源操作：

1. 在有成熟反馈的操作中，依据实际瓶颈资源比较边际收益及证据质量。请求、字节、活跃秒分别保留；资源价格没有依据时不强行加成一个总分。
2. 为新来源机制、未见模板和有明确新见证的操作保留探索机会。首版保留现有确定性探索，将比较单位提升为合格来源操作；探索频率不是最优性结论。随机探索另列为策略修订，完成决策日志后再实施。
3. 没有已证实可利用的来源时，允许可用发现能力继续探索；不能因缺成熟均值而全部等待。仍遵循真实上游节奏和当前预算。
4. 同一系列有大量 pending 结果时，减少继续堆积同质版次，推进其他独立机制或先完成其审核。等待耗时本身不是失败标签。

每次选择保存紧凑候选帧、特征快照、策略版本、约束、selected action、派发收据。后续随机策略须绑定最终可执行集、保存可重放随机状态和真实条件概率；共享内核变更须在 Creeperman／RSIforme 两仓同步并通过跨仓行为测试。现有历史日志不能补造 propensity，也不能直接用于宣称 IPS／DR 无偏增益。

### 4.5 保持供给连续

补给启动条件应参考消费者待处理工作量和来源准备延迟。可用估计量为：

\[
T_{ready}=\frac{\sum_{j\in ready}\widehat{s}_{j,remaining}}{m_{effective}}.
\]

分子是已准入工作剩余的消费者活跃时间估计；分母是当前有效并发能力。对传输主导或格式差异大的任务分别估计。将其与“发现 → 文件绑定 → 可领取”的实测高分位延迟比较，在将要断供前补给。样本不足时报告未知，以实际阶段状态作为保守信号。

队列 URL 数、文件数量和原始字节量不能单独衡量覆盖时间。供给状态至少区分：可执行、等待上游、前置条件缺失、已取件待审、具体范围耗尽、策略尚无新的可执行提案。

## 5. 本轮核出的三条可执行路线

三条路线覆盖不同观察机制。它们用于检验母体到证据的接线；当前没有任一条经过生产完整 B／最新 A 的增量结算。

### 5.1 离线网页介质：Minami 系列

实际链：**Archive95 sources 的 Backlog → Discmaster Minami 系列 → Minami 2000 #0 → IA item `minami-00` → 原件文件清单**。[S1–S4]

Archive95 明确说明 Minami 2000 #0–10 含 1998—1999 离线网页，后续 Minami Vol II 包含目标期内容；同出版社只是额外的系列关系。Discmaster 的主系列列表实际列出 #0–10，#0 的版次页面标示 1998，并绑定 Origin 与 `Minami 00.iso`。

本轮单次读取官方 metadata：HTTP 200、3,504 B、8 个 files 项；其中该 ISO 为 `source=original`、442,984,448 B，SHA-1 为 `2f492037b1f822a659ff635da24c7299d4334002`。响应 SHA-256：`2534bf69f30a145dae02883f8d74623e62b1f44af5364c423638e471f73cb966`。没有读取 ISO。

该 item 的 `metadata.date` 为 null，入藏在 2020 年。仅按 IA `date:[1996 TO 2001]` 搜索可能漏掉它；应沿明确版次与 Origin 进入原件。入藏日、ISO mtime 和兄弟版次年份不能转成网页捕获年。

下一步操作：先查实际 acquisition／member／operation ledger；相同对象未完成时，将这份精确 ISO 接入既有有预算 inspect，检查内含页面、URL 映射和原生日期／版次。已完成对象复用结果。打包资产和仓库文档未检到 Minami，不代表私有生产账本没有处理过它。

首个完成标准是**确定这份原件能产出哪类可审核记录，或明确哪类字段不可恢复**。同系列逐期推进；不能把 11 行目录当成 11 个已确认的新原件或证据库存。

### 5.2 同期编辑型目录：Internet Scout

实际链：**官方 past issues → 实际分页 → 1996-11-08 期 → 具名网站评述**。该期正文的出版日期、机构署名和一个生物多样性网站评述都有可定位关系。[S5–S6]

Scout 已在既有配置和研究记录中，这条任务是完成已有来源的精确范围。按真实 issue 列表枚举目标年，复用已保存的期次正文，对未完成 issue 提取“条目标题、原文 URL、相邻评述、期次日期、正文位置”。不猜测不存在的每周 URL。

其候选证据机制是同期编辑型网站目录条目。正文也含软件、Gopher、邮件订阅、文章普通引用和现代导航，需要按角色分开。日期来自该期的出版信息，不取今天的抓取日或现代页脚。最终使用来源限定的资格规则；本文件不提交衍生 hostname-year 候选池。

完成标准：目标范围的期次枚举状态明确；已处理条目角色可复核；未完成／无适用条目／合格后全重合各自有结果。适合与 parser factory 合作建立真实非光盘模板及反例。

### 5.3 政府正式年版机构目录：GovInfo GOVMAN

实际链：**NARA／OFR 的 Government Manual → GovInfo `GOVMAN-1997-05-30` package → 原页码 633–635 的机构条目 → Electronic Access 字段**。小型 HTML granule 保留书名、1997-05-30 日期、原页码和 GPO 来源，并明确列出该机构服务的 Internet 入口。[S7–S9]

这是机构年版目录中明确的网站联系记录，可针对具体条目研究 `dated_directory` 资格。1997–1998 的题名不自动贡献两个年份；多个机构共用同一主机，也不会自然增加 hostname-year。

发现方式采用历史 package／granule 及其实际链接。官方帮助说明，Basic Search 默认偏向最新年版，历史查询需要 `iscurrent:false` 或 `iscurrent:all`；例如 `collection:govman iscurrent:all publishdate:1997`。公开 collection sitemap 也能定位物件。**GOVMAN bulk XML 从 2011 年起**，不能将其当作 1996—2001 原件清单。[S8–S10]

下一步：核对生产消费记录；从具体历史 package 列出真实 granule，先处理有明确 Internet／WWW 联系字段的机构条目，再按结果决定其他年版。复用原始页码和版次，不展开所有普通外链。本轮 package MODS 读取因 256 KiB 上限停止，未宣称 manifest 完整；上述实际记录来自另行核读的小 HTML granule。

### 5.4 三条路线之外的扩展规则

已有 IUCr、Dokan、CoolPage、Komputer、Amiga 等路径继续按未完成原件／成员工作；DMOZ 或 LAW 仅在确切不同版本、未消费字节或具体漏提取证据出现时重开。镜像、目录站和原始保管站是同一材料的不同接入点，不据渠道数推断证据独立性。

OAI／IIIF 等机构接口等到有实际题名、ISBN、系列或 record 命中后再接窄 scope。本轮 BnF SRU 试请求为 403，不能记录为零命中，也不能将其列入可消费库存。没有具体目标的全馆 harvest 不进入首批实施。

## 6. 成熟组件与采用方式

成熟度分三类：已有生产路径可直接复用；已核算法／方法需要适配；研究原型或条件不满足的组件先做对照。所有新请求仍由 Creeperman 的 provider 所有者执行。

| 组件／协议 | 已核能力与版本 | 本项目采用方式 | 接入点与边界 |
|---|---|---|---|
| **现有 IA metadata／native inventory／extruct** | IA 官方 metadata 的完整 files 描述；现有 Discmaster Title/Year/Origin 及具体文件绑定；项目依赖 extruct `>=0.18,<1` | **第一优先直接复用**；用真实系列行和 item 身份补齐 manifest | `source_inventory`、`source_frontier`、`source_pages`；original 标记也可能出现在元数据文件，不能全数当 payload。[C1] |
| **ACHE** | WWW 2007 原文；核查发布 0.15.0。软聚焦、链接分类、入口学习、SeedFinder | **复用方法**，补现有 ACHE-inspired 模型的上下文和桥梁信号 | `discovery_learning/rank`；不重复部署 Java crawler。旧 BacklinkSurfer 有老 API 和文件许可证头不一致，不能当即用反链服务复制。[C2–C4] |
| **Hyphe** | 核查 v1.12.2；该 tag LICENSE 为 AGPL-3.0。来源实体、关系图和 IN/OUT/UNDECIDED 策展 | **复用图与状态方法**；必要时外部图形分析 | 现有 `discovery_nodes/edges`；分析聚合不改变 exact hostname；抓取日期字段不替代历史 capture。[C5–C7] |
| **Scrapy／Heritrix** | 核查发布 2.20.0／3.19.0；持久队列、休眠、恢复、节奏与状态区分 | **对照具体运行不变量**，保留当前执行底座 | `source_watch`、`PageFrontier`、租约及 provider pacing；新增第二套 scheduler 没有已证实的来源收益。[C8–C9] |
| **OAI-PMH／Sickle、IIIF、ResourceSync** | 官方协议分别支持指定集合元数据增量、数字对象的 Canvas 顺序与资源定位、目录资源变更同步 | **有真实机构端点时按需接适配器** | 先具体 record／set／manifest；原件身份由关联文件声明核对。元数据修改时间和 navDate 不授予网站年度。[C10–C12] |
| **EDBT 2026 SB-CLASSIFIER** | 论文与 MIT 实验代码；固定 `57e334c9ee9a3ef9175210c3120d4c6018b3e43c`。按 DOM tag-path 聚类链接、sleeping bandit 选择馆内导航 | **高优先级算法候选，先离线／影子适配**；属于研究复现包 | `source_pages` 增加 locator/tag-path，`discovery_rank` 使用馆内 path-arm；不接其独立抓取循环。[C13–C14] |
| **Vowpal Wabbit ADF** | 核查发布 9.11.9；动态 action-set contextual bandit，支持探索与策略评估 | **日志完成后可直接评估排序内核** | 返回现有可执行操作里的选择；真实概率、延迟 outcome、派发与结算身份由项目保障。[C15] |
| **MABWiser** | 核查 2.7.4；LinUCB／LinTS 等增量原型接口 | **离线基线备选**；不与 VW 同时引入 | 检验上下文是否比现有排序有用；不是现成的延迟反馈／全局去重系统。[C16] |

### 6.1 结构路径学习的具体增量

馆内链接特征增加 `source_html_sha`、`link_locator`、`tag_path`、`template_revision`、链接角色和范围。动作组限制在**来源 scope × 模板／版次 × 路径簇**；下载卡片、目录项、分页和推荐导航可以形成不同的可用组。某组没有待访问链接时显式不可选。

原生 API 和清单已给出确定关系时，直接投影；只有 HTML 桥梁路径需要结构学习。先用已保留目录图和简单相似度检验增量，确认有用后再增加近邻索引依赖。

EDBT 论文目标是指定站内目标文件发现；不是历史网站资格或净 EED。当前固定 HEAD 还含仍在审稿的 journal 扩展，包含多跳奖励等，不能归为会议版已验证效果。完整网站镜像数据不公开随包分发，本轮未复现论文结果。[C13–C14]

移植时保留四条约束：原始 URL／精确主机不按 root domain 合并；镜像与同文件多入口不重复计终端奖励；动态 class/id 导致模板变更时隔离统计；可用性用显式状态，不能沿用数值 0 作为休眠哨兵再混入可能为负的成本奖励。

### 6.2 立即选用的最小组合

首批只组合**现有来源图和 v2 操作合同 + 原生 inventory／metadata + 现有 learner／feedback + parser factory 的具体模板任务**。结构路径算法单独做可撤回的排序候选。OAI／IIIF 依据真实命中端点接入；VW 依据真实决策日志接入。WARC 工具、索引数据库、浏览器和代理解决相应处理任务，不能代替来源选择。

## 7. Agent 责任与接口

沿用 [Agent 工作单](PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)，增加来源操作交付物；角色是可轮转职责，不预设大量并行实例。

| 职责 | 输入与输出 | 必须交给现有组件的内容 |
|---|---|---|
| 来源研究 | 已有结果、当前缺口、真实来源页面 → 有见证的操作提案 | 对象身份、每跳关系、尚未完成范围、下一步动作、完成／停止条件；未取到原件明确保持 research |
| 规则／接线 | 具体页面或记录 blocker → 模板、原生适配或来源审核 spec | 区分馆目提取、文件格式和年度资格；复用现有 parser，而非为每个历史 hostname 生成规则 |
| 独立质量 | 不同版次／模板的保留材料与人工可核标签 → 接受或拒绝 | 日期主体、条目角色、exact host、部分范围、镜像重合等反例；有限样本全通过不等于总体零错误 |
| 采用与协调 | 已确认交付、incumbent 与范围身份 → 版本采用、精确重审及回滚影响 | 不直接改奖励；不重置旧消费；选择失败由具体 blocker 回到研究或规则工作单 |

来源发现 Agent 的合格产物是能够交给现有执行器的具体操作，以及独立可复核的依据。增加关键词数量、泛化总结或仅声明“平台还有很多数据”不算完成该工作单。

## 8. 可分派的实施包

| ID／优先级 | 代码落点与改动 | 输入 → 输出 | 验收依据 |
|---|---|---|---|
| D0／立即 | 整合最新 main 的 capture-evidence 与本分支 factory；固定代码／规则身份 | 两个既有实现 → 一套兼容基线 | 现有迁移、inspect、重审、提交幂等和平台必要回归通过；不重置任务 |
| D1／立即 | `source_capture_evidence`、`source_review`、`source_settlement`、`discovery_feedback` | 保留残余记录 → 符合规则的审核输入 → 中央 delta → 原操作反馈 | 混合 settled 任务仍找到未解决条目；PDF／Help 角色正确；合格索引可直接送审；重复反馈不增奖励 |
| D2／核心 | `source_supply_planner`、`discovery_epoch`、`competition_cycle`、现有 Catalog／Pages；新增异步派发与结果关联适配 | 有限提案集 → choose/reserve → 现有请求／工作 → finish | 非固定序首的有效提案能被选择；队列未空也可准备提案；同年第二期不被缺年逻辑吞掉；跨轮审核不改写已封存 discovery 结果 |
| D3／核心 | `source_research_assets`、`source_inventory`、`source_pages`、`parser_factory`、来源限定 review specs | 三张具名来源卡 → 各自的真实可执行链 | 每跳见证、具体原件／条目、已消费查重、独立反例、完整差集结果或明确 blocker；不把 claim 当成功结算 |
| D4／随后 | `source_frontier`、`source_pages`、`discovery_feedback/rank/policy` | 可变清单与延迟结果 → 版本增量、成熟 cohort、decision receipt | 同一 item 新增文件能发现一次；304 不制造任务；pending 未标零；实际候选帧可复查；退役范围保持退役 |
| D5／随后 | Pages observation、`discovery_rank`／`LivePolicy.select` | 原目录图与结构特征 → 可撤回的新排序候选 | 与现有 URL/anchor learner 在相同图／预算比较；阶段收益与最终 EED 分开；没有整站镜像时不声称完整 recall |
| D6／条件满足后 | 现有 RSI 对照／策略采用入口；可选 VW；随机探索的新策略修订 | 冻结决策和实际延迟结果 → 对照、确认、采用或保留 incumbent | 真实随机概率才可做相应评估；共享内核两仓同步及行为一致；同域版次不跨训练／验证泄漏；采用只影响未来操作 |

D1 和 D2 是闭环主路径；D3 与之并行形成真实对象。D4 是持续供给条件。D5／D6 不阻塞前三项，没有证据支持先替换全部学习组件。

### 8.1 必要测试与对照

工程测试只覆盖会改变行为的风险：

1. 已知年份的另一期仍产生独立 edition 操作，旧期重放不重复生成。
2. 候选窗口里固定顺序末尾的高价值操作被选择；操作 receipt 能连到实际 task 与最终结果。
3. settled 的混合任务保留未解决记录；PDF URI 与 Help 目录控件有精确角色；普通引用仍需适用证据。
4. 合格 CDX 输入直接进入既有审核，缺必要字段才发后续 replay；有限探查不伪装完整年度查询。
5. 同一个可变 manifest 新版本只为新增文件／范围派生工作；旧完成原件不重新下载。
6. pending、完整零结果、失败、部分范围分开；总成本不丢失；同一 settlement 重放不重复 credit。
7. 预算／provider ownership／现行 scope 在选择与真正执行时一致；恢复后沿用原动作身份。
8. 解析完成、审核延迟跨轮返回时，原 discovery 成本仅计一次；结果只关联真实输入和已预留动作，重启不重复派发，已封存 outcome 不改写。

策略比较依次回答三个可证伪问题：

- **操作控制是否有效？** 相同可执行对象下，新控制器是否改变提案选择并产生可领、可审的后续任务；只改分数不算闭环。
- **馆内结构是否有效？** 固定保留图、起点和预算，对照现有 URL/anchor 模型与增加 tag-path 的模型，比较到达不同原件和证据的成本。固定图只能说明图内范围。
- **线上边际收益是否提高？** 部署后按真实来源族／版次安排可比较操作，保留所有成本和延迟结算。需要随机评估时先记录真实选择概率，使用预先声明的结束条件；未成熟结果不能补零。

跨策略共享最新 A 会改变后到操作的净贡献。现场评估同时报告资格集合的固定 B/A 快照比较和中央实际首次入账结果，不能把先后顺序差异归因于算法。快照比较不额外记入正式账本。

## 9. 稳定产出与 30 万目标的判据

先通过操作级完整链验证，再判断来源组合的持续能力。每个统计窗口报告：已发现的独立版次／文件、实际获准与完成范围、可审核记录、合格键、B 命中、A 命中、净 EED、全部资源成本、pending 阶段与年龄，以及确切剩余范围。

稳定产出需要同时满足三件事：来源供给能在消费者耗尽前接续；审核／结算不持续积压；扣完整 B 和当前 A 后仍有正的、可重复观察的边际净收益。队列不空或偶然大批结算都不足以独立证明这个目标。

达到 30 万净 EED／日还需要匹配的独立剩余库存。例如连续七天对应 210 万净 EED，其他周期的计算见原容量计划。当前三条路线只证明能继续推进具体对象，尚未证明这种库存。若多个独立机制在明确完整范围内仍高度命中基线，应降低这些范围的扩展优先级，转向有新观察机制或未覆盖版次的来源；扩大 worker 数量不能改变这项新颖性约束。

关闭与重开均写具体条件：耗尽当前列表、同一文件已完整消费、该范围已差集为零、缺失原 URL 映射、格式失败、访问等待分别处理。新版本／新字节／具体漏处理证据可以开启不同操作；“再搜一次”本身不是重开依据。

## 10. 参考依据

### 项目代码与规则

- R1：[现有在线学习口径](SOURCE_ONLINE_LEARNING_2026-12-04.md)。
- R2：[元来源发现已实现部分](SOURCE_DISCOVERY_IMPLEMENTATION_2026-12-04.md)。
- R3：[main 固定版本 source_supply_planner.py](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/src/creeperman/source_supply_planner.py)。
- R4：[discovery_feedback.py](../src/creeperman/discovery_feedback.py)、[discovery_rank.py](../src/creeperman/discovery_rank.py)、[discovery_policy.py](../src/creeperman/discovery_policy.py)。
- R5：[discovery_epoch.py](../src/creeperman/discovery_epoch.py)、[competition_cycle.py](../src/creeperman/competition_cycle.py)、[现有 RSI 操作循环](COMPETITION_RSI_LOOP_2026-11-29.md)。
- R6：[打包研究资产](../src/creeperman/source_research_specs/historical_source_assets.json)、[source_inventory.py](../src/creeperman/source_inventory.py)。
- R7：[main 固定版本 source_capture_evidence.py](https://github.com/Qesire/Creeperman/blob/74d622c3f967f1cb39aff66d54bab300e9862980/src/creeperman/source_capture_evidence.py)。
- R8：[当前证据与范围决定](CURRENT_EVIDENCE_AND_DECISIONS.md)、[正式竞赛材料](competition/README.md)、[来源和规则解释](SOURCES_AND_AUDIT.md)、[原件 inspect](SOURCE_CONTENT_INSPECTION_2026-12-07.md)。

### 具体来源

- S1：[Archive95 sources](https://archive95.net/sources/)。
- S2：[Discmaster Minami 2000 系列](https://discmaster.textfiles.com/cd-rom?search=minami+2000)。
- S3：[Minami 2000 #0 版次](https://discmaster.textfiles.com/browse/46575)。
- S4：[IA minami-00 metadata](https://archive.org/metadata/minami-00)。
- S5：[Scout 实际期次目录](https://scout.wisc.edu/report/past)及[历史分页](https://scout.wisc.edu/report/past?page=21)。
- S6：[Scout 1996-11-08](https://scout.wisc.edu/report/1996/1108)。
- S7：[GovInfo GOVMAN 1997 package](https://www.govinfo.gov/app/details/GOVMAN-1997-05-30)。
- S8：[GOVMAN 官方帮助](https://www.govinfo.gov/help/govman)。
- S9：[GOVMAN 原页码 633–635 granule](https://www.govinfo.gov/content/pkg/GOVMAN-1997-05-30/html/GOVMAN-1997-05-30-Pg633.htm)。
- S10：[GovInfo sitemap](https://github.com/usgpo/sitemap)及[GOVMAN bulkdata](https://www.govinfo.gov/bulkdata/GOVMAN)。

### 组件和论文

- C1：[IA Metadata API](https://archive.org/developers/md-read.html)；[internetarchive search 实现](https://github.com/jjjake/internetarchive/blob/master/internetarchive/search.py)。
- C2：[ACHE WWW 2007 原文](https://archives.iw3c2.org/www2007/papers/paper429.pdf)。
- C3：[ACHE SeedFinder](https://ache.readthedocs.io/en/latest/seed-finder.html)。
- C4：[ACHE 0.15.0](https://github.com/VIDA-NYU/ache/tree/0.15.0)。
- C5：[Hyphe 原论文](https://medialab.sciencespo.fr/publications/Jacomy_Girard_Ooghe_Venturini_Hyphe_ICWSM.pdf)。
- C6：[Hyphe v1.12.2](https://github.com/medialab/hyphe/releases/tag/v1.12.2)及[固定许可证](https://github.com/medialab/hyphe/blob/v1.12.2/LICENSE)。
- C7：[Hyphe 的实际研究应用及图数据](https://medialab.github.io/communautes-libres-graph/)。
- C8：[Scrapy scheduler](https://docs.scrapy.org/en/latest/topics/scheduler.html)及[AutoThrottle](https://docs.scrapy.org/en/latest/topics/autothrottle.html)。
- C9：[Heritrix 状态词汇](https://heritrix.readthedocs.io/en/latest/glossary.html)及[3.19.0 发布](https://github.com/internetarchive/heritrix3/releases/tag/3.19.0)。
- C10：[OAI-PMH 正式协议](https://www.openarchives.org/OAI/openarchivesprotocol.html)及[Sickle](https://sickle.readthedocs.io/en/latest/)。
- C11：[IIIF Presentation 3](https://iiif.io/api/presentation/3.0/)。
- C12：[ResourceSync 1.1](https://www.openarchives.org/rs/1.1/resourcesync)。
- C13：[EDBT 2026 原文及会议版扩展材料](https://arxiv.org/html/2602.11874v1)。
- C14：[固定实验代码 README](https://github.com/AntoineGauquier/efficient_crawler_for_scalable_web_data_acquisition/blob/57e334c9ee9a3ef9175210c3120d4c6018b3e43c/README.md)及[MIT LICENSE](https://github.com/AntoineGauquier/efficient_crawler_for_scalable_web_data_acquisition/blob/57e334c9ee9a3ef9175210c3120d4c6018b3e43c/LICENSE)。
- C15：[VW contextual bandit／ADF 官方教程](https://vowpalwabbit.org/docs/vowpal_wabbit/python/latest/tutorials/python_Contextual_bandits_and_Vowpal_Wabbit.html)及[9.11.9 发布](https://github.com/VowpalWabbit/vowpal_wabbit/releases/tag/9.11.9)。
- C16：[MABWiser 官方文档](https://fidelity.github.io/mabwiser/)。
