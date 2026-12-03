# 元来源发现设计审查：能否找到可审核的年度增量

审查日期：2026-12-03（UTC+8）。被审源码：88f86d2aad483e468f48af1b6a9bd7a991fa8b77。

本报告结合现有源码、正式任务规则、已保留的来源结算、用户提供的部署观察，以及聚焦爬虫和数据集发现的一手论文、官方实现文档。工程复现见 [审计 JSON](../audit/engineering/meta_source_design_audit_20261203.json)。本轮只做设计审查和离线机制验证，没有访问生产数据库、下载待消费归档或修改运行代码。当前实测累计仍以 [证据总表](CURRENT_EVIDENCE_AND_DECISIONS.md) 的 490 host-year / 317.1713 EED 为准。

## 1. 判断

**现有元来源爬虫能够找到部分与历史网络相关的材料，并沿已支持的平台和网页范围消费原件；它尚未形成经过验证的、面向 1996—2001 年可审核且基线外 host-year 的来源发现机制。**

核心差距不只是吞吐。当前系统已经具备注册方路由、候选分类、文件身份、原件保留、解析、节点粗筛、严格审核和净差集结算，但发现侧与这些终端条件没有充分接通。扩大请求量，会同时扩大有用线索、无关版本和重复内容的获取量；目前没有证据可量化其比例。

应当分别回答四个问题：

| 层次 | 要找到的对象 | 成功的实际含义 |
|---|---|---|
| 入口发现 | 论文、机构页、馆藏目录、索引 | 存在通向具体资料的可执行下一步 |
| 原件定位 | 数据集版本、分发文件、成员、分片 | 资料身份、访问路径和解析方式可核对 |
| 证据发现 | 有日期且符合规则的原始记录 | 能绑定 exact hostname、核心年及逐项出处 |
| 增量发现 | 上述合格记录中的全局差集 | 扣除冻结基线 B 与累计账本 A 后产生净 EED |

前三层的成果都可保留为真实进展，但不能替代第四层。查找辅助材料没有直接 EED，不意味着它没有通向新原件的价值。

### 1.1 为什么仅看元数据不能保证“精确”

如果两种内容情形与当前可见元数据都相容，但一种含有可审核新键、另一种没有，只读这些元数据的程序就无法同时保证判断正确。这是输入信息不足造成的可辨识性限制，不是换一个关键词模型或大模型就能消除的误差。

标题、DOI、大小和格式通常没有完整编码逐记录日期语义与 B∪A 的差集。即使内容不变，A 的更新也会改变该来源的边际价值。可信内容画像、已审核收据和完整清单可以减少不确定性；不必为确认已知事实重新下载每一份原件。

设 s 是一个明确版本和操作范围，K_s 是其中已按现行规则审核的唯一 hostname-year 集合，w(h) 是官方模型中对应 hostname 的权重：

$$
\Delta \operatorname{EED}(s\mid B,A)
=\sum_{(h,y)\in K_s\setminus(B\cup A)}w(h).
$$

发现侧应预测和逐步验证这个量，同时记录预测依据。实际记账只能使用已经成立的集合差。两个来源相对于 B 各自有收益，不代表它们的收益可以相加；必须去除来源间重叠。

## 2. 源码核查：八个具体断点

以下是被审版本及仓库默认配置的结论，不能直接代替部署节点额外配置的检查。

### 2.1 查询有静态种子，缺少根据缺口生成新查询的闭环

[默认查询](../config/source_frontier_seeds.json) 共 19 个入口：17 个 search、2 个 detail。[source_watch](../src/creeperman/source_watch.py) 的初始化与 revisit，以及 source_frontier 的分页，主要复用既定查询。发现 DOI、文件和页面链接可以扩展工作，因此它并不是完全封闭的 URL 清单；但 live 路径没有根据新机构、新集合、版本和未解决字段合成下一次检索的调用。

Crossref 入口实际使用 query.bibliographic。这适合发现描述数据集的学术材料，不能把命中直接解释为可下载历史网站记录。区域检索词也仍然在同一个文献元数据空间中搜索。

仓库另有 discovery_strategy / discovery_epoch / competition_cycle，其中 v2 可记录更丰富的动作成本，但代码存在不等于已进入 catalog 在线选择。启用 LivePolicy 时，catalog 在线选择调用 Frontier.choose → LivePolicy.select → discovery_rank.batch_features；未启用时使用 Frontier.choose 的 fallback。本轮未读取生产 policy 配置。

### 2.2 来源已被识别，后续路径仍可能断开

[source_routing.drain_pages](../src/creeperman/source_routing.py) 只把 URL 交给数据库中已有的 page_scopes；[仓库默认](../config/source_page_scopes.json) 为六个站点范围。一般 URL 路由主要识别 IA、Zenodo 和 DOI。

离线 fixture：

~~~text
标题：University historical web archive
描述：Complete WARC captures for 1998.
URL：https://archives.example.edu/collection/history

classify → catalog_record，priority 18
属于默认网页 scope → false
~~~

这证明了“识别出馆藏候选”不保证有可执行的下一跳。该 URL 是合成输入，没有请求，也不代表现实中存在这样的资料。生产是否另配 scope，本轮未读取。

### 2.3 时间判断依赖字段位置，尚未规范化时间含义

[source_frontier](../src/creeperman/source_frontier.py) 保存 DataCite publicationYear 和 date_fields；代码搜索没有找到后续使用 date_fields 的筛选或排序逻辑。

[source_candidates.initial_state](../src/creeperman/source_candidates.py) 对 archive derivative 的后核心年覆盖判断，将 catalog title 传给 [late_coverage](../src/creeperman/archive_derivatives.py)，没有在该判断中统一解释 description 或结构化 Coverage/Collected。

同一 AUK 文件的两种输入已经独立复现：

| 差别 | 初始状态 |
|---|---|
| description 明确写 collected between 2013 and 2018，标题不写范围 | pending |
| 保留同样 description，并把 2013-2018 加入标题 | deferred |

因此，修复目标不能仅是把几个文本字段拼接后继续正则匹配。必须区分“何时发布”“何时采集”“描述哪个时代”，保留每项断言的适用对象、出处和冲突。

现有 historical_year_verified=false、qualification=not_evaluated 是正确边界，应继续保留。问题在于这些尚未判定的状态没有产生足够具体的下一步计划。

### 2.4 PDF 被统一排除，形成来源召回盲点

source_candidates.classify 排除 PDF 文件描述符。合成输入 “Internet directory 1998 / guide.pdf” 的结果为 None。

这不能证明该 PDF 中实际有合格证据，却证明系统无法在这一阶段区分普通论文附件与可能的历史目录原件。应当按材料角色保留候选及“格式或路径尚未支持”的状态，避免在记录缺口之前就消失。是否接入 PDF 解析，仍应由具体原件的语义、访问条件和预期价值决定。

### 2.5 现用收益排序没有优化完整资源成本

[discovery_rank.batch_features](../src/creeperman/discovery_rank.py) 的 arm_yield 为：

$$
\frac{\sum \text{net\_eed}\times\text{credit}}
{\max(1,\sum \text{requests})}.
$$

但 [source_settlement.consume](../src/creeperman/source_settlement.py) 的自动导入将 requests 写为 0；bytes 来自原件大小，wall_millis 来自 parse+review active 时间。这个成本没有覆盖发现、robots、下载、重试和等待；现用 batch_features 也没有把 bytes 或 wall_millis 用于排序。

内存 SQLite 的人工输入验证如下。人工奖励只用于工程函数检查，没有进入生产或账本：

| synthetic net_eed | requests | bytes、wall_millis 各自取值 | arm_yield |
|---:|---:|---:|---:|
| 10 | 0 | 1,000 | 10 |
| 10 | 0 | 1,000,000,000 | 10 |
| 10 | 5 | 1,000,000,000 | 2 |

所以，自动链路主要提供累计 credited EED 信号，不能解释为 EED/秒或 EED/GiB。当前没有生产新收益，尚不能说这个缺口已造成某一次具体的错误选源；但它确实阻止未来从巨大成本差异中学习。

### 2.6 严格保留未知是对的，但不能只等待终端 EED 才学习

source_settlement 对没有 authority 或 source_reviewable_keys 的审核直接返回 review_pending，在终端训练导入之前结束。空训练表启动、随后结果全部走此分支时，path_score、arm_yield 和 arm_attempts 持续为 0。

安装仓库默认 LivePolicy 时，排序为 local_available → path_score → arm_yield → static_priority → depth → input_order，另有每五次一次的探索。在上述条件下，它主要依赖已有启发式、顺序和探索。已有 prior 账本不自动变成新来源训练奖励。

不能把未知来源补成零收益来“启动学习”。应另建有证据的中间标签：已定位原件、已识别字段、确认采集期、确认记录角色、明确完整范围仅含非核心年等。这些监督预测模型，不产生虚假的 EED。

### 2.7 人类已关闭范围与机器选择状态未证明完全接通

[discovery_bootstrap](../src/creeperman/discovery_bootstrap.py) 支持 SHA-256 + operator + coverage_scope 精确关闭，但仓库默认 completed_operations 为空。源码中未找到把 CURRENT_EVIDENCE_AND_DECISIONS.md 或 source_registry.current_decisions 的文档指针转换成机器关闭收据的路径。

这不证明生产在重复下载。source_queue 的稳定身份、保留原件和可选本地库存检查已有防重能力；生产导入了哪些收据，本轮未知。应审计“关闭范围 → 调度可见状态”的覆盖率，而不是再写一套全族黑名单。

### 2.8 指标与调度观测须按实际对象解释

sources_discovered 当前来自 new_candidates，可能包括非文件或已 deferred 的候选；仓库本来就没有把它定义为已合格来源。应增加更接近终点的指标。

此前六个 family 近乎均分请求，也不能证明六个独立 provider 的 pacing：original-crawl、http-survey、regional-fr/de/iberian/jp 的这些默认查询都走 Crossref；fallback 包含 family spent 公平排序，dispatcher 对同一 provider 至多一个在途请求。真实瓶颈需按 provider、endpoint 和实际准入账本判断。

## 3. 项目自己的结算，已经说明应该检索什么

[证据总表](CURRENT_EVIDENCE_AND_DECISIONS.md) 记录了非常有区分力的对照：

| 已完成的确切范围 | 已保留结果 | 对选源的含义 |
|---|---|---|
| DMOZ 2000 KT 版本 | 3,928 hosts，贡献 99 项 | 小而符合目标年的版本可以很有价值 |
| 同轮百万量级 DMOZ 2001 主目录 | 贡献 1 项 | 家族和体积不能替代版本的基线缺口 |
| LAW WebBase 完整节点文件 | 118,142,155 URL，738,469 hosts，净 0 EED | 大规模正确解析仍可能完全没有净贡献 |
| WebKB 与 Linux Gazette 已审范围 | 分别 5.8302、5.7310 EED | 原生日期与权威同期目录已存在成功路径 |
| 已消费光盘目录及 HTML 范围 | 不同成员的收益差异显著 | 介质整体名称不是最佳处理单位 |

这些结果不应再消耗线上获取成本来重证，也不能被外推为对整个来源族的永久否定。最佳选择单位是：

**机构/保管方 → 集合 → 版本 → 分发文件 → 成员或分片 → 记录角色 → 已完成操作范围。**

用户提供的 47 个 AUK/Parquet 文件已在 [身份核对](SOURCE_RECORD_SCHEDULING_2026-12-03.md) 中校正为 25 个 record：22 对双 flavor，加 3 个仅 Parquet。DOI 可辅助分组，但不能单凭同 DOI 就认定两个文件等价；也不能单凭不同 DOI 就认定历史采集独立。

## 4. 论文与成熟实现：可迁移的具体机制

本轮核读一手论文和官方项目文档，没有运行作者完整系统，也没有把作者实验的 harvest rate 当作 Creeperman 的 EED 指标。

| 工作 | 可用机制 | 对本项目的限制 |
|---|---|---|
| Focused Crawling，WWW 1999 [R1] | 目标分类与链接枢纽分析，利用正例指定目标 | 主题相关页面的命中率不等于可审核年度增量 |
| Context Graphs，VLDB 2000 [R2] | 学习目标附近的路径结构，允许经过非目标页面 | 当代公开反向链接不一定可得；不保证全网召回 |
| ACHE，WWW 2007；官方工具 [R3–R5] | 目标判别与链接选择分离；成功路径反馈；自动扩展查询入口 | 稀疏目标下在线学习也可能没有足够反馈；不能照搬所有默认预算或外部搜索接口 |
| Auctus，PVLDB 2021 demo [R6–R7] | 读取实际内容形成类型、时间范围等紧凑画像；本地生成后上传画像 | 画像里的时间列还须解释其语义；抽样不是完整覆盖证明 |
| Aurum，ICDE 2018 [R8] | 一次画像、多次查询，利用列关系与可复用签名组织已可访问数据 | 解决已知数据湖发现，不负责找到所有未知公开原件；近似重合不替代精确差集 |
| Google Dataset Search，WebConf 2019 [R9] | 规范化元数据，区分数据集页、搜索页、复制品与来源关系 | 论文明确搜索的是元数据，实际数据可能不可直接访问；不能把搜索命中当作消费或资格成立 |

对 Creeperman 最直接的是两组组合：

1. **ACHE 的路径学习 + 明确的终端来源判别。** 一个 IIPC 或出版社目录页可值得继续探索，同时不被当成年度证据。需要正负对照，避免只学会“来自这个站就是正例”。ACHE 官方教程明确提醒按站点收集正负样本；其论文也报告过目标过稀疏、反馈不足的情况。[R3–R5]
2. **Auctus/Aurum 的内容画像 + 本项目的时间语义和 B∪A。** 三个节点都能在一次解析中形成紧凑画像，Hub 用画像决定后续动作。复用结构与流程，不把列类型推断、采样范围或 MinHash 相似性升级成年度资格。[R6–R8]

## 5. 先建立能够用于决策的来源描述

每个字段可为 unknown。目标是明确下一步要消除哪一个不确定性，不能让缺字段自动变成否定。

| 字段组 | 需要保存的内容 | 直接用途 |
|---|---|---|
| 身份 | custodian、collection、record/DOI、edition、distribution、hash、mirror/derived relation | 合并重复入口，保留不同版本/投影 |
| 时间断言 | value/interval、time_role、applies_to、原始字段或成员定位、提取方法、验证状态 | 区分采集、内容覆盖、发行、载体、引用年份 |
| 记录语义 | URL/hostname 字段、源/目标角色、目录条目/捕获/普通引用、规范化损失 | 判断是否有可审核 exact host-year 路径 |
| 获取 | 原件 URI、容器、内层格式、schema、Range/索引、访问条件、大小 | 选择低成本获取和可运行 parser |
| 观测范围 | complete/sampled/partial/unknown、成员/分片范围、失败或截断位置 | 解释零结果及能否关闭某操作 |
| 内容画像 | 各类日期计数、核心年候选键、记录角色、身份恢复率、重合估计和误差 | 让获取优先级依赖实际内容 |
| 决策与成本 | 待解决问题、可执行下一步、选择理由、成本引用、规则/基线版本、完成收据 | 可重放选择，避免重复成本和虚假奖励 |

### 5.1 时间角色必须分开

DataCite 的 PublicationYear 是资源公开可用年份，数字化后的发布日期可能晚于原件；Collected 与 Coverage 分别描述采集和内容覆盖。DCAT 同样区分发布、修改、内容时间覆盖、Dataset 和 Distribution。[R10–R12]

因此，一个 2020 年发布、保存 1998 年记录的资料不能因“新 DOI”被排除；一个题名讨论 1998 年、实际采集于 2018 年的数据也不能因出现关键词被升级。系列覆盖 1996—2020，不等于每个子版本都含核心年。

日期断言的最小表示可以是：

~~~text
value_or_interval
time_role: capture / collected / content_coverage / publication / carrier_or_member / reference
applies_to: collection / edition / file / member / record
source_locator + raw_value
extraction_method + verification_state
~~~

角色可扩展，例如 created、modified、catalog_registered；采集期间和内容描述的期间分别保存，不因数值相同就合并含义。

RFC 7089 区分请求的 Accept-Datetime 与返回历史状态的 Memento-Datetime；请求参数中的年份不是捕获证明。归档时间一致性研究还说明，根页面与嵌入资源可以有不同时间。[R13–R14]

但这些结论不能反过来把所有目录链接都永久标为 reference-only。项目正式 §IV 接受可核对版次和逐项条目的权威同期目录/图谱。ISO 文件名、成员 mtime、卷日期都要保留为不同依据；是否能关联到具名目录条目，由具体规则和原件判断。[本项目规则](SOURCES_AND_AUDIT.md)

## 6. 下一步选择应围绕缺失信息，而非只排现成 URL

建议将发现分为两种模型：

- **路径模型：** 当前页面、引用或目录是否有望通向目标资料？看机构、集合名、真实链接关系与后续成功路径。
- **资料模型：** 已定位版本是否可能提供核心年、可审核、基线外的记录？看时间语义、字段、记录角色、画像和重合。

它们共享来源身份与出处，但使用不同标签。论文、馆藏页、finding aid 的成功是找到更明确的下一步；原件的成功须按实际内容验证。

~~~mermaid
flowchart TD
  A["检索命中或真实链接"] --> B["身份、版本和时间断言"]
  B --> C{"当前缺口"}
  C -->|缺原件路径| D["机构页、关系链接、版本清单"]
  C -->|缺内容语义| E["索引、schema、格式感知探测"]
  D --> B
  E --> F["节点本地画像与候选键"]
  F --> G{"规则与范围"}
  G -->|证据成立| H["精确差集和净 EED"]
  G -->|未解决| I["保留未知及所需下一步"]
  H --> J["更新路径、资料与成本模型"]
  I --> J
  J --> C
~~~

### 6.1 动态查询的输入应来自已观察对象

例如，发现一个机构持有某个集合，但缺版本文件时，下一步应查询该集合的版本清单、原件说明或原文实际指向的数据页；若缺日期语义，则优先查 README/schema/馆藏说明。查询模板按各 provider 的字段和语法编译，不能把同一组词原样投向所有接口。

同时保留独立的跨机构、地区、年代、格式探索，避免模型只重复已知成功家族。使用新查询的依据可以是已观察的名称、关系、未解决字段和可用检索能力；不猜测目标 hostname、不从基线生成子域。

新机构页面应有可执行的受控探测路径：先跟随真实观察到的 URL，判断页面角色和新信息，再决定是否扩大相应范围。边界来自任务相关性、重复状态、访问规则和实际资源，不重新加入固定“两页”或“几十请求”之类人为总量限制。

### 6.2 中间标签不能制造奖励循环

找到 DOI、生成画像、打开镜像页可以改变知识状态，但不能每次都累加业务奖励。路径价值是未来终端收益的条件预测；实际净 EED 只结算一次。

同一文件经多个入口找到时，可更新各路径的预测模型，但报表必须区分学习归因与业务记账。按来源身份、版本和已知信息去重；绕回相同状态不产生新进展。无实质新信息的元数据 revisit 只有维护成本。

若以后使用显式中间奖励，应验证它依赖信息状态的变化，且闭环不能产生正收益；不能仅命名 information_gain 就假定这一性质成立。

## 7. 内容探测与空间效率

先获取能最大程度消除当前不确定性、且成本较低的材料，之后再升级。这样可以提高消费效率，同时不把局部探测假装成完整排除。

| 格式/材料 | 合理动作 | 必须保留的限制 |
|---|---|---|
| 元数据、README、manifest | 查版本、覆盖、字段、分片与真实链接 | 发布者描述是有出处的断言，仍需按内容验证 |
| 原生 Parquet | 在支持可核对 Range/seek 的对象上先读 footer/schema，再选列和 row group | min/max 跨过目标年不证明中间每年存在；需检查实际值 |
| CDX、ARC、WARC | 保留 original URL、真实记录时间与角色，按年投影并去重 | 查询年、重放层时间、转换时间不代替原始捕获 |
| ISO 或 BIN+CUE | 读取目录结构，优先具名目录、URL 映射和所需成员 | 介质年不能无条件传给全部链接；认可的目录证据也不能一律降为引用 |
| TAR.GZ/AUK | 先用外部说明；必要时顺序解压、按真正内层 schema 解析 | 前缀未见核心年不表示后续没有 |
| TAR.GZ/Parquet | 外层解压与内层 seekable 处理分别规划，必要时只暂存相关成员 | 不能承诺从 gzip 尾部直接读取任意 Parquet footer |

Parquet 官方格式将列块位置等信息放在尾部元数据，支持先定位再选列；gzip 格式本身不提供随机访问。因此，“读取少量元数据即可解析全部 28 GiB 包”的承诺不成立。[R15–R16]

三个节点都应在已承担的解析通路中生成画像；具有对应基线和规则资产的节点就地审核、差集。只有 Bloom 快照的节点可以做明确标记的粗筛，Bloom 命中不能作为已重复的精确裁决。

画像必须带 source hash、parser/schema 版本、时间含义、实际覆盖范围和计数来源。尽量在一次扫描中计算，批次更新；不为每条观察追加一串数据库写入。概览保存紧凑统计，可复核记录仍保留出处。

Auctus 文档支持本地画像后发送摘要，但其 profiler 的默认约 5 MB 抽样行为不适合作为本项目的完整性规则。抽样画像须明确 sampled；没有观测到某一年不能关闭未读范围。[R7]

## 8. 调度目标：净贡献与实际资源一起度量

来源的价值取决于当前 B∪A、规则、已完成范围和可用访问路径。选择器可估计下一动作的边际净贡献，同时单独表示不确定性；资料尚未读取时，没有可靠依据便不输出假精确数字。

实际成本至少分开：

- 发现、robots、下载、重试的请求数和实际传输字节；
- 各阶段 active 时间、端到端经过时间，以及因真实 provider pacing/冷却导致的等待；
- 解析峰值工作空间、保留原件字节及占用时长；
- 共享祖先获取成本、重审成本、可复用结果和释放的副本。

不能把 CPU 秒、GiB 和 elapsed 秒不加单位权重地相加。报告分别给 EED/端到端秒、EED/网络 GiB、EED/CPU 小时及 GiB·小时占用；调度再依当前瓶颈使用明确的成本权重或资源约束。并行节点 active 时间相加不是机群 elapsed 时间。

成本用不可变事件 ID/批次引用归因，避免同一元数据响应在多个派生文件中全额重复计费，也避免重审时把历史下载算成新流量。requests=0 只能表示确实未发生新请求或已注明上游成本引用，不能代表成本未知。

300,000 EED/日约等于持续 3.4722 EED/秒。这是终点要求，不是下载或解析速率。现有零测得净贡献不能给出有限的“还需加速多少倍”；来源的合格率、边际新颖性和可持续库存未验证前，不能承诺某个并发数会达到该目标。

## 9. 怎样验证“找得准”

### 9.1 先区分两种实验

**固定候选池实验**检验排序、语义判断、成本与画像。复用已有原件和保留响应，按来源/版本完整标注；只能报告该池的 precision/recall，不代表全互联网。

**前瞻发现实验**检验能否发现旧爬虫没有触及的来源。给策略相同起点、规则、起始 B/A 和资源条件；记录实际搜索与路径、独立来源身份、后续审核和净贡献。开放网络全部正例未知时，不报告全网 recall。

重放中隐藏测试对象的显式名称/URL，并按真实保留的链接关系开放可见信息；缺失的历史搜索结果属于不可观测，不能补成失败。单纯在旧爬虫产生的池里重排，不能验证新的机构发现能力。

### 9.2 必须覆盖的对照

1. 现代发布、内容属于核心年。
2. 标题提到核心年，但采集实际在 2001 年后。
3. 同一覆盖断言出现在标题、说明或结构化日期的不同位置。
4. 系列覆盖核心年，具体子版本不覆盖或未知。
5. 有日期且具名的权威目录，逐行没有独立日期列。
6. 有年份的普通引用、论文版本变化或重放时间偏移。
7. 已识别但不在旧 scopes 的机构 landing。
8. 可能是原件的 PDF 与仅介绍资料的论文 PDF。
9. 大而基线饱和的资料与小而有增量的资料。
10. 同一 record 的 AUK/Parquet、镜像、近重复版本。
11. parser/profile 缺失、下载失败、只检查过样本。
12. 同一具体版本的已关闭操作与新版本/新操作。

正例可来自已成功审核的材料，难负例来自已经充分核实的不适用范围；不重新下载、不再发奖励。人工 fixture 和评分只保留在隔离工程测试中。用户报告的 151 个 unknown profile 也不能充当已判负例。

划分训练/测试时，把同 record、版本、内容副本放在同组，并增加机构或集合留出。随机切分观察行会让相同来源同时出现在两侧，从而夸大泛化能力。

### 9.3 指标与分母

| 指标 | 分母或单位 | 解释 |
|---|---|---|
| 原件定位 precision | 已检查的独立版本/分发对象 | 是否定位到真实可消费对象 |
| 核心年语义 precision | 已核实内容范围的来源 | 是否实际包含目标年代且日期角色正确 |
| 合格来源 precision | 已完成相应审核的来源范围 | 是否有规则接受的唯一年度键 |
| 净收益来源比例 | 固定 B/A 下已审来源 | 是否有全局净增；须报告重叠和处理顺序 |
| 首个原件、首个合格键、首个净贡献延迟 | 端到端 elapsed 时间 | 识别等待和供给断点 |
| 集合净 EED 与资源 | elapsed、实际网络 GiB、CPU 小时、GiB·小时 | 不把每来源潜在收益直接求和 |
| unknown 与低排审计比例 | 所有进入决策的来源 | 防止只在容易验证的子集上报好成绩 |
| 池内 recall、独立机构/版次覆盖 | 明确标注的审计池 | 不冒充开放网络完整召回 |

若前 k 个候选中已知 r 个满足某个二元目标，u 个尚未确定，则该目标的 precision 至少 r/k、至多 (r+u)/k。只在完成审核者中计算得到的是条件精确率，应同时报告未知量；未被选择或未完成不能自动算负例。

历史日志只观测被选择动作的后果。Li 等的离线 bandit 评估依赖随机日志等条件，不能直接套到确定性过滤、动态 frontier、延迟收益的旧爬虫日志。[R17] 今后保留选择理由/概率并做分层审计；选择概率为零的对象不能靠事后逆倾向权重补出结果。

## 10. 修复顺序与验收契约

| 优先级 | 仓库位置 | 改动目标 | 验收依据 |
|---|---|---|---|
| P0 | source_frontier / source_candidates / archive_derivatives | 提取并消费带角色、范围、出处的时间断言；区分材料角色 | 日期换字段不改变含义判断；现代发布旧内容不误排；未知保持未知 |
| P0 | source_routing / source_pages | 给已观察的新机构 landing 建立实际下一跳；明确未支持原件 | 同一候选能说明下一动作或具体阻塞，不再静默掉出 |
| P0 | source_settlement / discovery_rank / 指标归因 | 对齐完整成本、终端收益与中间标签 | 成本变化影响所声明的成本策略；来源重叠、重复入口、重审不重复计分/计费 |
| P1 | source_worker / source_packages / review profile | 解析时一次生成紧凑内容画像，区分完整与样本 | 三节点可复用；日期、记录角色、成员定位和差集版本可追溯 |
| P1 | bootstrap / queue / precheck | 将已有精确关闭收据对接选择状态 | 已消费范围可解释地跳过；新版本、新内容、新操作不被整族封禁 |
| P2 | source_watch / policy / 受支持搜索适配器 | 按未解决字段生成查询与路径动作，保留探索 | 固定池实验与新的前瞻发现分别优于当前基线，错误边界可复现 |

P0 与 P1 应复用现有身份、parser、收据、粗筛及严格结算，不把系统换成另一个通用爬虫。P2 的学习模型建立在真实的中间标签与完整成本上，不能先期待稀疏终端奖励自己修好检索问题。

本轮完成的是审查、可复现工程证据与改造契约，运行代码保持不变。五组 fixture 已独立重放，序列化规范化后逐项相等；未运行生产获取或宣称采集效果改善。后续实际实现应据此保留旧策略作对照，用真实来源级结果决定采用。

## 11. 一手文献与实现入口

- **R1** Chakrabarti et al. *Focused Crawling: A New Approach to Topic-Specific Web Resource Discovery*, WWW 1999. [作者全文](https://www.cse.iitb.ac.in/~soumen/doc/www1999f/html/)
- **R2** Diligenti et al. *Focused Crawling Using Context Graphs*, VLDB 2000. [会议论文](https://vldb.org/conf/2000/P527.pdf)
- **R3** Barbosa & Freire. *An Adaptive Crawler for Locating Hidden-Web Entry Points*, WWW 2007. [会议论文](https://archives.iw3c2.org/www2007/papers/paper429.pdf)
- **R4** ACHE. [官方 focused crawl 教程](https://ache.readthedocs.io/en/latest/tutorial-focused-crawl.html) · [仓库](https://github.com/VIDA-NYU/ache)
- **R5** ACHE. [SeedFinder](https://ache.readthedocs.io/en/latest/seed-finder.html)；关联论文 *Finding Seeds to Bootstrap Focused Crawlers*, 2016，[DOI](https://doi.org/10.1007/s11280-015-0331-7)。
- **R6** Castelo et al. *Auctus: A Dataset Search Engine for Data Discovery and Augmentation*, PVLDB 14(12):2791–2794, 2021，demo。[全文](https://arxiv.org/pdf/2102.05716) · [仓库](https://github.com/VIDA-NYU/auctus)
- **R7** Auctus. [官方 profiler 文档](https://docs.auctus.vida-nyu.org/python/datamart-profiler.html)
- **R8** Fernandez et al. *Aurum: A Data Discovery System*, ICDE 2018。[作者全文](https://raulcastrofernandez.com/papers/icde18-aurum.pdf) · [仓库](https://github.com/mitdbg/aurum-datadiscovery)
- **R9** Noy, Burgess & Brickley. *Google Dataset Search: Building a Search Engine for Datasets in an Open Web Ecosystem*, WebConf 2019。[作者机构全文](https://storage.googleapis.com/gweb-research2023-media/pubtools/4889.pdf)
- **R10** DataCite Metadata Schema 4.7. [PublicationYear](https://datacite-metadata-schema.readthedocs.io/en/4.7/properties/publicationyear/)
- **R11** DataCite Metadata Schema 4.7. [dateType](https://datacite-metadata-schema.readthedocs.io/en/4.7/appendices/appendix-1/dateType/)
- **R12** W3C. [Data Catalog Vocabulary, DCAT 3](https://www.w3.org/TR/vocab-dcat-3/)，Dataset、Distribution、CatalogRecord 和 temporal 属性。
- **R13** Van de Sompel et al. [RFC 7089: Memento](https://www.rfc-editor.org/rfc/rfc7089.html)，2013，Informational RFC。
- **R14** Ainsworth, Nelson & Van de Sompel. *A Framework for Evaluation of Composite Memento Temporal Coherence*, 2014。[作者稿 v3](https://arxiv.org/abs/1402.0928)
- **R15** Apache Parquet. [File Format](https://parquet.apache.org/docs/file-format/)
- **R16** Deutsch. [RFC 1952: GZIP File Format Specification](https://www.rfc-editor.org/rfc/rfc1952.html)，§1.1。
- **R17** Li, Chu, Langford & Wang. *Unbiased Offline Evaluation of Contextual-bandit-based News Article Recommendation Algorithms*, WSDM 2011。[作者机构全文](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/published-3.pdf)
