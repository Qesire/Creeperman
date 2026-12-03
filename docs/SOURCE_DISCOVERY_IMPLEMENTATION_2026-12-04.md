# 元来源发现：时间语义、后续获取与真实反馈

日期：2026-12-04（UTC+8）。承接 [12 月 3 日设计审查](META_SOURCE_DESIGN_REVIEW_2026-12-03.md)，基于仓库 `99cde04` 实施。只修改仓库，由用户部署；本轮没有访问生产数据库、获取待消费大包或写入权威账本。现有累计 **490 host-year / 317.1713 EED** 保持原有证据口径。

## 1. 改变实际选源行为

| 原断点 | 本次行为 | 验证边界 |
|---|---|---|
| 采集期写在标题会延期、写在 description 或 DataCite dates 不会 | 统一带角色、对象范围和出处的时间断言；结构化字段及有明确语义的文本共同参与获取判断 | 发布者声明只用于获取与排序，不成为已审核年份 |
| 识别了新机构馆藏，却不在原来的 page scopes 内 | 为实际观察到的来源 URL 建立精确页面范围，沿来源操作链接继续获取 | 保留显式主机/路径排除、robots、真实限速和 Retry-After |
| 原件只在网页 JSON-LD 中声明 | 使用 `extruct` 提取 JSON-LD，投影 Dataset / DatasetSeries / Distribution 的真实访问关系 | 本地已知词汇的窄投影；不假装实现完整 JSON-LD 推理或远程上下文 |
| 有具名馆藏但缺少原件，系统只能重复种子查询 | 从保留的真实标题产生可去重的缺口查询，先走已观察的平台 detail 路由 | 只使用已选 search provider，不生成未经观察的 URL、机构或版本 |
| 无 EED 时长期不能学习 | 将“原件已取得并完成解析”“解析记录含核心年”“明确规则下有可审核键”分开反馈 | 未知、日期仅用于引用、政策未定不变成负例或零 EED |
| 成本只有部分聚合数，下载失败与历史重试无法归因 | 关联 catalog、pages、robots、source HTTP、parse、review 的独立收据 | 未测量维度保持 NULL；active effort 不等于整机或集群墙钟时间 |
| 累计统计随着请求历史增大拖慢选择 | 用小型 arm / token 聚合表和有游标的反馈流；默认选择使用已有 SQL 队列的 128 项窗口 | 128 是一次计算窗口，不限制总来源数、查询数或运行时长 |
| 历史目录 PDF 被直接丢弃 | 保留具有目录原件角色的 PDF 候选，缺解析器时显示 `parser_required` | 没有新增通用 PDF/OCR 解析器，也不把论文附件都当来源 |

运行主路径仍是 catalog/pages → source Hub → 各节点消费与本地粗筛 → 有明确规则的审核 → 权威差集结算。新增机制使用已有数据库、队列、租约和结算出口，没有引入另一套调度服务。

## 2. 时间语义与数据对象保持对应

`source_semantics.describe` 保留每条断言的 `time_role`、`applies_to`、`subject`、`source_locator`、原值、提取方式和验证状态。获取侧摘要只有 `unknown / overlap / outside / conflict`。

- DataCite `Collected` 与 `Coverage` 分开解释；`Issued`、publicationYear、文件修改日期、引用年份不自动变成历史网站年份。
- 文件自身明确的采集期优先于系列的宽泛覆盖期；继承声明保留原系列对象和范围。
- 同一 URL 多个见证有矛盾或未知时，不能用最后一条声明覆盖之前的不确定性。
- “Includes examples captured in 2018”、局部样例、否定句和未明确的旧资料日期，不足以关闭整个集合的核心年获取。
- Dataset 的标题和描述不再复制成 distribution 自身的日期事实。父对象通过 `record_id` 关联。

候选数据库只增加紧凑的逐见证摘要，不给数十万普通链接都复制一份日期契约。v6 后台回填以原观察为依据，保留人工 disposition、既有收据和已知原件。

这些规则减少已明确不属于核心年的大文件进入获取队列；它们没有证明尚未读取的文件实际内容，更不证明基线外净贡献。所有获取提示继续带 `qualification: not_evaluated` 和 `historical_year_verified: false`。

## 3. 原件定位与新机构路径

### 3.1 使用成熟提取器

新增 source extra 依赖 `extruct>=0.18,<1`，本轮验证版本为 0.18.0。HTML/JSON-LD 的提取复用其 `JsonLdExtractor`；Creeperman 只实现与本任务有关的 schema.org/DCAT 字段映射。[R1][R3]

投影支持局部 `@graph`、`@id` 引用、分发的 `contentUrl / downloadURL / accessURL`、版本关系、声明格式、大小和时间覆盖。某一 script 损坏不会丢掉其他有效 script 或普通 HTML 链接。未知远程 context 不触发额外网络请求，也不会被赋予猜测的 schema.org 语义。

已观察的 Zenodo、Internet Archive、DOI 标识继续走原有 API 路由。存在可执行的 detail 任务时先完成该任务，任务结束再重新考虑缺口查询，避免同一记录同时走 API、HTML 和多个标题检索。

对新机构，自动范围绑定到具体 URL，不是授予整个 hostname 任意遍历权限。后续跟随有数据集、下载、清单或版本等角色的实际链接；Home、导航、联系页面不因靠近馆藏介绍就被批量展开。URL 循环和重复观察通过现有身份与收据去重。

`source-page-scopes-v1` 顶层可显式设置 `discover_sources: false`。设置后，已排队的自动范围也进入 `scope_excluded`；重新启用或用显式 scope 接管可恢复，历史收据不删除。

### 3.2 查询由真实缺口驱动

新增 `source_query_plans` 与 `source_query_plan_witnesses`：每个查询保留 provider、原文标题、缺口、实际元数据见证和入队任务。借鉴 ACHE SeedFinder 根据已有线索扩展入口的机制，但本版没有移植其完整分类器或搜索引擎训练流程。[R2]

查询仅使用当前已选择的 DataCite、Zenodo、IA、Crossref 搜索端点。它们仍进入既有请求账本、预算、真实限速、冷却和 Retry-After。暂停预算为 0 时，离线计划可以生成，网络请求不会执行。

DataCite `titles` 按原始各语言标题分别构造查询，不把 `lang/titleType` 拼进精确短语。旧观察缺少 `title_fields` 时，按其保留响应 SHA 恢复原始标题；一个批次内每个响应只解码一次，缓存只保留标题索引。无法恢复时记录 `literal_title_unknown`。

已经定位到的适用原件抑制重复查找；现代 distribution 或仅有域名频率聚合不等于已经找到历史捕获原件。一个见证中的文件不会遮住同一落地页另一版本仍未解决的缺口。人工关闭决定继续保留。

## 4. 反馈与真实成本

### 4.1 三类中间事实单独记账

| 信号 | 建立依据 | 不代表什么 |
|---|---|---|
| `source_located` | Hub 已接纳的实际原件解析结果 | 不代表其年份正确或有增量 |
| `core_year_content` | 已接纳 parser profile 中明确的非引用核心年记录；明确完整的非核心年解析输出可作为该输出范围的反例 | 不是整集合完整覆盖声明，不替代逐项资格 |
| `evidence_bearing` | Hub 验证过的本地审核，在明确规则和 authority 下存在可审核键 | 未扣除权威 B∪A，不是净 EED |

缺 profile、全部无日期、仅有引用年份和缺规则等情况保留为未知。中间标签不写 `discovery_seen` 或净收益账本。

Hub 在现有 source-link 后台循环中独立推进反馈，即使没有任何可回流链接、审核规则仍为空，也能消费已提交的解析事实。反馈错误单独出现在 `discovery_feedback_error`；它不会阻止 HTTP ACK 或其他来源消费。

### 4.2 每次请求的成本可重放

记录实际收到的字节数、请求数、测量到的 active seconds 和独立 elapsed seconds。worker 在获准后开始计量真实 HTTP 传输，并将计时放入其持久收据；等待 origin 的时间不会伪装成下载 active 时间。

同一收据重复 ACK 保留首次计时，即使旧调用方重算了可选 timer，也不改写原值。缺失 active 时间的旧收据保持未知；`0` 表示实测为零。

没有成功生成 manifest 的明确解析/审核失败，通过失败收据登记未测 active 时间；不会把这些 CPU 工作算成零成本。网络字节指标是收到的 HTTP 正文，不包含 TLS、HTTP 头和其他链路开销。

网络反馈按完成时分配的序号推进。较早发起、较晚完成的请求不会因 admission rowid 小于游标而被跳过。一直失败、尚未解析成功的任务也产生真实成本反馈，不会因此获得负 EED 标签。历史回填使用有界事务与持久游标；没有保留收据或无法绑定 job 的成本不猜测。

成本事件按事件身份去重，共享路径不会在同一个 arm 重复计费。归因采用事件首次绑定时实际可见的路径；以后纯重放不会只给新祖先增加分母。结算成本保存稳定的收据引用和快照，旧版已结算收据保持原样。

### 4.3 排序单位明确

新配置提供独立的 EED/active-second、EED/GiB、EED/request 和来源路径信号，不将这些异量纲指标凭任意常数混成一个分数。

`*_cost_known` 只表示该维度完整已测；`*_rate_available` 还要求分母大于零。实测零不能当未知，也不能用 `max(1, requests)` 将未知成本制造为一次免费成功。

有收据的 arm 使用可归因的收益与去重成本；旧人工成本聚合与新请求收据不直接相加，以免同次旧成本重复进入分母。未安装显式策略时，新信号只在既有 SQL 候选窗口内排序；信号相同保留原来的来源意图、family 公平顺序和定期探索。

pages 的本地复用和网络派发分别使用这一窗口排序，并保存独立调度计数，每第五次回到原 SQL 队首。该计数只决定探索，不充作网络请求或性能收据。本地原件仍先于网络请求。

显式 LivePolicy 保持全体 eligible 候选的排名契约。其探索次数改为随 choice 写入同事务增量维护，节点的 family/year/operator 归属变化同步转移既有次数；不再每第五次选择都 JOIN/GROUP BY 全部选择历史。历史库只回填一次，状态或 features 更新不会重算历史。候选数量本身仍影响全局排名开销。

## 5. 旧数据与空间开销

- 保留 HTML 通过独立 `metadata:` locator 命名空间投影 JSON-LD，原有 anchor 行和解析收据不重写。离线回放不重复请求页面。
- 已解析页面和旧来源候选通过独立游标继续扩展，不要求删除数据库或清空收据。
- 候选语义、页面扩展、查询计划、HTTP 完成和解析/审核反馈分别有有界批次。批次耗尽后立即继续，不在每一批之间额外休眠。
- 选择读取小型汇总和当前候选需要的 token。终端奖励及显式策略的历史探索次数增量维护汇总，旧库仅回填一次。
- 原件缓存释放、跨节点原件保管与磁盘准入继续使用前轮 [空间与交接闭环](SOURCE_SPACE_AND_HANDOFF_2026-12-03.md)。本轮没有为选源另存一份原件或全量解析结果。

`scripts/benchmark_source_feedback.py` 可重放选择开销实验。其输入是 128 项合成候选和 10,000 条合成成本事件，输出见 [工程基准](../audit/engineering/source_feedback_benchmark_20261204.json)。这只验证固定窗口不扫描原始反馈历史，不是生产下载速度、全网召回率或 EED/日的证明。

具体耗时、代码哈希与逻辑页增量以工程基准文件为准。新增逻辑页包含事件与索引，不是磁盘占用或网络字节的通用估计。新观测记录有真实空间成本，没有把新增记录宣称为空间压缩。此实验针对无显式策略时的固定窗口；显式 LivePolicy 保留对所有可选项全局排名的契约，不能将固定窗口耗时外推到其任意长队列。

## 6. 部署

先按现有流程拉取本次提交，并在 catalog/pages/Hub 所用 Python 环境更新 source extra；保留各节点已有的其他 extra：

```bash
python -m pip install -e ".[source]"
```

新增依赖不会只靠 `git pull` 自动安装。缺少提取器时程序明确给出安装提示，不能把没有运行的 JSON-LD 提取记成成功。

未安装显式 LivePolicy 的 catalog/pages 自动使用新 fallback，不需要为启用窗口排序而安装下面的 JSON。已安装的用户策略保持其显式顺序；其特征提取可以读取新增成本与路径信号，但只有策略实际列出的特征参与排序。

如果要用本次配置替换显式策略，应在使用同一来源库的 catalog/pages/Hub 正常停止、切换版本的步骤中，对 node.json 实际指向的同一个来源库运行：

```bash
python -m creeperman.discovery_policy --db work/source-frontier.sqlite configure --policy config/discovery_policy_source_feedback.json
```

上面的数据库路径是仓库常规示例；部署应使用 node.json 的 `source_db`，不应另建一个空库。还需将 `node.json.source_pages.policy` 或服务现有 `--policy` 指向同一份新策略（若原来未设置，不必增加）。只运行 configure、却保留旧启动文件，会在重启时被旧文件覆盖。切换后一起重启共享该库的相关进程，使它们读取同一策略。

这是显式排序策略的整体替换，不是只给默认窗口加一个开关：LivePolicy 在全部 eligible 候选上排序，按配置继续比较路径、静态优先级、深度等，并保留自己的探索逻辑。其任意长队列开销不在本轮 128 项基准的证明范围内。新配置明确标记 `unvalidated_bootstrap_prior`，没有伪造 `validated_replay` 或沿用旧策略实验的哈希。

随后按现有服务单元恢复，由 catalog/page 的正常 tick 和 Hub 后台反馈逐批回放。无需删除 `source-frontier.sqlite`、queue、候选、原件缓存或权威账本，也无需为元数据重放重新下载 47 个包。

## 7. 部署后看哪些结果

应分别观察以下事实，而不以服务存活代替工作完成：

1. catalog 的 `query_planning.planned / reasons / more` 与 `metadata_projection`：是否找到具名缺口、等待哪个精准路由、是否完成旧元数据重放。
2. pages 的 `source_page_discovery.observed_scopes` 与真实 page/robots 收据：新机构页面是否真正继续到原件，而非仅登记 scope。
3. Hub 的 `last_discovery_feedback` 与 `discovery_feedback_error`：HTTP、解析、审核反馈是否独立推进；缺测量维度仍有未知计数。
4. 来源层的已消费文件与唯一 record 数、核心年 parser profile、可审核键及成本。双 flavor 文件不自动等于两个独立归档。
5. 权威结算的新 host-year、净 EED、墙钟窗口和真实 EED/日。`active_seconds` 是任务阶段时间之和，不能替代集群运行时长。

本轮不能给出生产 300,000 EED/日的达成声明。该目标仍需真实具备核心年证据、基线外差集和明确审核规则的原件支撑。未知元数据、尚未获准审核、旧原件 profile 缺失和未获访问的资料继续保留其真实状态。

审查中提到的“文档中已关闭范围是否全部装入机器收据”仍需逐个确切对象与操作范围核对；不能将自然语言结论转换成整族黑名单。历史目录 PDF 已保留为候选，OCR/通用 PDF 解析没有在本轮实现。

## 8. 验证与参考

最终测试和代码摘要见 [实施验证记录](../audit/engineering/source_discovery_validation_20261204.json)。合成 fixture 与测量结果不属于生产证据，原设计审查的工程反例另行保留，没有覆盖或修改。

元来源实现阶段的本地完整离线回归为 **1,515 passed / 16 skipped**，耗时 109.71 s。16 项跳过全部要求原生 Windows 语义；外部 Temporal 测试单独交给仓库 CI。其中真实 Hub/worker 回环集成测试补充了贯通计时断言，正常获取及三种 ACK/重启恢复场景 **4 passed**。这四项已包含在该次全量测试中，不额外累加测试总数。

首次发布 `653f438` 的 Ubuntu 与 Temporal CI 通过，Windows CI 在 1,513 项通过后暴露了一个 drain 状态失败。事件同步在 Linux 确定性复现了相同断言：handoff 前的空 claim 没有在 ACK 后失效，worker 可以沿用旧结果过早排空。后续补丁增加以下状态转换，记录见 [准入刷新验证](../audit/engineering/source_claim_freshness_validation_20261204.json)：

- 终端回执移除本地 job 后，仍有 parser 的节点重新 claim；无 parser 的节点仍能只回放收据并退出。
- 未确认的旧 pull 先按原 pull_id 完成幂等回放；旧空回复不能充作当前空队列证明，新 pull 成功前不能据此结束 drain。
- 缓存实际删除并释放空间后立即刷新准入，避免沿用释放前的 storage_wait。
- SourceQueue 在取得 SQLite writer 事务后采样准入时间；等待写锁不再提前消耗新租约，也不会漏掉等待期间刚变为可领取的任务。

后续 worker 生命周期与准入时钟回归 **48 passed / 2 skipped**，另一个真实 Hub 缓存释放与消费回归 **1 passed**。没有放宽原失败断言，也没有用历史 storage_wait 次数黏住退出原因。最终提交的 Linux、Windows 与 Temporal CI 状态在交付时另行报告。

- [R1] [extruct 官方实现](https://github.com/scrapinghub/extruct)：直接复用其 HTML 内嵌元数据提取器。
- [R2] [ACHE SeedFinder 官方文档](https://ache.readthedocs.io/en/latest/seed-finder.html)：参考观测驱动的检索入口扩展机制；本版是具名集合缺口规划，没有声称复现其完整研究系统。
- [R3] [W3C DCAT 3](https://www.w3.org/TR/vocab-dcat-3/)：区分 Dataset、DatasetSeries、Distribution、访问 URL 与下载 URL。
- [R4] [DataCite Metadata Schema 4.6 — Date](https://datacite-metadata-schema.readthedocs.io/en/4.6/properties/date/)：不同 dateType、日期范围与额外说明。
- [R5] [IIPC WARC 1.1](https://iipc.github.io/warc-specifications/specifications/warc-format/warc-1.1/)：完整 WARC 与 `application/warc-fields` 不混为一个解析格式。

代码入口：[语义](../src/creeperman/source_semantics.py)、[结构化提取](../src/creeperman/source_page_discovery.py)、[查询计划](../src/creeperman/source_query_planner.py)、[页面获取](../src/creeperman/source_pages.py)、[反馈](../src/creeperman/discovery_feedback.py)、[排序](../src/creeperman/discovery_rank.py)、[新配置](../config/discovery_policy_source_feedback.json)。
