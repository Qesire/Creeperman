# 目录发现相关性、旧队列清理与目录版次复核

**后续缺口已确认：** 本文对应的旧维护实现虽然取得 Pages 锁，实际只处理 Catalog `tasks`，没有清理 `page_tasks`；旧 Pages 的弱对象分类和历史 scope 也仍可授权请求。不能据本轮 Catalog 退休结果声称所有发现队列已经退出。后续已将 Pages 纳入同一维护入口，并修复请求授权与默认公平调度，操作须同时传当前完整 `--seeds` 和 `--page-scopes`，见 [Pages 供给根因续修](PAGES_SOURCE_SUPPLY_2026-12-05.md)。

## 1. 本轮纠正的实际遗漏

用户报告截至北京时间 2026-12-05 07:46，Azure / AWS 均运行 `783a9ce`，节点就绪，原件消费者没有领取或提交新任务。Azure 约一小时完成 676 次目录请求，新增来源候选为 0；结算新增净 EED 为 0。后续检查给出的目录待办组成如下。原始口径保存于[用户报告汇总](../audit/source_catalog_reported_20261205.json)，本轮没有登录两台云节点独立复测这些数字。

| 排队操作 | 用户报告数量 | 实际含义 |
|---|---:|---|
| DOI 注册机构查询 | 275,747 | 查询 DOI 的登记机构，再决定后续元数据路径 |
| Crossref 详情 | 1,251 | 题录、文献关系等元数据 |
| Internet Archive 详情 | 410 | 馆藏条目及文件元数据 |
| Zenodo 详情 | 91 | 记录及文件元数据 |
| 合计 | 277,499 | 目录 HTTP 操作，不是已获准消费的原件 |

上一版原件相关性门禁只改变下游 `source_jobs` 的准入，来源元数据压缩也不会改变上游 `tasks`。它们没有完成用户要求的目录旧队列清理。论文题录和参考文献仍能派生 DOI 请求；`source_locator`、来源族标签和优先级会影响调度，却没有证明返回对象的用途。用户抽查的胰腺癌章节和《Management of Dementia》与此机制一致。

在隔离 SQLite 中，旧机制的一页 20 条无关论文、每条 2 个参考 DOI，会形成 40 个 DOI 后续请求及下一搜索页，原件候选仍为 0。另一个复现说明，普通页面 footer 中已被来源分类器排除的 DOI，仍能通过另一路路由被标为 `source_locator` 并执行。新门禁修复这些入口，不把来源族名称、排名或返回 HTTP 200 当作相关性依据。

本轮只修改仓库，由用户部署；本机生产节点保持关闭。工程测试使用临时 SQLite、合成原件及本机测试 HTTP。没有领取生产任务、重复下载三份已消费 ISO、清理生产数据库或新增结算。既有累计 490 host-year / 317.1713 EED 不变。

## 2. 目录请求在发出前重新判断用途

`catalog_relevance` 为元数据请求提供统一判定；原件下载仍由独立的 `source_relevance` 判断用途及 1996—2001 范围。

| 请求来源 | 新行为 |
|---|---|
| 当前明确配置的根搜索 | 可探索，保留真实提供者限速、robots、冷却及用户预算；不追加任意总请求或分页上限 |
| 当前配置中的明确记录定位 | 可取得该对象的元数据；这不自动授权其所有原件 |
| Dataset / Collection、确切原件定位或真实分发、版本、元数据关系 | 校验保留见证与确切目标关系后，允许继续取元数据 |
| 普通论文及参考文献 DOI | 保留实际观察和关系，不自动生成可执行的无关引用图 |
| 普通页面外链、footer / 工具 / 教程 / 论文链接 | 不能仅凭 `source_locator` 标签升级为目录请求 |
| 搜索后续页 | 需要当前仍有效的查询及前页实际来源对象依据；无相关对象时暂停本次续页，保留正文与游标 |
| 旧查询的 page / cursor / retry / revisit | 重查当前查询范围和退休记录，不能靠新任务 ID 恢复旧操作 |
| DOI 登记机构或提供者重定向 | 核对相同对象或实际重定向收据，并继承原路径的当前准入；不能借透明路由洗掉来源约束 |

缺乏明确日期的目录对象可以继续补充元数据；年份未知或不相交的原件仍不能因此被下载。查询命中、源文件用途、网站年度资格分别判断。某页没有相关对象也不证明整个提供者没有有用资料，或该查询已完成全量检索。

门禁覆盖后续提案准入、手工 admit、普通文档导入路由、队列选择、异步请求启动和同步执行。任务实际发 HTTP 前再判断一次。混合响应中的关系必须绑定自己的 `record_id`，不能从同页另一条相关记录借用途。

新观察建立紧凑目标见证索引；旧见证按实际父响应迁移，避免对同一响应的每个参考 DOI 重复解析整页。状态变更及新见证会安排相应任务和依赖后继重评。明确的当前 seed 配置与本次启用的 provider 执行筛选分别处理，不能用一个 provider 子集删除其他已配置来源。

默认配置移除了已完成具体范围的 Zenodo `8408539` 及已确认晚期线索的 `dmoz-rdf-20150327` 两条常驻详情种子。两个 Archives Unleashed 衍生包查询增加目标年份内容关键词，未使用上传日期代替历史覆盖日期。其他已配置提供者仍可发现真实新对象。

## 3. 旧目录队列如何退出调度

自动升级保存旧任务的有限 rowid 高水位，以持久游标逐批评估。每次事务是一个有限工作批次；它不是采集总额度。尚未轮到的旧任务也不能绕过发请求前的门禁。仍有本地复核工作时不进入普通空闲休眠。处理完成且没有新变化时，后续轮次不扫描全部历史任务。

- 自动判定不合格的目录任务转为 `relevance_blocked`，保留原因；真实新见证可恢复。这里是发现库 `tasks`，与原件消费者的同名阻断状态分别计量。
- 操作员明确关闭的具体 `provider / action / key` 转为 `retired` 并登记操作级关闭记录。其分页、重试、重访不能换 ID 后重生；不同具体操作不受整站封禁。
- 已完成任务、原响应、观察、解析结果和结算记录不改写。`started` 及存在未结束收据的任务受到保护，维护结果报告未解决活动收据。
- 不直接删除任务行后等待初始化重建，也不将“退出可运行队列”伪装成解析成功或新增贡献。

显式维护默认只生成计划；应用前取得来源库、Catalog、Pages 的非等待维护锁，先持久化并校验**退休前队列状态备份**，然后在事务中应用。备份只含受影响任务旧状态、描述摘要、旧发现状态和退休记录，不复制正文，也不是整库备份。备份失败或其后任务状态、描述、准入发生变化，源库不应用该批变化。目标备份文件必须不存在。

此处的清理指旧无关任务退出可运行队列，并防止旧扩展路径恢复。它不宣称删除全部目录历史或缩小 SQLite 文件。合成的 277,499 行状态管理压力样本中，数据库从 87,846,912 B 增至 162,287,616 B，增加的是操作索引及退休审计。没有复制原件，亦没有自动 `VACUUM`。数据库物理压缩仍使用既有、明确备份和空间规划的维护流程；不能把自动退休当作磁盘释放测量。

## 4. 修复已有原件供给的两个接点

### Zenodo 日期对象

Zenodo 的原生 `dates` 可使用 `{start, end, type, description}`；旧适配只理解 DataCite 风格 `{date, dateType, dateInformation}`。同一条明确 Collected 1998—2000 的保留元数据因此会被误判为未知年份。

现在按实际字段适配并保留原值和定位。`Collected` / 内容覆盖与 `Issued`、`Created`、`Updated`、`Saved` 等角色分别处理；开放区间不猜测缺失端点，坏日期和矛盾字段不补值。修复只影响来源选择，不自动产生网站年度资格。

候选语义使用独立的有限迁移游标重投影已有 candidate witnesses，不重扫整张论文引用图。文件变化 feed、解析器绑定版本和旧队列复核版本一同推进，让旧阻断任务可以恢复；已完成任务描述、获取收据和结算不改写。SQLite 升级测试验证了无需新元数据 GET 即可恢复原先误阻断的任务。

官方结构依据：[Zenodo 开发者文档](https://developers.zenodo.org/)。

### PDF 原件

此前来源分类器可以保留历史网站目录 PDF 候选，但通用消费者没有 PDF 适配器。现在 `pdf` / `application/pdf` / IA `Text PDF` 等映射到 pypdf；缺依赖的 Worker 不宣告该格式能力，PDF 等完整原件到齐后再解析。

适配器读取逐页实际文本和 Link/URI 注释，保留页号、页对象、条目位置、原件 SHA/字节数及上下文。原样保留 `www` 和子域，不拼接或纠正破损 OCR，不执行脚本、附件或外链。每条引用的年份仍为未知，PDF 创建日期及书目版次不自动进入 `observed_year`。单个坏 URI 留拒绝行，不丢弃其他正确条目。

没有可提取文字或链接的页面明确报告 `pdf_page_without_extractable_text_or_links`，`ocr_performed=false`。这不声称已经完成扫描件 OCR。完整解析结果及完成回执提交后，仍执行已有原件回收协议；本地真实 Hub / Worker 测试验证 PDF 最后一份 Worker 原件副本可释放，保留结果可供复核。

实现依据：[pypdf 文本提取](https://pypdf.readthedocs.io/en/stable/user/extract-text.html)及[注释读取](https://pypdf.readthedocs.io/en/stable/user/reading-pdf-annotations.html)。

## 5. 四份 1996 年目录如何继续处理

后续已定位 Luckman 的具体遗漏：用户区间读取查明 v1.2、1996-09-23 更新，7,975 个评测 PDF 位于 `CATALOG/PUBFILES/`；ISO 原来没有 PDF 成员分发。该入口、首页合并及不重下整盘的范围恢复已在[PDF 续修](LUCKMAN_PDF_AND_PARSER_COVERAGE_2026-12-05.md)接通。下表保留发现这一证据前的待查状态；不能再把 Luckman 只作为尚未确认格式的材料。

用户提供的四项是待核查的版次线索，不是四份全新的原件供给，也不是已经合格的 1996 年主机键。

| 材料 | 当前可采取的具体步骤 | 尚未核定的边界 |
|---|---|---|
| Healthcare Internet Directory PDF | 新解析器可接住满足原件准入的现有候选；检查文字层 / 注释及页面定位 | 未读取该生产 PDF；700 多项是用户报告的馆目描述，不能计作合格主机数 |
| Que’s Mega Web Directory ISO | 从保留的 16,767 条无日期结果核对精确成员及导航条目，再按已核定版次规则重审 | 不把标题 1996 广播给全盘外链 |
| Luckman’s World Wide Web Yellow Pages ISO | 分别统计 37 条观察与 8,443 条拒绝的原因、格式、成员定位 | 拒绝条数不等于漏掉的网站数；先确认实际成员内容和格式 |
| Microsoft Bookshelf Internet Directory ISO | 先检查 415 条记录中 414 条拒绝的原因及成员格式 | 当前 0 条观察，不能通过补年份或修改审核规则凭空恢复条目 |

`source_review_status --inspect-parser` 全量顺序校验保留 JSONL 的 SHA 和字节数后，输出拒绝原因、成员格式分布、HTTP(S) a/area href 导航记录及精确 namespace / member_path。诊断样本有界，但全文件计数不截断；未展示成员的导航记录仍计入汇总。坏摘要或损坏尾行不能发布推导计数。

目录版次复核复用既有 [`dated_media_directory`](SOURCE_ISO_DATES_2026-12-03.md) 规则：绑定具体 ISO SHA、独立版次日期定位、确切成员范围与条目角色。文件系统记录时间、卷创建时间和目录版次年份分别保留。已有结果足够时重审保留 parser，不重下 ISO。

正常释放的原件不再被误报为必须重下的输入：显式检查 parser 后，只有完成 ACK、任务、manifest、保留结果及初始审核 sidecar 全部相符，诊断才标为可用已提交结果重审；缺失路径的事实仍照实显示。没有 ACK 或绑定不符时继续报告阻断。

## 6. 状态口径与部署验收

目录服务的 `work_state` 继续描述 HTTP 活动。另加 `new_source_candidates_this_tick`、`source_supply_state` 和独立候选进度时间；只有真实新增候选才能推进候选进度。普通成功响应只推进 `last_catalog_progress_utc`。旧心跳中由纯题录响应推进的时间不会被重新标成来源进度。

目录服务看不到消费者实际资格和队列租约，因此 `consumer_readiness=not_measured_by_catalog`、`needs_sources=null`。`needs_catalog_queries` 单独表示目录调度是否缺查询。实际可领取量、消费完成和净 EED 继续分别看 Hub、Worker 和结算报告。

在云节点部署时使用原来的环境、源库和状态目录。本机生产配置继续关闭。下面大写参数均替换成节点已有的实际配置和路径；不要创建另一套空库或空队列。

```sh
python -m creeperman.node_supervisor --config EXISTING_NODE_JSON stop

# 更新仓库和现有环境依赖；source extra 新增 pypdf。
python -m pip install -e '.[source,archive,parquet,media,transfer,local]'

# CURRENT_SEEDS_JSON 是实际使用的完整来源配置，不是一个 provider 子集。
python -m creeperman.source_retirement plan --db EXISTING_SOURCE_DB --seeds CURRENT_SEEDS_JSON
python -m creeperman.source_retirement apply --db EXISTING_SOURCE_DB --seeds CURRENT_SEEDS_JSON --backup NEW_QUEUE_STATE_BACKUP.sqlite

python -m creeperman.source_queue --state EXISTING_HUB_STATE --source-db EXISTING_SOURCE_DB intake
python -m creeperman.source_queue --state EXISTING_HUB_STATE --source-db EXISTING_SOURCE_DB status
python -m creeperman.node_supervisor --config EXISTING_NODE_JSON start

python -m creeperman.source_performance --source-db EXISTING_SOURCE_DB --queue-state EXISTING_HUB_STATE --window 3600
```

维护必须在实际持有发现库的控制节点执行，并停止所有写该库的旧 Catalog / Pages 进程。AWS 消费者升级同版后沿用原 Worker 状态；不要在 AWS 另造发现库。即使没有运行显式批量维护，新版本的发请求门禁和增量复核也会阻止不合格旧请求；显式维护便于一次性审阅并记录旧队列退出结果。

保留结果的三张 ISO 在其实际持有节点分别执行：

```sh
python -m creeperman.source_review_status --worker-state EXISTING_WORKER_STATE --job EXACT_JOB_ID --inspect-parser --out NEW_PRIVATE_REPORT.jsonl
```

不要加 `--summary-only`，成员明细在逐来源行。报告留在私有工作区，不提交生产条目、绝对路径或语料至公共仓库。核定了具体目录规则后，再用现有 `--rereview-only` 流程，不重新解析已提交原件。

验收应同时确认：旧无关目录操作不再发 HTTP、退休任务在重启及 retry / revisit 后不复活、真实相关元数据仍能产生原件候选、消费者有可领取任务时能完成提交、原件完成回收、逐条网站年度证据仍经明确规则审核。没有真实供给时如实报告，不能以目录积压、节点在线或解析条数代替新增净 EED。

## 7. 工程验证的适用范围

功能回归包含无关论文扩展负例、真实 Dataset / Collection 正例、旧任务退休及新证据恢复、当前配置更换、元数据见证完整性、状态备份失败回滚、已完成收据不变、Zenodo 原生日期升级、PDF Hub / Worker 提交与完成回收、保留 ISO 结果诊断。

[真实门禁重放](../scripts/benchmark_catalog_relevance.py)及[结果收据](../audit/engineering/catalog_relevance_20261205.json)使用正式准入规则：20 条无关搜索结果及 40 条引用只产生 1 次本地模拟请求，下一轮 0 请求，60 条观察保留；4,096 条旧引用任务分 17 批退出调度，父响应完整扫描 1 次，原有观察、收据、正文及账本摘要不变。该合成单父响应样本的退休处理耗时约 0.866 秒，不能据此推算多来源生产库的清理耗时。

[退休状态压力脚本](../scripts/benchmark_catalog_retirement.py)及[测量收据](../audit/engineering/catalog_retirement_scale_20261205.json)另使用 277,499 行临时数据和固定拒绝分类器，只测迁移状态管理。512 条/批、542 批约 11.82 秒、后续空闲检查 0 行，均不能当作真实策略精度、生产清理耗时、磁盘释放或 EED 产量。

全量回归还检出并修复了新增门禁的两项实际兼容问题：1,000 个 JPG 附件和 1 个 CDX 的目录批次恢复到 55 次 SELECT，原有小于 60 次的性能约束不变；元数据压缩换表前在同一事务内暂撤依赖触发器，恢复后核对定义完全一致，故意失败时旧表、收据和触发器一起回滚。压缩后真实的候选重开仍能唤醒已经完成 302 父操作的后继，不只检查迁移命令是否退出成功。

最终运行代码不变的本地完整回归为 **1,981 passed / 19 skipped**，包含固定 RSIforme 提交的跨仓测试。跳过项为 17 个原生 Windows 条件和 2 个 Temporal 测试服务器条件，已由远端对应环境继续验收。

运行实现提交为 `c17a11fcefff722d29b9f8361f7d67130c1f780a`；该提交的 [GitHub Actions 三端验收](https://github.com/Qesire/Creeperman/actions/runs/47453663927)全部成功。原生 Windows 完整套件 **1,980 passed / 12 skipped**，此前独立光盘步骤 **18 passed**；Linux 离线套件 **1,972 passed / 20 skipped**；Temporal 专项 **5 passed**。各环境的条件测试和专项步骤不同，不能将通过数相加作为独立用例数量。后续提交仅补写文档和验收记录，运行代码身份不变。代码摘要、任务编号及完整结果见[验证收据](../audit/engineering/source_catalog_validation_20261205.json)。
