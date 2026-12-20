# D140 后续实施规格：元爬虫有效性审计、领域资产迁移与持续供给

日期：2026-12-20。审计基准：`feat/d140-async-collection-20261219` @ `e8cca5bd092b09ed8f1e07a5cc1398f772c4de67`（D139 基准 3a75bff，之后 18 次提交）。本文补充 [D140 实施规格](D140_ASYNC_COLLECTION_IMPLEMENTATION.md) 与 [运行手册](D140_RUNBOOK.md)，以当前源码而非旧蓝图为基准。用户最新决定：旧待审记录量级小，退出迁移必做范围；不为它们开发转换器、重审或重新获取。旧记录可留只读归档，本文不授权删除生产数据。已结算 A、必要证据与回执仍必须保全。只改仓库，生产部署由用户实施。

## 1. 先回答问题：旧元爬虫究竟是否有效？

**有明确的来源发现和生产供给能力；没有足够证据证明可持续产生大规模净 EED。** 不应全部废弃，也不应未经验证地重新启动旧系统。

| 实证 | 观测 | 能成立的结论 |
| --- | --- | --- |
| [12-03 生产报告](../../audit/source_supply_reported_20261203.json) | 一小时 1,650 Catalog 请求、1,648 个解析响应、47,183 条观察、0 新来源 | 泛搜索大量消耗在文献/元数据；不是原件供给 |
| [12-05 生产报告](../../audit/source_catalog_reported_20261205.json) | 676 次请求、0 新候选、0 净 EED；后续目录积压 277,499，含 275,747 DOI 注册方查询和 1,251 Crossref 详情 | DOI 递归扩展曾严重污染工作库存；历史快照，不代表修复后的当前状态 |
| [12-06 真实元数据隔离重放](../../audit/engineering/researched_inventory_chain_20261206.json) | 具名版次与 IA 文件关系产生 Dokan 01、CoolPage 14、Komputer Internet CD 三个可领取 ISO；重复投影为 0；67 个系列版次中 47 个在目标期 | 精确版次/分发文件关联有效；47 不是 47 个已确认原件；三次不是生产领取，原件下载为 0，EED 未计算 |
| [12-06 断供历史](../CURRENT_EVIDENCE_AND_DECISIONS.md) | 115 检索计划耗尽；14 文件缺时期依据 | 配方耗尽、原件未准入和全历史来源耗尽是不同状态 |
| [12-09 实际生产](../AGENT_CATALOG_PRODUCTION_2026-12-09.md) | 一份保留馆藏页的 9 条见证驱动 23 个自动操作，封存 21 个，21 次查询/18,687 B；Internet Cyber Guide 第 2 期自动进入原件阶段并被 AWS 领取；真实 DiscMaster 规则采用 | **见证驱动的自主扩展、元数据→原件供给路径已在生产起作用**。不是纯人工清单 |
| 同日第 3 期精确试验 | 1 次详情请求定位 205,613,056 B ISO；实际检查 24,772,608 B、372 次 Range、81 连续区间；未取得可用时期见证，净增为 0 | 元爬虫正确定位历史原件不能保证原件可提供网站年度键；应将检查成本和缺口反馈回发现 |
| [12-19 D140 工程记录](../../audit/engineering/d140_pipeline_20261219.json) | 合成 CDXJ、loopback、故障注入与三 Worker 两轮调度 | D140 交付、选择和反馈机制有工程证据，不是实际在线元爬虫的净收益证明 |

以上不同时点和不同口径不可相加。12-03、12-05 是保存的用户生产报告；12-06 是实际公开元数据隔离重放；12-09 是仓库记录的现场生产验收。未读取当前生产数据库，不能断言旧元爬虫现已停滞或所有来源已穷尽。历史累计 490/317.1713 及其他账本快照不能全部归因给元爬虫。已知成功来源（同期目录、原生索引、光盘等）证明业务取证路径存在，自动发现的端到端新增贡献仍需单独归因。

决策：迁移最有价值的**见证驱动发现与准入**、原生馆藏枚举、精确版次关联、来源语义和失败知识。后续用户累计归因已证明通用与期刊自主补源规模，详见 §1.1–1.3；优先保留两条实际自主机制并验证选源质量，而非重新开发供给引擎。

### 1.1 12 月 20 日上午：用户核验的跨节点累计来源归因（最新生产证据）

用户随后报告已检查本地历史对话、子 Agent 交付、Windows 生产账本、Azure 期刊登记库、AWS 生产记录及 GCP 来源数据库。以下采用用户提供的核验汇总，未独立读取其本机 MD/JSON 原件或生产数据库。此次新证据覆盖前面各短窗口的局限：**自主来源供给已在大规模实际生产中成立，接下来首先验证迁移等价并改善选源质量，而非重新证明元爬虫是否能补货。** 仍未得到按发现方式归因的已裁决净 EED。

#### 通用来源（按去重来源父任务）

| 发现方式 | 来源 | 已解析 |
| --- | ---: | ---: |
| 自动检索、非显式种子 | 14,326 | 1,923 |
| 自动与显式种子共同命中 | 1 | 1 |
| 直接种子、未见自动命中 | 2 | 1 |
| 外部导入 | 2 | 1 |
| 无法追溯 | 1 | 0 |
| 合计 | 14,332 | 1,926 |

自动发现有证据的父任务为 14,327 / 14,332 = 99.9651%（99.97%），其中已解析 1,924 / 1,926 = 99.90%。自动发现不等于已解析、更不等于审核合格。现行 GCP 生产配置据用户核查包含 22 个预设检索式、3 个直接馆藏条目、32 项研究资产、41 项操作；这些与公开仓库默认 17 个 seed 的口径不同。自动发现可来自 Agent 设计的种子、查询与规则，执行归因不等于知识创造归因。

#### 期刊与 OCR（去重版次，三端已核对）

| 供给方式 | 成功版次 | 占比 |
| --- | ---: | ---: |
| D61/D64 自主检索补源 | 299,182 | 77.91% |
| 固定主题运行时自动检索 | 8,034 | 2.09% |
| Agent 组织发布的预制清单 | 76,818 | 20.00% |
| 合计 | 384,034 | 100% |

自动供给合计 307,216 份；Agent 清单中 26,297 份可追溯至四批子 Agent 交付，其余不能一律认定人工逐条筛选。本机 12-14 23:21 切换前为自主 0、Agent 清单 40,027、固定主题 8,033；切换后累计为自主 244,911、Agent 清单 16,360、固定主题 1。12-18 至审计时点本机成功 85,155 份，全部自主补源。这些本机阶段数字是全车队累计的子范围，不额外加到 384,034 上。5,074 个系列中仅自动 2,741、仅 Agent 1,145、共同 1,188；自动总覆盖 3,929 个系列（77.43%），Agent 总覆盖 2,333（45.98%），两者重叠，比例不能相加。

| 观察指标 | 自动检索 | Agent 清单 |
| --- | ---: | ---: |
| 成功处理版次 | 307,216 | 76,818 |
| 至少一条观察记录的版次 | 130,282 | 54,448 |
| 非空率 | 42.4073% | 70.8792% |

差值为 28.47 个百分点，比例约 1.671。若仅作算术情景，自动处理量不变而非空率达到 Agent 清单历史均值，非空版次约增加 87,470；这不是可实现增益预测，也不是 EED。不同系列、年代、材料类型、选择顺序、节点、解析版本、成本、历史 A 和查询目的可能造成选择偏差；目前不能证明同样输入下 Agent 策略的因果增益，更不能按非空率过滤全部低产来源。

**优先级更新：** 自主补给功能属于必须保留的成熟生产资产，不能用新写的简单目录扫描或手工封存清单替代。高价值 Agent 策略应成为自动选源的研究输入，同时保留自动发现的覆盖广度（2,741 个自动独有系列）和 Agent 独有的 1,145 个系列。优化目标从“更多任务”改为“单位真实成本的合格 B 外键与净 EED”。

### 1.2 D61/D64 期刊自主补源的独立迁移边界

不能用通用 Catalog 的 `source_watch` 代替期刊链的自主供给。审计提交公开 [periodical_fleet.py](../../scripts/d139/fleet/release139/periodical_fleet.py) 的 `append61()` 从 `autosupply61/queue.sqlite3` 的 editions 表读取 `seq,id,series,query_sha256,doc_index`，用追加前缀摘要绑定已有分配；`plans()` 将其并入固定清单，`check61()` 核对已分配版次的前缀。它证明期刊自动供给的消费入口确实存在；[queue104 固定版](../../scripts/d139/fleet/release139/queue104-25aaf1648566c5e7.py) 还保存了期刊系列排序及专用传输。公开分支未单独发现完整 D61/D64 自主查询生成器源码。不能根据 append61 反推出搜索生成、分页或选源策略。下一步从部署侧已经运行的固定版本取得实际生成器、配置、依赖、查询/版次回执及子 Agent 清单的生成记录，核对文件摘要、接口和行为后，将可公开的领域代码纳入 Git；私有来源数据和凭据留部署侧。缺件先明确报告，不另造近似生成器冒充原实现。

迁移应保留两条成熟的发现生产器：
- 通用 Catalog/Pages：实际搜索配方、见证和元数据投影，输出获准原件描述。
- D61/D64 期刊：原生系列/版次枚举、实际检索式、分页/cursor、筛选、去重与自动追加，输出带 catalogue witness 的版次/OCR 任务。

两者共用现有 D140 Supply、Frontier、预算、Worker/Outbox、Inbox 和结算；不迁移 fleet56 注册调度器、旧节点身份和独立发送状态机。保留 D61 的版次/系列/原始查询摘要与定位语义，而不是要求搬运它的整个数据库。先以原始输入重放验证旧生成器与迁移后的版次集合、定位、完成范围一致，再以新系列验证自主检索；以当前已知生产路径为优先试点，避免只验证 CDXJ 或人工清单后就退役旧期刊补源。

### 1.3 自动选源质量改进实验（替代新的供给引擎建设）

用用户归因报告作为分层索引而非训练真值。优先提取 Agent 清单实际使用的查询表达式、馆藏/系列选择、题名/年代/语言/载体、原件可得性、去重条件、生成脚本与排序依据；区分发现操作、执行方式与内容筛选。与 D61/D64 当前自主规则进行同输入比较。没有保留历史选择信息时，标为未知，不从成功版次逆向编造策略。

1. 先将现存统计按系列、目标年代、材料格式、解析器版本、供给方式和时间窗口分层。共同覆盖的 1,188 个系列是优先可比群组，但须进一步核对不同版次、成本、年代和处理时点，不能仅以同系列宣称匹配；独有系列分别评估发现广度。旧待审不迁移，仅使用已有汇总、可保留查询/版次级结果和新试点数据。
2. 对完整新生产样本计算提取、实际日期语义、资格、B 外、A 外、净 EED 和获取/审核成本。非空只作早期反馈；空页可能是合法零结果，非空亦可能是未定年或全部重复。
3. 在保留的历史决策/真实标签上冻结基线，形成少量可解释的查询/系列规则候选；可复用旧 parser_factory、D140 policy 与 Agent 工作单，但不用新建优化器。训练和独立 holdout 按系列/时间/原件摘要隔离，避免同系列相邻版次跨训练/留出造成泄漏。单独核对 Agent 清单优质部分究竟来自查询、材料类型、预过滤还是解析差异。
4. 在线 Canary 在合法相同成本预算内，以预先登记的互不重叠未消费版次/系列比较：D61/D64 incumbent、Agent 策略确定性编译候选、当前混合策略。保存选择前特征和实际请求/字节/活跃秒、资格和 B/A 版本。未取得充分成熟样本时不宣称策略胜出；以固定 B 外独特合格键及最新 A 下实际边际 EED/成本评估，防止重复来源的先到先得归因歪曲结论。
5. 通过独立 QA 后增量采用获胜查询和筛选规则，保留有限探索和自动独有系列的覆盖，定期生成可解释的来源收益摘要；不依据一个短窗口或非空率永久封闭来源族。避免自动以基线或内容质量标签替代正式资格判定。

## 2. 代码审计：旧元爬虫已经具有哪些实质性能力？

以下路径以当前审计提交的 `src/creeperman/` 为根。旧领域代码已经存在于 D140 分支，迁移优先复用函数和契约，不复制整套旧版本。

| 层 | 现有实现及调用点 | 判断与边界 |
| --- | --- | --- |
| 启动与持续发现 | [source_watch.py](../../src/creeperman/source_watch.py) `run_watch()` 加载研究资产、安装配置、建立 CatalogDispatcher；`tick()` 执行 harvest、文档投影、inventory、plan_pending、relevance retirement、refill、重试/重访 | 真实热路径已调用动态规划，不是仅有未接线的设计 |
| 查询配方 | [source_supply_planner.py](../../src/creeperman/source_supply_planner.py) `propose()`、`refill()`、`_questions()`、`_basis_allowed()`、`authority()` | 支持 goal-partition、directory-series、witnessed-holdings、collection-inventory、witnessed-edition、alternate、显式 bulk-inventory；按真实见证和操作身份去重 |
| 搜索边界 | [默认 seeds](../../config/source_frontier_seeds.json) 17 条；planner 动态检索 provider 为 IA/DataCite/Zenodo，受已启用配置约束 | 原始六个 family 中多个共用 Crossref；family 不是独立网络来源。当前默认与生产私有配置可能不同 |
| 缺口驱动 | [source_query_planner.py](../../src/creeperman/source_query_planner.py) `plan_pending()`、`current_gap()`、`_wake_coverage_parents()` | 已观察馆目和文件的真实缺口可触发精确详情/标题查找，而非要求人工从头加 URL |
| 真实响应解释 | [source_frontier.py](../../src/creeperman/source_frontier.py) `parsed()`、`continuation()`、`Frontier`；`source_document_metadata.py`、`source_inventory.py` | 保存原响应、字段角色、页码/cursor、原件身份和关系；馆目不是年度证据 |
| 页面扩展 | [source_pages.py](../../src/creeperman/source_pages.py) `source_scope()`、`watch_tick()`；`source_page_discovery.py` 结构化数据/导航/明确持有条目；`source_routing.drain_pages()` | 六个默认窄 scope，但存在经已观察候选生成的受限精确 URL scope；不应误称固定六站，也不是任意全网探索 |
| 历史研究 | `source_research_assets.py` 的 `install()`、`historical_operation_disposition()`；`historical_source_assets.json` | 已有明确关闭/部分范围、实际研究资产及原件关系。优先保留这些知识 |
| 消费反馈发现 | [source_link_handoff.py](../../src/creeperman/source_link_handoff.py) `SourceLinkHandoff.consume()` 与有界 staging/publish | 保留真实来源线索；按原解析结果、行身份与出处发布候选。不能把所有网页外链当来源 |
| 准入 | [source_intake.py](../../src/creeperman/source_intake.py) `candidate_admission()`、`change_batch()`、`pending_sources()`；`source_relevance.evaluate()` | 复核当前全部见证、文件和时间主体；具可信历史原件但时期未知时可给 `action=inspect`；格式缺口保留 |
| 自适应排序 | `source_supply_planner._settled_signal()`、`_catalog_signal()`、`_choose()`、`_ranked_choice()`；`discovery_feedback` / `discovery_rank` 及 [旧学习文档](../SOURCE_ONLINE_LEARNING_2026-12-04.md) | 有限窗口、已封存目录成本、来源族年度结算、探索；旧路径学习还使用中间证据标签。生产模型开启状态/真实长期提升未知 |

重要纠正：12-06 曾引入独立 `source_scope_probe`，但当前 `source_watch.run_watch()` 明确调用 `retire_automatic()`，把原件内部检查交回旧消费者的预算/原生解析器，以免探查阶段耗尽前缀预算后阻断正常消费。因此迁移时不要重新开启旧独立探针服务；需要把这个原生 inspect 能力带到 D140 执行端。

## 3. 旧元爬虫为何仍不足以作为高收益引擎？

### 3.1 搜索空间有限，存在结构性断供

`source_supply_planner.refill()` 在没有可生成操作时显式返回 `search_recipes_exhausted`、`exhausted_scope=configured_search_recipes`、`all_source_inventory_exhausted=False`。此语义正确，说明程序知道自己的搜索边界；它不等于自动找到新保管方。配方依赖已存在种子、馆藏与见证，没有证明可持续扩充全新高价值源。

- 有效扩展：基于已知馆藏目录的同条目题名/时期/定位，找精确馆目，再枚举真实版次与分发文件。
- 低收益扩展：无限 DOI 参考文献、无关论文、因来源族标签就认定相关、重复查询已穷尽范围。
- 定期重访：只对有版本变更或实际新增入藏可能的清单有意义；不能重放旧完整结果制造活动。
- 缺配方时：生成具体来源研究工作单，要求新的保管方/集合/入口及事实依据，保留可执行来源缺口，而非自动扩大不相关 scope。

### 3.2 主题相关性不等于历史有效性与新颖性

日期出现、材料出版、载体版次、记录实际捕获和网站年度属于不同事实。原件定位成功只表示可尝试获取。元数据通常无法决定逐记录时间资格和 B/A 命中；必须以预算内实物样本闭合不确定性。

固定基线 B 下，来源价值为已裁决集合 Q 的实际权重差集：

`V = sum(w(k) for k in Q - (B union A))`

若已知内容很相关但完整差集为零，应降低该具体范围的生产优先级；同源其他版次/未处理成员仍需独立判断。LAW WebBase 完整节点零增、DMOZ 2000 KT/2001 主目录 99/1 键差异均说明，版次与真实覆盖比总体材料体积更有区分力。内容质量、默认页、共享模板等按基线同口径只用于诊断，不新增资格限制。

### 3.3 旧发现排序有真实反馈，但仍偏代理目标

`_catalog_signal()` 只纳入完整封存操作及可关联的 Catalog 成本、sources_discovered。代码中的 request + MiB + active-second 等权调度单位是启发式，不是实际货币成本或 EED/s。目录发现计数也可能包含未准入候选。`_settled_signal()` 按 family/year 汇总非历史结算，不能直接归因某次标题查询或某个分发文件；12-09 文档明确原件检查成本尚未归入这一排序。旧学习器中 unknown 和失败不是负例，这是应保留的正确语义。

D140 的学习器在消费层按完整成熟原件统计净收益、真实成本，排除混合 acquisition、晚报、未审核等；没有将这些结果连接回旧 discovery 图与 operation 收据。两个层次不是同一个算法：元爬虫选择**发现操作**，D140 选择**已准入消费任务**。先接事实回流，再决定旧排序是否值得保留；不把两份评分混为同一 EED 或建设新的在线优化器。

## 4. 当前 D140 的关键缺陷（已核源码）

| 位置 | 实际行为 | 必要改动 |
| --- | --- | --- |
| `d140/supply.py:Supply` | 只从受控封存 JSONL 补库存；兼容节点过滤为 cdxj；exhausted 后无新发现来源 | 接既有 discovery→增量 feed；按实际能力扩展 |
| `d140/protocol.py:admitted/validate_task` | 只允许 consume、cdxj；提前要求长度、SHA-256、当前 parser_version | 分离获取身份、实际内容绑定；支持可信 inspect 与其他格式 |
| `d140/acquire.py` | 已知大小 HTTPS 完整下载；没有旧多格式 Range/未知长度执行路径 | 复用旧原件校验、顺序流与本地预算 Range |
| `d140/worker.py:_Batches.parse`、`evidence.py` | 一物理行一记录；覆盖差等于 record_count；证据逐行重解析 CDXJ | 输入覆盖与输出证据分离；支持 source_link 和零观察完成 |
| `d140/local.py:_parser` | 证据包是本地已验证输入；代码承认仅绑定整原件摘要的规则无法匹配包 | 显式保留原件、解析结果和传输包三种身份；不能假造原件已在本机 |
| `d140/dispatch.py` | 当前解析版本且最高显式优先级窗口 | 分格式版本能力；探索配额跨优先级需实测，避免 P3 饥饿 |
| `d140/learning.py` | 整件 EOF、成熟反馈后学习；没有旧 discovery 操作归因 | 以可独立归因的实际原生执行单元学习，优先保留原模型和反馈约束 |
| `d140/agent.py` | 已有工作单和固定对照；未接完整旧规则工厂 | 路由至已有 Parser Factory/RSI/目录合同，而非新 Agent 框架 |
| 旧版本兼容 | 验证任务要求当前 parser_version，接收端也调用验证 | 历史证据读取与新任务可执行性分离；新增版本不得堵住旧 Outbox |
| 生产验收 | 现有合成/loopback 测试，不足以证明实际新来源供给与收益 | 单条真实链路端到端试验，Windows 离线及真实成本验收 |

这意味着元爬虫本身即使找到原件，目前仍有三处接合障碍：**没有封存清单输出连接、原件事前不具 SHA-256、原件格式/inspect 不支持**。不要把这些归因于元爬虫搜索精度，也不要只给 Supply 增加水位。

## 5. 迁移与废弃清单（按最新用户决定）

### 5.1 迁移必要资产，而非旧待审核工作量

| 保留/迁移 | 方式 |
| --- | --- |
| 已正式结算 A、必要证据、模型/规则身份、结算回执 | 沿 D140 history.freeze / 一致快照与单写者切换；不得丢失已确认贡献 |
| 已证实完成或关闭的精确范围 | 保留原件/版次/操作范围/解析身份、完成事实、负结果及原因；不误封未读成员 |
| 已消耗请求及现行提供方冷却 | 保留必要成本摘要、未决请求和策略状态，保证旧新网络使用不冲突 |
| 可复用的研究知识 | 使用已随仓库保存的 research specs、种子、scope、馆藏见证、真实响应关系与独立 QA 规则；按选中的生产路线提取最小证据 |
| 有价值的未尝试来源描述 | 只迁移确切可执行或可 inspect 的新来源；不要求扫完整旧队列 |
| 旧待审 parser、sidecar、2,639 份历史缺证记录 | **不纳入迁移验收，不为此编写适配器，不重审或补采**；保留历史快照/记录是否归档由用户决定 |
| 旧运行数据库及未交付数据 | 迁移前按现有运行手册停写/安全快照，保全必要权威资产和未决成本；不搬运全部表结构 |

用户允许舍弃旧待审结果，不等于允许舍弃已结算贡献或未决授权、删除旧库。旧未结算记录的获取覆盖必须保持事实状态；如果没有充分证据，不能将舍弃记录当作已完成年度取证。只在未来有明确新收益依据时独立选择新操作，不为追赶旧积压重放。

### 5.2 复用与适配

- 发现侧：`source_watch`、`source_frontier`、`source_pages`、`source_page_discovery`、`source_document_metadata`、`source_inventory`、`source_query_planner`、`source_supply_planner`、`source_research_assets`、`source_intake`。保留馆目、见证、query/cursor、精确 scope 与相关性判断；去掉向旧 SourceQueue 投递消费任务的耦合。
- 原件身份：`source_identity.acquisition_identity()`、`source_input_validation`、`source_scope_probe` 中可复用纯逻辑、`source_native_trial.inspect()`。保留 MD5/SHA1/SHA256 各自语义与强 ETag/对象版本，不把弱身份当完整内容摘要。
- 解析侧：`source_formats`、`source_execution.parse_to_file()/parse_stream_to_file()/parser_capabilities()`、`sources`、`source_text`、`source_csv`、`source_pdf`、`source_media`、`source_packages`、`source_hfs`、`source_help`、`media_help`、`source_installshield`；这些本身已有不依赖 B/A 的领域能力。
- 获取侧：`source_stream_parser`、`source_stream_transport`（GrowingOriginal、Windows 发布）、`source_stream_worker` 的顺序读取机制；`source_inspection_worker` 中的 Range 和本地工作区控制，接 D140 授权而非逐请求 Hub RPC。
- 审核侧：`source_member_evidence`、`source_directory_rules`、`source_review_specs/`、`source_review`、`source_evidence_workplan`、`source_evidence_routing`、`source_capture_evidence`、`baseline_index`、`parquet_difference`、`source_settlement`。用于**新证据**的处理，非旧待审迁移。
- 期刊：`scripts/d139/fleet/release139/` 下固定版本解析、期次清单、OCR 获取和校验、召回核对等；实际私有计划/依赖须核对。提取领域函数、改用共同预算和 Outbox；不迁移独立登记库结构。
- Agent：已有 `parser_factory/`、`source_directory_rules`、固定 RSIforme 研究接口、D140 agent-plan/policy/benchmark。有限 DSL 优先，独立 QA 与明确采用，保留原规则范围。

正式退役：旧 source_hub/SourceQueue 在线消费所有权、旧 optical_hub/leases、Azure 转发、SY2 单例桥接、AWS 通知恢复旁路、期刊独立登记/发送状态机、角色 diff。历史代码和回执作为只读对照保留。GCP 继续只承载轻量 D140 Frontier；旧发现库保存来源图与研究事实，不成为第二个业务租约或结算权威。

## 6. 最小改造：打通一条真实见证驱动来源线

```mermaid
flowchart TD
    S["已知真实馆藏页 / 精确来源研究"] --> D["复用 Catalog / Pages / source_watch"]
    D --> W["原生题名、版次、文件见证"]
    W --> I["candidate_admission: consume / inspect / defer"]
    I --> F["增量封存来源清单 + 见证绑定"]
    F --> G["D140 Supply / GCP Frontier"]
    G --> C["云端统一 Worker + 旧解析核心"]
    C --> O["证据包 + 覆盖收据 + 来源线索"]
    O --> P["Windows 审核 / B/A / EED"]
    P --> R["封存收益与诊断反馈"]
    R --> D
    O -->|小量有出处的 source_link| D
```

### 6.1 第一阶段只运行一个实际发现拥有者

在 Azure/AWS 1/SY2 中根据实际 RAM、CPU、磁盘和网络测试选择一个有余量的采集节点；Windows 离线仍可发现，GCP 不运行旧大型发现库和扫描。Azure 仅 1 GiB，若与 Outbox 和备份竞争则改用其他节点，不能事先宣称适合重型目录扫描。发现拥有者可运行旧目录/页面的确定性解析和元数据状态，但网络请求必须与 D140 使用同一合法 provider 预算。

最小实施可先为目录发现和原件获取划分明确的不重叠授权、共享冷却/服务级停止状态，由同一拥有者统筹；若 provider 无法安全划分，采用该 provider 单一执行者。长期可将已批准的 Catalog/Page 操作作为 D140 DISCOVER 类任务，复用同一四接口。禁止启动两套可各自满额访问同一服务的调度器。请求、重试、robots 与 Range 都计实际成本，失联预算不当零，遵守访问政策；不利用多出口绕限流。

### 6.2 来源输出桥接

1. 以 `source_intake.change_batch()` 的 generation/after 读取增量，复用 `candidate_admission()` 核对真实全部见证、来源/时间角色与当前决定；候选发生变化再评估。不要轮询全库。
2. `consume` 转为获准获取任务；`inspect` 转为有明确用途、受限预算的检查任务；`defer` 保存原因和实际可恢复条件，不进入消耗队列。未绑定格式或目录主体不能伪造。
3. 源描述绑定 candidate_id/document_id、原响应摘要、来源定位、父 operation、原件获取身份、允许的 scope/format/provider、已知长度与校验器。用既有 schema/seal 生成 JSONL+receipt，先写清单再发布回执，提交游标与输出身份关联，重启可重放。
4. Supply 使用统一准入，不绕过目前 `supply.prepare()` 对 discovery snapshot 的校验。首个试点可采用同一小型一致性发现快照/经校验的对应原始见证；生产不能每次将全量来源库搬到 GCP standard 盘。若需要最小见证包，复用同一校验逻辑在小范围验证见证及来源关系，明确验证者与信任边界，保留原始事实、摘要和可复核 locator；摘要不能单独证明提交人身份。
5. 以 acquisition_id + source/provenance + operation/scope + parser version 进行获取与覆盖去重；同一对象出现不同证据关系不丢见证，同一镜像/版本不反复下载。已封存 feed 继续沿用 D140 Supply 的低高水位、分页和持久游标。新候选不直接跳过准入变成任意 URL 网络任务。

旧研究资产可作为初始库存；不导出全部旧 pending。优先验证 12-09 已经证明有效的具名馆藏—版次—文件链路，并挑选真实未消费对象。历史同样本只用于对照，不重新记账。

### 6.3 使新发现对象真正可执行

旧 `source_identity.acquisition_identity(url,size,checksums,qualifiers)` 区分版本/获取身份，D140 继续以真实 SHA-256 校验已完成内容。对于未下载新文件，保留已知长度、MD5/ETag 等，允许未知字段，给定真实请求/读取/输出/工作区上限；禁止把 acquisition_id 当完整 SHA-256。任务/租约身份保持稳定，后续增加实际内容绑定。完整获取验证所有已声明校验器、长度、输入类型和真实 SHA-256 后再发布。部分 Range 绑定实际表示验证器、读取覆盖/成员、摘要与证据；不能声称验证了未读取整件。

优先接 TXT/现成 OCR、HTML、CSV/JSON 和 CDX 小对象。解析调用已有 `source_execution`，保留 observation、source_link、rejection 与独立 coverage；零观察也能报告真实完成。保留原件身份、解析结果身份、传输包摘要三个独立事实。先实现小对象正确性，再对已证实价值的大型 PDF/ISO/HFS 恢复旧顺序流、原生 inspect/Range。缺时期的相关原件使用旧 `source_relevance` 规定的 inspect 语义：预算内实际读取内容，得到真实依据后再推进，不要求在读取前已有网站年度证据。范围未查明仍保留 unresolved，而非整个来源永久否定。

### 6.4 来源线索回流

source_link 必须具有来源页、原件/记录定位和真实链接关系，遵循已有 SourceLinkHandoff 分类与分批发布。先保留在证据包中，Windows 在线后按已绑定新批次导入；对于必须 Windows 离线也能及时推进的已准入目录导航，由发现拥有者直接处理原生导航/分页，或用同一封存 feed 传回小量有出处的来源线索。无需立即增加 report_batch(new_tasks) 或新任务服务；若后来发现分布式扩展确有收益，可在现有 report 契约中传受约束的候选描述，仍通过共同准入，不自动访问所有外链。

## 7. 怎样判定元爬虫真的起作用？（先验收，后扩展）

将发现操作、来源对象、获取尝试、解析范围、证据和结算通过稳定 lineage 关联：

`operation_id -> candidate_id + witness -> acquisition_id -> task_id + attempt_id -> batch_id -> review/settlement receipt`

记录一次实际动作的 provider、范围、原响应身份、请求、网络字节、活跃秒、输入范围及结果。阶段计数不可互换。

| 指标 | 分母/含义 |
| --- | --- |
| 目录响应率 | 有效响应 / 实际目录请求 |
| 原件定位效率 | 新且具体的独立原件身份 / 目录请求 |
| 可执行供给率 | 通过 consume 或 inspect 的新范围 / 实际发现原件 |
| 实际取得/解析率 | 具有对应获取与覆盖收据的任务 / 获准任务 |
| 年份证据密度 | 已定年或可审核键 / 读取 GiB 或有效范围 |
| 来源独立性 | 已审核 B 外键与权重（按固定 B 统计） |
| 竞赛收益 | 最新 A 外净 EED / 全链物理请求、网络 GiB、活跃秒及日历日 |
| 供给持续性 | 每节点真正可领工作、等待原因、离线窗口完成量、Outbox 压力 |

明确未定年/未知、未成熟审核、真实完整零结果与已排除历史范围。每个正式键只在权威结算记一次；可为发现路径归因同一事实，但不能把祖先操作或不同来源的边际贡献累加为额外 EED。旧学习和 D140 learning 的真实收益归属保持独立。第一版只记录必要字段、按试点导出关联清单，不先建全量图分析服务。

### 7.1 最有区分力的对照试验

按许可与相同预算运行三类操作，选取相互独立、实际未消费的范围，预先登记 scope，避免人为选择赢家：

| 路线 | 操作 | 要验证的假设 |
| --- | --- | --- |
| A：见证驱动 | 有原生历史时期/题名的馆藏→精确详情→版次/分发文件 | 12-09 的定位能力能否重复产生可执行且有价值来源 |
| B：已知馆藏枚举 | 真实馆藏的非重叠版次、目录分页/增量窗口 | 原件供给能否扩张且不重复读已完成范围 |
| C：有限未知探索 | 少量新的保管方/集合、明确历史材料目的的查询 | 能否突破已知库存并发现新的高独立性来源 |

以同一 provider 的实际合法请求/字节上限及可用时间做比较，预先定义每路成本限制和实际抽样范围，不用 50 MB 等示例强作所有来源的固定预算。保留合法访问阻塞、不完整范围及无收益的真实结果。小型源可完整消费，大型源按原生单位做代表性有限试验。当前没有匹配生产样本，不宣称某路的概率或收益倍率。

验收应当有两种：
- **工程门槛：** 实际见证能自动成为获准任务、由 Worker 获取/解析/交付，Windows 离线期间仍有新供给；来源 identity/range 重放不会增加任务；提供方冷却持续生效；无新旧协调旁路；小对象新旧正确证据一致。
- **收益门槛：** 对真实未消费范围，报告净 EED、目录到原件的转化、原件检查成本和 B/A/年份缺口。至少找到可重复的正收益路径才扩大相同操作；如果净增为零，需定位哪一层归零，并据此切换到实际独立的新来源。不得把历史重放、合成或定位成功报成正收益。

无来源可领时，报告 `sources_exhausted` 或具体 scope exhausted，附最后有效供给与下一步可执行事实；不能因节点空闲就扩大 DOI/无关网页。

## 8. Agent 和收益闭环：只接必要事实

保留 D140 `feedback`、`learn`、`agent-plan`、`propose-policy/evaluate-policy/adopt-policy/rollback-policy`。优先把新批次反馈按 operation_id、原件和来源族回传给发现拥有者，区分取得、原生时期、资格、B 外、净 EED、失败/成本；不能用旧 settlement 的零请求代理成本。旧 discovery 排序先用已验证见证和有限探索，只有有独立成熟样本再启用收益排序；与 D140 消费排序各负责一层，不增加第三个优化器。

Agent 的新增工作单围绕：
- 已配置配方/库存耗尽：提出可核对的新来源入口和具体未消费操作；优先保管方的原生枚举，反对泛 DOI 扩展。
- 真实提取缺口：复用 parser_factory 的有限 HTML/文本 DSL、RE2、训练与独立留出；样本需最小可复现上下文，非固定前 20 KB。
- 新证据缺口：使用 source_directory_rules 和既有证据合同；不重开已舍弃的旧待审。
- 低收益或高重复读取：用实际 EED/成本和固定对照；不将未知当失败，不按一个低于 1% 的样本永久封禁整个来源族。
- 策略或规则采用：独立 QA 后生成可审计版本；来源试采收益决定放量，正确性/性能修复不必强制正 EED。

Agent 不进入生产热路径。规则可声明式采用，任意 Python 代码仅在已有 DSL 无法表达时进入常规开发分支和冻结回归。不要在 Worker 内自动执行 Agent 命令或任意 git pull。区分 release/parser/evidence schema/review rule/policy 版本；先验证历史证据可读，排空旧版本在途或保留旧验证器，再采用固定提交，避免 Windows 离线后旧 Outbox 无法验证。

## 9. 实施队列（以端到端切片替代宏大重构）

| 阶段 | 交付 | 通过条件 |
| --- | --- | --- |
| P0-A：双链自主发现等价迁移 | 复用 source_watch/supply planner；优先取得部署侧实际 D61/D64 生成器并对照 Agent 查询资产，固定初始 scope 和历史排除 | 重放可再现两条链的具体原件/版次、原生见证及自动补给；历史范围不重派；报告真实成本 |
| P0-B：接通小对象生产 | 现有 discovery→封存 feed→Supply；新对象 acquisition/content 身份分离，TXT/HTML/现成 OCR 首个实际适配器及旧 CDXJ 兼容 | 一个真实未消费来源完成全部采集与本机审核；已验证历史样本新旧逐项对照；无先下载才能排任务的循环 |
| P0-C：质量对照与生产试验 | 一个在线发现拥有者、三 Worker 现有 Frontier；预算/cooldown 隔离；Windows 关机/恢复；按 §1.3 的期刊策略对照及 §7.1 的通用来源试验 | 自主供给保持；真实净 EED、资格、零收益原因及全链成本可对齐，质量改进有独立对照 |
| P0-D：保留成功路径、恢复必要格式 | 按实际原件价值逐个接 CDX/WARC/PDF/ISO 等，恢复原生 inspect/Range、source_link | 同输入证据正确覆盖，资源峰值有界；不恢复逐请求中心 RPC |
| P1：Agent 与发现反馈 | 复用旧规则工厂和 D140 工作单，接已绑定新来源/新证据反馈 | 至少一个真实来源或解析缺口通过工作单、独立 QA、采用、生产试验闭环 |
| 切换 | 导入最终 A 与必要权威资产、精确历史范围、成本/冷却；旧写者停机；按运行手册退役旧服务 | 唯一权威、可恢复备份、没有重复计分、无旧旁路。旧待审记录不阻塞切换 |

不要求先完成所有格式、全面迁移旧库、扩建 Agent 或在线 LP 才开始生产。P0-A/B/C 是优先路径；其他格式只围绕真实可获益来源增量接入。

## 10. 关键回归与操作验收

复用旧 `test_source_supply_planner.py`、`test_source_query_planner` 相关现有回归（按仓库实际文件）、`test_source_discovery_integration.py`、`test_source_discovery_content_parity.py`、`test_source_catalog_pagination.py`、`test_source_page_discovery.py`、`test_source_research_inventory.py`、`test_source_relevance_intake.py`；保留 D140 supply/frontier/pipeline/delivery/local/learning 测试。新增的不是另一个框架，而是以下跨边界用例：

- 真实馆藏见证 → 查询/详情/原生版次 → candidate → sealed feed → 新 D140 task；相同见证重放无新增。
- 只有 MD5、未知完整 SHA-256 的合法对象；实际完整读取后绑定 SHA，校验错误拒绝；受限 inspect 可发现内部历史范围，未解不算完整零结果。
- 不相关论文、无关 DOI、普通外链、版权/出版/上传日期、循环分页、重复镜像不得凭标签升格为合格原件或年度。
- 零输出、多记录、source_link、不同原生输入覆盖；旧 CDXJ v1 包仍可验收；原件级目录规则正确区分对象摘要和包摘要。
- 两套系统的 provider 不重复发预算；429、robots、未知响应及期限语义一致；单源冷却不阻断独立来源。
- Windows 离线、新来源封存和领取继续，Outbox 满则背压而非继续盲取；limit=0/ACK/清理仍正常。
- 新解析版本采用后只重新激活有实际缺陷的 scope；真实净收益归因不重复；无旧待审迁移依赖。
- 在真实节点测 GCP I/O、采集节点 RSS/磁盘、发现请求与实际可消费来源/净 EED。同范围、同基线和明确账本快照比对，合成结果不计生产贡献。

本文以仓库源码、历史报告和固定工程收据为依据，未实际执行最新生产或完整测试，未读取私有源库，未修改生产账本。结论适用于审计提交；新代码及真实生产需按本规格验收。
