# D140 继续实施：双链生产迁移、选源质量与确定性改进

2026-12-20 更新。开发分支 `feat/d140-async-collection-20261219` 已按 `1627ae3` 导入 D139 `f6fd20784e3adf3bd469507e64550204d7b5fbd9` 的生成器并接通双链。`f140a45` 后补齐跨机保留件、原生证据重审、RSI 验收、安装包和短冷却调度。`dd19632` 的离线对照覆盖到发现请求核销，现场生产结论仍待核验。使用[基础规格](D140_ASYNC_COLLECTION_IMPLEMENTATION.md)与[运行手册](D140_RUNBOOK.md)复现。此前对 `e8cca5b` 的审计见[固定历史版本](https://github.com/Qesire/Creeperman/blob/3c2f8e8b2a84cc83b9115b923fcb8b7d9e8aeb97/docs/operations/D140_META_DISCOVERY_MIGRATION.md)。

## 1. 目标、生产依据与边界

D140 的任务是继承已验证的自主生产能力，降低执行与交付成本，提升自动选源质量，最终增加真实净 EED。不是重新证明元爬虫能够补货，也不是重新研发通用调度平台。

用户 12-20 上午提供了跨 Windows、Azure、AWS、GCP 的生产归因核查，已逐项比较历史记录。以下为用户报告的汇总；本次没有直接读取其本机 MD/JSON 原件、私有配置或生产数据库；已核读公开上传的实际 D112 生成器。

| 生产事实 | 数量/含义 |
| --- | --- |
| 通用来源父任务 | 14,332 项；自动发现证据 14,327（99.97%，含与种子共同命中的 1 项）；已解析 1,926，其中自动发现 1,924 |
| 通用来源配置 | 22 个预设检索式、3 个直接馆藏条目、32 项研究资产、41 项操作；不是仓库默认 17 条 seed 的口径 |
| 期刊/OCR 成功版次 | 三端去重 384,034：D61/D64 自主 299,182；固定主题运行时检索 8,034；Agent 预制清单 76,818 |
| 自动期刊供给 | 307,216（80.00%）；12-18 至审计时点本机 85,155 份全部来自自主补源 |
| Agent 供给 | 76,818 中 26,297 份可直接追溯四批子 Agent；其余含主 Agent 脚本生成及筛选，不等于逐条人工选择 |
| 系列广度 | 共 5,074 个系列：自动独有 2,741、Agent 独有 1,145、共同 1,188；自动总覆盖 3,929，Agent 总覆盖 2,333 |
| 非空产出 | 自动 130,282 / 307,216 = 42.41%；Agent 54,448 / 76,818 = 70.88%；差 28.47 个百分点，比例 1.67 |
| 未知 | 两类发现方式经真实日期资格、B/A 差集、最终审核与成本核算后的净 EED；目前不能把非空率当收益 |

本机 12-14 23:21 前自主/Agent/固定主题为 0/40,027/8,033；切换后累计为 244,911/16,360/1。它们是本机子范围，不与三端总数相加。Agent 在设计种子、规则、研究资产上的作用也不等于生产清单归因。自动发现已成立，真实选源质量的因果差异仍需按相同条件试验。

历史短窗的低效仍是反例，而非对后续自主发现的否定：[12-03 报告](../../audit/source_supply_reported_20261203.json) 1,650 次目录请求、47,183 观察、0 新来源；[12-05 报告](../../audit/source_catalog_reported_20261205.json) 676 次请求、0 新来源，后续 277,499 元数据积压中 275,747 为 DOI 注册方查询。[12-06 真实元数据重放](../../audit/engineering/researched_inventory_chain_20261206.json) 定位三份 ISO 并隔离领取，非生产 EED；[12-09 生产记录](../AGENT_CATALOG_PRODUCTION_2026-12-09.md) 的 9 条馆藏见证自动安排 23 项操作，21 项封存，第 2 期 Internet Cyber Guide 被 AWS 领取；第 3 期读取 24,772,608 B、372 次 Range 后仍无新增。这说明见证驱动定位确实有效，而目录命中、取得原件和获准年度键必须分开。各快照时间与统计口径不相同，不相加、不外推。

固定边界：
- GCP standard 盘继续只承担轻量 Frontier、共享预算、目录及 ACK；云端采集保留独立有界 Outbox；Windows 经常关机，唯一 A 写入、审核及结算在 Windows。
- 旧待审记录量级小，明确退出迁移必做范围。不转换 D124 2,639 份 parser/sidecar、不重审、不重新获取这些旧材料；允许只读归档，本文不授权物理删除生产数据。
- 已结算 A、必要证据/回执、已验证完成范围、真实获取/解析历史、有效来源研究知识、现行退避和未决请求成本必须保全。旧未结算丢弃与已完成资格不是同一状态，不伪造完成或年度结论，也不为恢复旧积压自动重派。
- 正式规则及最新基线同口径（[AGENTS.md](../../AGENTS.md)、[准入](../BASELINE_PARITY_ADMISSION_2026-12-11.md)）继续适用。低质内容标签仅诊断，真实 exact hostname-year、来源、日期主体和证据位置仍需核实。Common Crawl 不进入候选；不以更换 IP/身份绕限流。
- 不恢复跨云转发、SY2 恢复桥、独立期刊租约、角色源码 diff、云端 B/A、在线 LP 或新的 Agent 框架；不让 LLM 进入生产热路径。

## 2. 当前已实现、缺陷和迁移决策

D140 已有 claim/report/list_pending/ack 四业务接口、持久租约/预算、Outbox/Inbox、limit=0 与 cleaned 闭环、单写者结算、冷备、历史冻结、Supply 低高水位、收益反馈、Agent 工作单及策略验收。已有 [工程记录](../../audit/engineering/d140_pipeline_20261219.json) 是合成/loopback 的故障及多 Worker 测试，不代表新链已在实际生产替代 D139。

| 位置 | 仓库已接通 | 验证边界 |
| --- | --- | --- |
| `catalog / periodical / discover` | 复用通用发现和原 D112 的搜索、筛选、分页与排序，分开保存两套领域游标 | 旧部署私有种子、完整预约和历史回执仍缺 |
| `gate / source_transfer / supply` | 一套发现与原件预算，分机认证拉取、校验和低高水位，离线重投去重 | 已测独立目录、回环和断点，未测真实广域网 |
| `protocol / native / acquire` | 可先绑定获取身份，成功后验证实际 SHA-256。按强版本限定试读 Range，按 item 限定 IA 存储节点 | 旧 CDXJ v1 保留原行语义，v2 小对象与期刊按整件 |
| `worker / document / ocr` | 实际调用旧 `source_execution`、`fetch85` 与 `extract85`，保留拒收、原文位置和日期主体 | 当前首批格式见运行手册第 4 节。大件与复杂容器按需求再接 |
| `coverage / evidence / transported / local` | 输入覆盖、证据数和传输收据分离。Windows 核对原件级出处、现行规则和累计 A | 所持证据包不能替代需要重读原件的核验 |
| `trial / feedback / selection` | 实际成本、分来源合格 B 外并集与重叠、首次结算净值、成熟查询样本及目录反馈 | 未决不投票。未获得真实 D140 生产成本和收益 |
| `agent / policy / query_replay / text_release` | 诊断、冻结对照、独立留出、受限排序策略和文本规则发布 | 四组下一查询可比较。缺原始 Agent 依据时不生成候选，不推断胜者 |
| 发布 | 固定安装包带只读 D112、OCR 核心与标签。Worker 按版本和实际能力领取 | 升级需先排空不兼容旧包并核对收据，禁止自动更新运行版本 |

[离线工程实测](../../audit/engineering/d140_dual_20261220.json)固定 `f140a45` 其余代码，只替换 `supply.py` 为 `b6f1d1e` 版本作对照。2,500 个合成版次，页长 32，交替运行各三次。六次任务摘要完全一致，均 79 轮。供给连接提交从 2,660 降至 317 次。本机耗时中位数 10.1864 秒降至 4.9314 秒，竞争写锁探针 P95 的中位数 54.508 毫秒降至 18.824 毫秒。仅用于复核批量登记对本机写事务的影响。无法据此预测 GCP 磁盘性能、真实吞吐量或 EED。

同一记录的 `rechecks` 保留后续复测。固定 `a47223c` 重复上面的替换试验，六轮任务集与提交数相同。耗时中位数从 11.0638 秒降至 5.5334 秒，写锁等待 P95 的中位数从 55.805 毫秒降至 19.571 毫秒。

另用 `--confirmed` 分别对 `ad86c8a` 和 `a47223c` 运行三次，核对补货进入统一登记入口后的授权检查。每轮两个模拟请求、同一份封存页和 2,500 个关联到该页核销回执的任务，均提交 317 次。`dd19632` 的独立安装包也通过同一核对。此项只验证授权一致性和写事务数，未据此判断速度优劣。

## 3. 实施总顺序与可并行工作

| 批次 | 优先级 | 实际交付 | 下一步门槛 |
| --- | --- | --- | --- |
| A：固定版本导入与等价核验 | P0 | 导入 f6fd207 的 D112 generator、pins、测试；通用发现实际配置、期刊获取/解析、Agent 选源脚本及历史成功范围最小资产 | 实际生成器原始测试及选择/候选同输入对照；私有配置与缺件明确 |
| B：最小多格式契约 | P0 | CDXJ v1 兼容，获取身份、独立覆盖、证据包、首个期刊 TXT/OCR 适配器；复用已有 D140 四接口及处理核心 | 同一原件旧新证据与范围一致；旧包仍可验证；未知 SHA-256 新对象可合法执行 |
| C：双链接合 | P0 | 通用 Catalog/Pages 和 D61/D64 两个来源生产器 → 统一封存 feed/Supply → Frontier；网络预算统一 | 各有真实未消费来源自动入队、领取、交付与审核；Windows 离线仍产生新任务 |
| D：真实生产验收 | P0 | 同工作量旧新对照、真实节点资源与离线恢复、单写者切换准备；期刊优先并逐步接实际有价值格式 | 供给及正确性不退化，控制面 I/O 减少，真实收益/零收益原因可追溯；正式切换需用户部署确认 |
| E：选源经验与收益对照 | P1（A 时并行取证，C/D 后生产验证） | Agent 真实选择依据→有限确定性查询/筛选规则，D61/D64 incumbent 对照，独立 holdout/canary | 改进按实际合格 B 外键、净 EED/成本验证；不以非空率单独放量 |
| F：扩展和持续改进 | P1 | 按实际未消费来源接入 WARC/PDF/容器/Range，接既有规则工厂与反馈、固定版本发布 | 每种格式独立对照、每项改进可复验、有实际用途，不阻塞已经跑通的生产 |

A、B 的仓库代码已接通，C 已完成合成整链演练。现场验收必须使用独立合法配额或经确认暂停并对齐对应旧服务成本，隔离来源范围和 A 写入。其余旧生产保持运行，按实际验收范围决定退役。

## 4. A：提取成熟生产资产，不迁移旧积压

### 4.1 两条自主发现链分别迁移

**通用 Catalog/Pages：** 已有真实热路径，保留其发现语义与历史研究知识。

| 旧资产（均在 src/creeperman 下） | 复用点 |
| --- | --- |
| `source_watch.run_watch()/tick()`、`source_frontier.parsed()/continuation()` | 加载研究资产、获取馆目、原生分页、增量投影 |
| `source_supply_planner.propose()/refill()`、`source_query_planner.plan_pending()/current_gap()` | 有见证的题名/系列/年度配方、馆藏枚举、详情与范围缺口补齐 |
| `source_pages.source_scope()/watch_tick()`、`source_page_discovery`、`source_document_metadata`、`source_inventory` | 结构化元数据、可信目录导航、真实链接及版次关联 |
| `source_research_assets.install()/historical_operation_disposition()`、现有 research specs | 历史关闭范围与真实未消费操作，避免重复探索 |
| `source_intake.candidate_admission()/change_batch()`、`source_relevance`、`source_queue_relevance` | 保留当前全部见证、格式、时间主体及 consume/inspect/defer |
| `source_link_handoff.SourceLinkHandoff` | 保存消费结果中的真实、有出处的后续发现线索 |
| `discovery_feedback/discovery_rank`、旧 planner 的实际成本与结算信号 | 保留正确的中间标签和有界探索；接新事实后再评估排序 |

不要重新实现静态关键词搜索替代已有见证驱动 planner。当前 `source_watch.run_watch()` 已调用 `source_scope_probe.retire_automatic()`，将原件内部试解析交还消费者。迁移不恢复旧独立探针；D140 接原生 inspect。

**通用链迁移实况（仓库离线验证）**

- `d140.catalog.Producer(state, directory, data_kind=..., seeds=..., scopes=..., providers=["ia"], routes=...)` 在独立的 `state/discovery.sqlite` 保存元数据，向 `directory` 发布增量 JSONL 与收据。`seeds`、`scopes` 沿用 `config/source_frontier_seeds.json`、`config/source_page_scopes.json` 的路径和格式。`routes` 按原件的精确小写主机名映射到 `provider`、`contract`、`requests_max`、`bytes_max`、`output_max_bytes`，默认 HTTPS。实际授权仍由 D140 核对。
- `tick(fetch, lane="catalog")` 和 `tick(fetch, lane="pages")` 先恢复未封存批次、排出本地变更，每轮最多一次受控请求。Pages 自行安排 robots。`tick(lane="project")` 仅本地投影，已有可信快照可用 `project(db)`。封存后才推进 generation/after。准入时用 `snapshot()` 打开的只读事务复核原生见证、历史范围和 consume/inspect，保留阻塞原因。跨机模式用独立 HMAC 密钥绑定准入事实、见证、范围和路由，普通文件摘要不能授予准入。
- `handoff(item, max_records=1024)` 分批核对完整原生解析结果并回流真实链接，远端核验收据不证明原件仍在缓存。`feedback()` 将已核验正向事实和按事件去重的实耗交给原发现策略，未决项保持未知，不写结算账本。
- 在仓库根目录运行 `.venv/bin/python -m pytest -q tests/test_d140_catalog.py`。仓库研究清单可离线恢复 36 项资产和 45 项操作。请求、分页、原件交付和崩溃恢复使用合成样本。分机传件、重试和授权用本机独立目录与回环验证。原始目录页、Windows 实际离线供给规模和净 EED 仍待生产验收。

**D61/D64/D112 期刊链（源码已发布，必须优先继承）：** 用户上传 [D139 发布提交 f6fd207](https://github.com/Qesire/Creeperman/commit/f6fd20784e3adf3bd469507e64550204d7b5fbd9) 中的 [autosupply61](https://github.com/Qesire/Creeperman/tree/f6fd20784e3adf3bd469507e64550204d7b5fbd9/scripts/d139/autosupply61) 是 12-20 核验的实际 Azure D112 生成器，D61 是服务入口，D64 是双端分发，D112 是回执驱动续页选择。它独立于 GCP 通用 Catalog。`1544496` 已按原始字节导入发布目录和校验材料，保留原目录作只读基线。新适配代码在现有 D140 包内。reproduce.py 只在指定实际 Linux edge root 时可还原生产摘要，不负责安装服务。生产私有 seed.json、reserved.gz、真实查询页/回执、旧 registry、收件索引和配置仍需要实际保管方提供，不提交私人路径、凭据或原始材料。

| D112 真实位置 | 行为 | 迁移决策 |
| --- | --- | --- |
| source61.py:149–272 `url/parse/recipes/focus/next_page` | IA Advanced Search 固定约束、2500 rows、identifier asc、页 1–1000、主题/地区/年份/系列、续页及失败退避 | 原样复用查询语义与 URL 校验；网络请求由统一合法预算授权；页码不是不可变集合快照 |
| source61.py:157–166 `ranking` | 历史 units/seconds 与近期 url_units/seconds 融合；近期权重 4，120 秒先验；URL 数加成上限 | 保存原函数作 incumbent，不把旧 url_units 直接当新权威 EED |
| source61.py:311–336 `candidates`；recall_catalog.py / recall_editions.py | 校验原始页 start、numFound、摘要与 doc_index；要求实际 DjVuTXT、合法日期/年一致与公开可取；计算 item ID 和 series+date+title 别名，检查 reservations | 复用现有合法访问和材料选择逻辑，绑定原查询证据；出版年只用于选材；别名只是去重假设，不能丢弃有独立见证的不同版次或主机 |
| source61.py:370–397 `sample106/proposed106` | 少数历史薄收益系列的有限抽样；至少两普通轮间隔的探路 | 作为可测策略而非永久资格禁令；历史负例只限真实范围 |
| source61.py:476–743 `hints69/source_choices/order_targets/follow_order/widen71/prospects75/programs76` 等 | 反馈提示、系列/年份缺口、拓宽、目录/指南/项目等优先与轮转 | 继承 incumbent，核对私有输入及固定历史表；不另建关键词爬虫 |
| source61.py:744–793 `merit112/stable112/select112/gain112` | 10 个固定历史查询摘要的统计先验；满足稳定性、下一页未尝试、至少 100 新增及剩余等条件才推广续页；普通轮保底和低效探查退避 | 保留原始比较基准，将已核验新 query cohort 回执作为可选动态输入；保持最少样本、两半稳定与探索边界 |
| source61.py:796–865 `choose69` | 先 gain112，再 D106、相邻系列、指南/项目、已测收益、拓宽、缺货系列、未知主题，最后普通轮转 | 保留选择顺序和各规则的作用域；先验证等价，再消融 |
| source61.py:398–475 `publish/request` | 检查候选及排除原因，暂存后原子登记搜索回执；一轮一页、2 MiB 响应上限、旧文件锁/暂停/HTTP 错误处理 | 复用响应验证、诊断与查询回执；替换旧 provider_stop、请求所有权和目录路径为 D140 合法授权；明确保留实际查询页/最小充分见证供接收端复核 |
| source61.py:104–148、343–368、896–948 `available/pulse/allow/hold/route/step` | 旧 registry jobs 差值；2500/4800 水位、600 秒 Windows pulse、shelf64 优先；按旧份额分配 editions/win64 | 保留先消费已暂存、需求驱动、一个查询回执对应有界候选页；需求取 D140 实际兼容可领/Outbox/在线状态；不保留旧双端份额、第二租约、旧盘固定预留、systemd 路径 pin |
| feedback61.py:126–274 `measure/sample/collect` | 校验原批次和每版回执；只取与索引一致的 literal_url、1996–2001、known=0、first、shape=0、owner 等记录，累积 units；依据相邻完成时间估计耗时，缺失时 10s；4s 采样时间预算 | 复用严格回执校验和有界处理思想；改由 D140 已裁决 B/A、真实 EED 和实耗反馈提供；旧 shape=0 与 literal_url 过滤不得作为新竞赛资格，旧单位和时间不可混入新成本 |
| periodical_fleet.py:69–124 `append61/check61/plans` | 读取 editions 的 seq,id,series,query_sha256,doc_index，前缀证明防止旧分配改写 | 仅作为历史供给/分配核验；统一 seal/supply/coverage/Frontier 替换，不迁移独立 fleet56 注册库 |

D112 已包含选源质量改进能力，尤其是 query-level 续页选择，而非仅靠系列评分。原始 merit112 定义：n>=80、成功率至少89%、正反馈率至少30%、positive>=16、units>=6000*n、耗时正值；两半各 n>=40、成功率>=80%、正反馈率>=20%、units>=4000*n。通过后以 success=(ok+72)/(n+80)、value=(units/10000+40)/(n+80)、duration=clip(ms/n/1000,12,24) 计算 success^3 * value^0.65 * (16/duration)^0.22；续页还使用 remaining 和 added 的有界因子。固定 REFERENCE112 来自 10 个已有查询摘要，不能当作覆盖所有新查询的实时学习。保留原函数/参数和冻结对照；后续把新 cohort 的真实反馈接入相同接口，再检验是否值得重标定。当前不开发新的在线模型。

以下步骤可用于复核实施和交接。
1. 导入固定版本与测试到 D140（只读基线；不启动其 main、timer、独立 registry）。先核对公开模块 pin；有原部署根时另验证生产 SHA-256。按[固定版本复核](D140_PRODUCTION_WIRING_20261226.md#离线验证)在 D139 工作树运行校验器，在当前工作树执行 `python -B -m pytest -q scripts/d139/autosupply61`（如选择仅导入相关目录，则相应复用其离线测试、校验器，不依赖未迁入的旧 verify 版本）。旧测试使用合成目录页和模拟反馈，不能替代生产验收。
2. 提取最薄的 adapter：读取受控 query history/seed/feedback 快照，调用现有 chooser、候选解析、排序，返回 (topic,query/page,receipt,edition descriptors)。同一原始页固定输入、seed、时间和反馈对照旧输出，保持合法筛选与序列一致；不直接执行旧 publish/route 作为新生产调度。
3. 由 D140 唯一合法 provider 授权执行实际目录请求，保留有限响应/摘要/原始页行定位。用既有 Supply 的封存 feed 发布有出处的版次；不再分别分配 win64/editions。D140 以兼容能力和空间发任务，Windows 可选作为执行节点仅在明确启用时领取；本机结算职责保持独立。旧 aliases、已完成 item ID、查询/cursor 与负结果以精确身份导入，历史未结算待审不迁移。发布失败可重放同页与 cursor，不提前推进。
4. 保留生成器可长期独立于 Windows 运行的能力，使用 D140 实际水位和有界候选暂存。先排空一页 staged descriptors，再请求下一页；Windows 关机不靠过期 pulse 阻塞云端。对 IA 可变 offset 分页记录 query/page、获取时点、返回实际 ID 和重复；不将 numFound 或 page 完成当整个馆藏已穷尽。
5. 以 D140 版次任务做 IA item metadata→实际 DjVuTXT 选择/获取→旧文本解析与出处→新证据包→本机正式审核。搜索页的 DjVuTXT 标记只证明可尝试，不能代替实际文件绑定与访问控制。复用已有 D139 recall_offline/recall_editions 规则；先同一原件旧新对照，然后真实未消费版次。
6. 接 D140 新反馈：按 series/year/query_sha256/doc_index、明确 cohort 与实际已尝试范围汇总；授权的读取、失败、重试、目录和审核成本单列。旧的单位、10 秒推定时间及硬编码历史表作为原策略先验/对照，不入新权威收益。对于新策略，非空、已定年、审核合格、B 外及实际 A 外净 EED 分开，未成熟和未知成本不当零。不需要为此重新导入旧 sightings 或待审结果。

#### D112 适配器的冻结输入与复核

`src/creeperman/d140/periodical.py` 在发现端和准入端校验 `f6fd207` 源码树的四个模块摘要，只加载原生成器和两项版次校验依赖。每个生产器单独调用原 `choose69`、`candidates` 和排序函数，停用旧 Windows pulse，不启动旧服务。已签发任务在 Worker 与 Windows 上的结构校验无需安装旧服务。不同 ID 有独立公开目录行时保留同名版次，另记 `alias_only`。出版日期不提供网站年度证据。

| 输入 | 契约与边界 |
| --- | --- |
| `Producer(state, directory, *, kind, seed, reserved, options, history=None, feedback=None, cohorts=None)` | `state` 独占发现状态，`directory` 为封存 feed。用 `recorded` 或 `synthetic_fixture` 隔离。固定 `options` 为 Frontier 入队参数，不含 `source` 和见证路径。状态绑定类型、种子、入队参数和历史快照摘要。 |
| `seed.json`、`reserved.gz` | 沿用原 `query=[[主题,完整检索 URL,numFound],…]` 和 `history={系列:[units,seconds,urls,success,attempts]}`。完整轮转需要原 `bulletin01_p3` 模板。`hash` 绑定压缩文件 SHA-256，解压后每项 16 字节。 |
| `history` | 可用冻结的 D112 队列文件做对照。交接时对一致副本执行 `history.inventory(out, {"d112": queue_db, "registry": registry_db}, data_kind=kind)`，确认 `inventory.json` 没有缺件，再传 `history=out`。按原序号保留 `editions/win64`，隔离旧分配与 `jobs/done`，保留返回结果，不导入待审正文。只有未分配的 `shelf64` 可凭匹配的原页先发。 |
| `feedback`、`cohorts` | 可选的已核验旧反馈文件含 `data_kind,at,data` 和可选 `hints`，`data` 按系列给出 `attempts,success,seconds,urls,url_units`，有效期 24 小时。默认保留固定 `REFERENCE112`。显式传入 `{query_sha256:[全组,前半,后半]}` 时仅替换续页样本，每组为整数 `[尝试数,完成数,净正例数,净 EED × 10000,实耗毫秒]`，两半不重叠且可相加。未裁决或成本不全的组不传。原阈值不变，不能把此接口当作新策略已获采用。 |

`tick(request, demand=缺口, stock=按系列可领数)` 先发暂存，最多取一页。调用方提供唯一授权的 `request(url)`，成功返回最多 2 MiB 原始字节，发出前未获授权返回 `None`，已发失败抛异常，可附 `request.receipt` 成本。Supply 以 `periodical_pages=producer.pages` 对照 `state/pages/<query_sha256>.json` 和 `<query_receipt>.receipt.json`。缺旧暂存原页时返回 `missing_page`，按摘要补原件，不能拿当前同页替代。

**离线对照。** 按[固定版本复核](D140_PRODUCTION_WIRING_20261226.md#离线验证)验证历史发布，再在当前仓库根执行 `python -B -m pytest -q scripts/d139/autosupply61 tests/test_d140_periodical.py`。以下合成示例在临时目录分两次封存同一页，预期只有一条检索回执 `[('ok', 2, 2, 2)]`，不访问 IA。

```python
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
sys.path[:0] = ["src", "tests"]
from creeperman.d140.common import MIB, database
from creeperman.d140.periodical import Producer
from d140_periodical_support import document, inputs, page

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    producer = Producer(root / "state", root / "feed", kind="synthetic_fixture",
                        options=dict(provider="ia", contract="fixture", transport="https",
                                     requests_max=6, bytes_max=12*MIB, output_max_bytes=8*MIB),
                        **inputs(root))
    raw = page(document("one"), document("two"))
    first = producer.tick(lambda url: raw, demand=1)
    second = producer.tick(lambda url: None, demand=1)
    assert (first["remaining"], second["created"], second["remaining"]) == (1, 1, 0)
    with database(producer.path) as db:
        print([tuple(r) for r in db.execute("SELECT state,received,added,sent FROM searches")])
```

复查实际检索历史时，只读打开 `state/discovery.sqlite`，按 `searches.id` 核对 `at,topic,url,sha,received,found,added,state,total,sent,emitting,cost,diagnostics`。由 `decision` 关联 `decisions.digest` 复核当轮输入，动态样本另存 `measured_cohorts`。用 `catalogue.search` 对应检索 ID，按 `query_sha256,doc_index` 回到原页核对版次。已取页 `acquired` 与待发 `staged` 优先恢复，封存后才推进 `sent`。失败和 `started` 不计完成，未决成本仍查唯一授权账本。实际私有种子、预约、队列与注册库快照、原页、回执索引、交接水位及部署根摘要均待保管方核验，合成对照不作上线验收。

### 4.2 历史最小资产与 Agent 知识

保留完整累计 A（而非最后一个 delta）、已接受证据和结算回执、实际已完成原件/版次/范围/解析版本、provider 消耗与冷却，使用 `d140/history.inventory/freeze/prior_scope/seed_provider_history` 与既有一致快照入口。只迁移仍有用途的真实未消费来源和目录见证；已完成期刊版次不因迁移再获取。旧未结算结果直接退出本轮工作量，不为旧数据库全面转换表结构。不得把弃置结果解释为审核完成。

同时从历史对话、子 Agent 交付与预制清单生成脚本，提取能证实的查询、保管方、馆藏、系列、年代、材料筛选与排序规则；记录依据、版本、实际选择范围及已观察结果。26,297 份子 Agent 交付是优先可追溯样本，不按成功版次倒推虚构策略。Agent 清单中自动生成的部分与真正人工/模型筛选要分别标注。

A 验收：两个发现生成器在原有保留元数据上的输出可以重放核对，版次/文件身份、出处、范围与去重一致；已完成/拒绝/未尝试可区分；缺少部署侧资产时列出实际缺件和受影响路径。无须重抓已处理 384,034 份版次或旧待审记录。

## 5. B：改造现有 D140 协议与首批适配器

### 5.1 分离获取身份、内容绑定、覆盖与证据

复用 `source_identity.acquisition_identity(url,size,checksums,qualifiers)`。来源描述可只有可核实 URL、原生 item/版次、已知长度、MD5/SHA1/ETag 或明确未知字段；有访问权限、用途和真实范围见证才能准入。获取/任务身份稳定，不以未知 SHA-256 阻断登记。完整获取计算真实 SHA-256、长度并验证已声明校验器和原件格式，再建立内容绑定。Range 仅证明实际区间及对象表示版本；不伪造整件 SHA-256。任务与 attempt 不因内容绑定被无声改写。

原有 CDXJ v1 与 `d140.evidence.v2` 并存。以下事实独立核验。

| 独立事实 | 内容 |
| --- | --- |
| Acquisition | source/parent operation、原生 item/edition、URL、见证 locator、可用校验器、允许范围、provider |
| Content | 实际取得的完整摘要/字节数，或实际范围与强版本验证器；验证状态 |
| Coverage | 原生输入单元及实际已完成范围、next_cursor、完整/部分/阻塞/空结果；不是输出行数 |
| Evidence | observation、source_link、rejection，原 URL/主机、原始日期及角色、物理/文本/页/成员定位 |
| Transport | parser version、schema、batch id、包 SHA-256/长度、来源绑定与完整性收据 |

一页 OCR 可能产生零条、数百条观察，合法零记录仍有覆盖收据。保留 `y=null`；版权、出版/上传、载体日期、普通外链不能直接定年。原件级规则不能以传输包摘要代替原件摘要，Windows 不持有整原件时如实验证已取得证据及绑定。CDXJ v1 的一物理行一记录及逐行原始证据核验保持兼容；新任务执行支持版本、历史证据读取版本与审核版本分离。

### 5.2 直接复用解析核心

`source_execution.py` 已有无网络、无 B/A 的 `parse_to_file()/parse_stream_to_file()/parser_capabilities()`，`source_formats.py` 已有注册与别名；不建新的通用解析框架。以最薄适配将旧结果映射到 D140 通用证据包，先保留完整正确性，再消除中间落盘。

| 优先顺序 | 格式/操作 | 旧实现与适配方式 |
| --- | --- | --- |
| 首批 | 现成期刊 OCR/TXT、HTML、小型元数据及 CDXJ | D139 期刊取得与校验、`source_text`、`source_execution`、`source_csv`；复用旧字符串/字面量与原始位置，版本/条目时间主体不变 |
| 按新来源需求 | CDX、WARC/ARC、CSV/JSON、TEI | `sources`、`source_execution`、已有流解析；按原生记录/分页而非任意切片 |
| 按实际收益 | PDF、ZIP/TAR、ISO、HFS、WinHelp/InstallShield | `source_pdf`、`source_media`、`source_packages`、`source_hfs`、`source_help`、`source_installshield`、`source_native_iso` |
| 获取与范围 | 顺序流/seek/inspect/Range | `source_stream_parser`、`source_stream_transport`、`source_input_validation`、`source_native_trial.inspect()`、`source_inspection_worker` 可复用 Range 读取/局部预算；用 D140 grant 替换旧逐请求 Hub 许可 |

对具可信历史用途但年份未知的原件，沿现有 `action=inspect` 受限读真实内部记录；局部前缀未查明不等于完整零结果。顺序流能边读边提取，但先暂存证据，实际输入绑定、范围和完整性确认后再发布。复杂容器用已有成员/原生范围恢复，不重新发明细粒度 RPC；输出未知时以有界子批次及独立恢复位置约束磁盘。完成提取和必要证据保全后释放原件。

Windows 继续调用 `source_review`、`source_directory_rules`、`source_member_evidence`、`baseline_index`、`parquet_difference`、`source_settlement`；`source_evidence_routing/workplan/capture_evidence` 仅接新取得的证据缺口，不恢复旧积压。并行审核、单写者结算与冷备不变。

B 验收：旧 CDXJ 全套回归；同原件旧新规范化 observation/source_link/rejection、原 URL、时间角色、定位、合法覆盖、最终合格键与 EED 一致；零观察/多观察/未知 SHA-256/校验失败/版本变化均有反例；旧包在升级后能验证。对旧正确证据要求全保留，对旧错误单独验证修复，不为表面一致而继承错误。

## 6. C：接通双链自主供给，保留唯一调度

```mermaid
flowchart TD
    M["通用 Catalog / Pages / 见证驱动 planner"] --> I["既有来源准入与范围去重"]
    P["D112 期刊系列 / 版次自主生成器"] --> I
    A["Agent 已验证查询与筛选规则"] --> M
    A --> P
    I --> S["封存增量 feed / 现有 D140 Supply"]
    S --> F["GCP：唯一领取、预算、批次确认"]
    F --> W["三云统一 Worker：旧解析能力 + D140 外壳"]
    W --> O["各自 Outbox"]
    O --> X["Windows：B / 审核 / A / EED"]
    W -->|有出处的 source_link| I
    X -->|新生产诊断与真实收益| A
    X -->|已绑定反馈| M
    X -->|已绑定反馈| P
```

- 两个生产器复用真实查询与版本语义，只需输出统一的获准来源描述。通用侧按 `source_intake.change_batch()` generation/after 增量；期刊侧按实际生成器 query cursor/edition identity 增量。使用 `candidate_admission()` 或期刊经验证的原生出处契约统一解释 consume/inspect/defer，未获准范围保留原因。封存 JSONL 与 receipt 后接现有 Supply，游标可重放，原始见证摘要/位置及 producer identity 一并绑定。
- D140 现有准入依赖可信 discovery snapshot；试点使用小型一致快照或可复核原始见证。生产只传必要清单与可验证事实，不周期复制全量发现库至 GCP standard 盘。摘要不等于授权。元爬虫不再启动旧消费 Hub 或向旧 SourceQueue 派新任务。元数据分页状态是领域事实，不是第二个任务权威。
- 先选择资源实测合适的一个云端发现拥有者，Windows 关机仍能运行；Azure 1 GiB RAM，采集/Outbox 发送/冷备并发须流式与受限，不能仅凭磁盘宽裕安排重解析。GCP 不运行重型 discovery 扫描。可先按 provider 采用唯一执行者或同一拥有者授予不重叠合法预算/共享冷却；不能让旧发现和 D140 原件获取分别满额访问同一服务。需要再分布式扩展时复用现有四接口；不为 new_tasks 另建控制面。
- 已知来源任务水位、节点可领范围与 Outbox 磁盘压力分开。原料队列耗尽时保留 configured recipes exhausted 及可执行下一步，不自动扩展无关 DOI。已有 `Supply` 低高水位继续使用，扩展按真实格式能力；多格式任务数与执行时长不等价，先记录实际耗时，确有需要才换成粗略 runway 估计。
- 有真实 source_link 的消费结果按现有 `SourceLinkHandoff` 分批、来源/行身份去重回流；已观察目录原生导航可在 Windows 离线时经同一受控 feed 推进。普通外链不自动变成可执行原件。

C 验收：对两条实际发现路径分别选真实未消费范围，自动发现→准入→封存→领取→获取→证据包→Windows 审核结算；重放同一见证/版次不得制造新任务或重复预算。至少一次 Windows 实际离线窗口中来源生产器仍补给可领任务，直到合法预算/空间/来源约束；恢复后 ACK/CLEANED 正常。未测量净收益时不宣称正 EED。来源发现供给是旧系统已验证的能力，新系统需要证明迁移不损失该能力。

## 7. D：保持生产、按实际成本验收、逐步切换

阶段性试点固定合法独立 scope，记录旧系统与新系统的输入、版本、预算、B/A 及实际请求成本；不要为了同输入对照两次联网下载同一原件。用保留样本回放验证确定性，真实未消费范围进行隔离生产。合成与历史重放贡献为零。正式 A 写入者只有一个。

| 维度 | 观测与通过条件 |
| --- | --- |
| 正确性 | 正确旧证据与原生年份语义保留；覆盖与失败可核对；A 净增只计算一次 |
| 自主供给 | 两条链能保持自动产生真实可消费范围；不得以固定手工 feed 代替；队列空/冷却/磁盘/缺解析器分别报告 |
| 资源 | GCP 同负载 RPC/事务/磁盘 I/O、调度延迟实测下降；三云 RSS、磁盘预留、网络请求在真实约束内；Windows 消费和冷备可恢复 |
| 离线可靠性 | 已有 D140 故障矩阵、limit=0/ACK 清理、断点、旧版包、预算失联、真实关机/上线全部按规格验证 |
| 竞赛 | 实际合格 B 外和最新 A 外净键、净 EED、请求/字节/活跃时间；零增追到实际瓶颈，不伪造收益 |

上线前按 [运行手册](D140_RUNBOOK.md) 冻结最终 A、必要证据/回执、已完成范围及未决 provider 成本，停旧写者并校验 Windows 唯一权威。先切通过真实试验的期刊/小型文档路径；其他有收益格式分批迁移。旧桥接、转发、期刊协调器和角色补丁待无依赖、未决成本和 ACK 对账完成后退役。历史代码保留只读对照。若需回退先停新写者并保全最新 A，禁止同时写入。旧待审迁移不是切换先决条件。用户负责现场部署，本次文档不授权操作云机。

## 8. E：选源质量是新的主要研究目标

### 8.1 把 Agent 的优势分解为可验证因素

自动发现 42.41% 与 Agent 清单 70.88% 非空率差是观察性证据，不是同输入因果差。自动独有 2,741 系列说明发现广度值得保留；Agent 独有 1,145 系列是新规则研究对象。共同 1,188 系列作为优先匹配层，再按版次、年代、语言、格式、节点、解析版本、时间及选择顺序分层。不能拿 384,034 份成功处理数当独立 IID 样本；相邻版次的相关性可能很高。

分解以下问题，并以实际历史工件为依据：Agent 使用的保管方/系列/主题检索式是否不同？是否提前剔除不适合正文提取的材料？是否选中有明确同期日期语义的版次？是否偏向 URL 密集目录？是否只是解析器和时间不同？从中产生少量确定性 query/series/edition/筛选规则，并保留独立探索。无法追溯依据时标未知；不为提取策略重新获取已弃置待审材料。

### 8.2 把非空率还原到净 EED 机制

对已尝试的原生对象/版次 j，令 C_j 为实际链路成本，Q_j 为经审核合格 exact hostname-year，B 为冻结基线，A_t 为结算时累计集合，w 为现行 EED 权重。实际净贡献是：

`V_j(t) = sum(w(k) for k in Q_j - (B union A_t))`

固定窗口的生产效率使用 `sum(net_EED) / sum(actual_cost)`，按请求、网络 GiB、活跃秒和日历时间各自报告；不把这些不同单位直接加总成货币成本。非空率只是中间因子。以版次为单位，成功后预期价值还取决于有观察概率、合格年度证据密度、B 外新颖率、A 外边际新增和权重；实测条件期望才能估算真实产率。若其他条件固定，把 307,216 份自动的非空率提高到 Agent 历史均值，约增加 87,470 份非空版次；此为算术情景，不是承诺、不是净 EED。

区分五种结果：合法空、解析缺口、未定年/待审核、已审核 B 重复、A 重复与正新增。合法空不自动触发 parser 维护；未成熟不是零收益样本。已有 D140 learning 排除混合 acquisition、未知成本和未完成审核，保留。按原生可独立归因执行单元学习（如一版期刊），大型源仅在覆盖与成本可归因时增加样本；不从挑选出的高收益页外推整馆藏。

### 8.3 小规模独立策略实验

| 对照 | 内容 |
| --- | --- |
| incumbent | f6fd207 D112 原始 choose69/ranking/gain112、固定 REFERENCE112 与通用 planner |
| candidate | 从真实 Agent 记录编译的有限确定性检索与筛选策略 |
| hybrid | D112 原有覆盖及探索 + 已验证 Agent 策略；另设仅更新 D112 feedback 的对照以分离收益口径与选源策略贡献 |

优先进行四个独立策略对照：原 D112、仅替换真实反馈的 D112、仅引入 Agent 查询规则的 D112、两者结合；先保证等价迁移，随后比较改善，避免一次同时修改所有因素。先用已保留决策和实际标签做冻结重放：训练和 holdout 按系列/时间/对象摘要隔离，禁止将作者见过的样本作独立发布留出。若无历史标签，不编造反事实；直接进行合法小预算新生产。预登记新、未消费、不重叠的 scope，控制提供方/年份/格式与相同真实成本预算；记录选择前特征和实际观察。在相同 B 下比较合格 B 外键/权重与跨源重叠，再核算最终 A 外实际 EED；来源先到先得不能当因果质量。通用来源另保留具名见证、已有馆藏原生枚举、有限新保管方探索三种对照，比较全链定位/获取/审核成本与收益。

只扩大经过真实成本与收益验证的策略。没有成熟样本时不声称胜出，未定年缺口留待后续新证据处理。对低优先级探索若真实出现饥饿，复用当前调度的探索周期并分配少量跨优先级机会；不先建在线 LP/大规模模型。

## 9. F：把现有 Agent/RSI 与生产反馈接合

记录 lineage：`operation_id -> candidate_id / query_witness -> acquisition_id -> task_id / attempt_id -> batch_id -> review / settlement receipt`。期刊补充 series/edition/item、query_sha256/doc_index 与供给方式。优先复用既有 feedback/learn/funnel/agent-plan；让已核验的新生产反馈回到两个发现生产器，不开发第三套排序器。旧 `source_supply_planner` 有真实目录成本和 family/year 结算信号，request+MiB+active second 只是代理目标；D140 消费排序的真实成本/收益不自动等于发现操作收益。先以少量归因字段和实际对照修正。

| 工作单 | 确定性产物 | 复用入口 |
| --- | --- | --- |
| 新来源与配方耗尽 | 真实保管方/集合/见证、检索模板和未消费范围 | source_research_assets、既有 planner |
| 真实提取缺陷 | 有限 HTML DSL、文本 DSL/RE2，必要时普通解析代码补丁 | parser_factory/tasks, workbench, runtime, text_rules, text_qa |
| 新年份证据缺口 | 具出处的原生版次—条目合同和复核 | source_directory_rules、evidence routing |
| 重复读取/性能 | 固定代码对照、真实输入、成本和故障测试 | d140 agent-plan、benchmark_d140_pipeline |
| 收益策略 | 受限确定性参数及可追溯规则 | d140 propose/evaluate/adopt/rollback-policy、RSI 固定研究入口 |

Agent 读取可复现最小上下文，不固定只保留前 20 KB、不提交私人证据到公开仓库。旧 [Parser Factory](../PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md) 与 [正文规则工厂](../TEXT_RULE_FACTORY_REPAIR_2026-12-10.md) 的训练/独立 QA/编译/采用及 RSIforme 研究机制继续沿用，接 D140 真实任务和版本，而非复制旧 SourceQueue 所有权。正确性/性能修复通过独立验收即可采用；来源放量另以实际新收益验证。

版本发布只用获准固定提交或不可变包，release/adapter/parser/evidence/review/policy 身份分别核对。旧证据读取要兼容，或排空旧版本 Outbox 后升级，先完成在途对账再恢复领取；不在 Worker 中直接 git pull 执行任意代码。规则修改只触发真实受影响新 scope 或已有新证据重审，不因版本变化批量复活旧待审。

## 10. 验收工作单（每批次实际打勾）

- [x] A 仓库部分已导入 f6fd207 原目录和依赖，运行原始测试、合成同输入选择与版次对照，核查仓库研究资产。
- [ ] A 现场部分待核验真实查询与历史成功范围、完整配置、Agent 依据及权威资产。
- [x] B 已运行 CDXJ 故障和首批原生格式回归，覆盖未知 SHA-256、inspect、零或多记录、来源链接、原件与包身份、期刊 TXT/OCR 旧新对照。对照使用合成样本。
- [x] C 离线部分已演练独立目录、三采集节点、双链自动供料、重投与限流、接收端迟上线、清理、恢复和结算反馈。
- [ ] C：通用和期刊自动发现均有真实未消费范围进入新生产；重放去重、冷却、实际授权与故障对账；不依赖 Windows 在线完成补给。
- [ ] D：三节点真实 RSS/磁盘、GCP I/O、RPC、实际离线恢复及权威结算冷备核验；旧新相同口径成本/收益报告；用户确认正式切换后按范围退役。
- [ ] E：Agent/自动/混合策略以独立系列和实际成本对照，报告非空、资格、B 外、净 EED、未定年及重叠，明确采用或保留原策略。
- [x] F 离线部分已用绑定诊断原件的脚本 Worker 跑过固定 RSIforme 的训练、候选确认、独立留出和发布收据核验。另测零边际收益工作单、跨包补证行号和期刊原生引用。没有调用模型或采用生产规则。
- [ ] F：至少一个来自新生产的具体诊断经过工作单、规则/代码、冻结对照、独立 QA 和生产采用；继续按真实收益接必要格式。

测试基线复用 tests/test_d140_frontier.py、test_d140_delivery.py、test_d140_pipeline.py、test_d140_local.py、test_d140_supply.py、test_d140_learning.py 及旧 test_source_supply_planner.py、test_source_discovery_integration.py、test_source_discovery_content_parity.py、test_source_catalog_pagination.py、test_source_page_discovery.py、test_source_research_inventory.py、test_source_relevance_intake.py，按实际改动增量补跨边界真实/合成回归。源数据、访问授权及未决成本与 fixture 隔离。报告所有实际未执行、失败、缺件与生产证据边界。

### 现场缺件与受影响结论

| 仍缺的受控资产 | 缺少时不能确认 |
| --- | --- |
| 实际 D112 `seed.json`、`reserved.gz`、查询原页与回执、完整历史和 registry 索引、部署根摘要 | 历史版次、预约、已完成范围和下一页选择是否与部署完全一致 |
| 实际通用种子、馆藏与 Pages 配置、已完成任务和原生见证快照 | 生产检索广度与真实未消费供给是否保持 |
| 旧授权、未决成本、冷却、当前可用配额及现场节点资源观测 | 合法并行边界、真实控制开销与持续离线时长 |
| 已保留正例和未消费原件、匹配版本的 B、完整 A、规则、模型、结算收据与冷备环境 | 同输入真实审核等价、生产净 EED、断电和异地恢复 |
| Agent 交付记录、生成脚本、实际检索式、筛选依据和独立留出结果 | 26,297 份交付的规则来源和自动、Agent、混合方案的实际质量差异 |

私有材料留在保管端。旧待审积压不在缺件清单。仓库测试和工程实测未发起真实提供方请求、切换生产、迁移旧待审或更新权威 A。
