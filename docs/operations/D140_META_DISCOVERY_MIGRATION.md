# D140 继续实施：双链生产迁移、选源质量与确定性改进

日期：2026-12-20。目标分支：`feat/d140-async-collection-20261219`。代码审计基准：`e8cca5bd092b09ed8f1e07a5cc1398f772c4de67`；重整前分支 HEAD 为 `3c2f8e8b2a84cc83b9115b923fcb8b7d9e8aeb97`，二者仅有三次文档提交。本文为后续开发的执行顺序，与 [D140 基础规格](D140_ASYNC_COLLECTION_IMPLEMENTATION.md) 和 [运行手册](D140_RUNBOOK.md) 共同使用。此前完整审计见[固定历史版本](https://github.com/Qesire/Creeperman/blob/3c2f8e8b2a84cc83b9115b923fcb8b7d9e8aeb97/docs/operations/D140_META_DISCOVERY_MIGRATION.md)。不另建架构或控制面。

## 1. 目标、生产依据与边界

D140 的任务是继承已验证的自主生产能力，降低执行与交付成本，提升自动选源质量，最终增加真实净 EED。不是重新证明元爬虫能够补货，也不是重新研发通用调度平台。

用户 12-20 上午提供了跨 Windows、Azure、AWS、GCP 的生产归因核查，已逐项比较历史记录。以下为用户报告的汇总；本次没有直接读取其本机 MD/JSON 原件、私有生成器或生产数据库。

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

| 位置 | 当前实现的局限 | 继续实施 |
| --- | --- | --- |
| `d140/supply.py` | 封存清单是既有库存入口；当前仅统计 CDXJ 能力；未接生产发现生成器 | 直接复用现有 Supply，接入两条成熟自主发现生产器 |
| `d140/protocol.py:admitted/validate_task` | 仅 CDXJ、consume、事前完整 SHA-256、当前 parser_version | 支持合法新对象的获取身份及真实内容绑定、inspect、分格式版本 |
| `d140/acquire.py`、`worker.py` | 已知大小 HTTPS 完整下载再校验/解析；CDXJ 物理行 | 首先接小型 TXT/OCR/HTML；需要时恢复顺序流/原生 Range |
| `d140/evidence.py`、`coverage.py` | end-start 等于记录数；验证仅按 CDXJ 原行 | 分离输入范围、输出证据及零输出收据，兼容旧包 |
| `d140/local.py:_parser` | 证据包为实际本地输入，整原件摘要限定规则不必然匹配该包 | 显式绑定原始对象、解析结果与传输包，不冒充整原件已在本机 |
| `d140/dispatch.py` | 仅当前 parser_version；候选窗口同显式优先级 | 能力/版本按适配器匹配，实测需要时保证有限探索机会 |
| `d140/learning.py`、`routing.py` | 整件成熟反馈、同优先级选择；不直接回流旧发现操作 | 保留严谨样本与成本边界，补充发现 lineage 和适用的原生执行单元 |
| `d140/agent.py`、`policy.py` | 有工作单、独立评估/采用；未接完整旧 Parser Factory | 复用旧规则工厂与 RSI，提炼 Agent 历史选源资产 |
| 发布 | 当前验证要求 parser_version 与当前一致；版本改变可能拒绝旧包 | 保留旧验证器或排空、冻结收据后升级，不自动 git pull |

旧领域代码已在本分支继承，迁移以调用/适配为主。保持已有 D140 可靠性代码，先做最小可运行切片再扩大格式。

## 3. 实施总顺序与可并行工作

| 批次 | 优先级 | 实际交付 | 下一步门槛 |
| --- | --- | --- | --- |
| A：资产核验与提取 | P0 | 通用发现实际配置、D61/D64 自主生成器、期刊获取/解析代码、Agent 选源脚本的可追溯清单；旧成功范围与权威资产快照 | 找到真实运行版本和输入/输出身份，缺件明确；不声称新写的替代器就是旧实现 |
| B：最小多格式契约 | P0 | CDXJ v1 兼容，获取身份、独立覆盖、证据包、首个期刊 TXT/OCR 适配器；复用已有 D140 四接口及处理核心 | 同一原件旧新证据与范围一致；旧包仍可验证；未知 SHA-256 新对象可合法执行 |
| C：双链接合 | P0 | 通用 Catalog/Pages 和 D61/D64 两个来源生产器 → 统一封存 feed/Supply → Frontier；网络预算统一 | 各有真实未消费来源自动入队、领取、交付与审核；Windows 离线仍产生新任务 |
| D：真实生产验收 | P0 | 同工作量旧新对照、真实节点资源与离线恢复、单写者切换准备；期刊优先并逐步接实际有价值格式 | 供给及正确性不退化，控制面 I/O 减少，真实收益/零收益原因可追溯；正式切换需用户部署确认 |
| E：选源经验与收益对照 | P1（A 时并行取证，C/D 后生产验证） | Agent 真实选择依据→有限确定性查询/筛选规则，D61/D64 incumbent 对照，独立 holdout/canary | 改进按实际合格 B 外键、净 EED/成本验证；不以非空率单独放量 |
| F：扩展和持续改进 | P1 | 按实际未消费来源接入 WARC/PDF/容器/Range，接既有规则工厂与反馈、固定版本发布 | 每种格式独立对照、每项改进可复验、有实际用途，不阻塞已经跑通的生产 |

A 与 B 可以并行。取得真实期刊生成器与元数据/解析契约是期刊路径的前置条件；缺件时可用真实已知小对象接 B 的协议回归，但不能以 CDXJ 或人工清单验收代替 C 的期刊自主迁移。旧生产与隔离试点必须分开 source scope、provider 配额和 A 写入；不得先关闭现有成熟链再开发。D140 尚未证明实际部署收益，旧版退役在同类路径验收之后进行。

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

**D61/D64 期刊链：** 用户的 299,182 份自主补源是独立成功资产。公开 [periodical_fleet.py](../../scripts/d139/fleet/release139/periodical_fleet.py) 的 `append61()` 读取 `autosupply61/queue.sqlite3` 中 editions(seq,id,series,query_sha256,doc_index)，`plans()` 并入封存清单，`check61()` 核对已分配前缀；[固定 queue104](../../scripts/d139/fleet/release139/queue104-25aaf1648566c5e7.py) 保留系列排序和传输。完整自主查询生成器、私有固定计划及部分依赖没有在公开文件树中单独核实。不能把 append61 消费入口误当生成器或用通用 Catalog 代替。

由实际保管方取得已运行 D61/D64 固定源码、配置和依赖版本、真实查询回执、分页/cursor、系列筛选、去重与追加规则，以及 OCR 元数据/正文选择、解析和回执结构。仅将可公开领域代码与脱敏固定回归纳入仓库，私有数据与凭据留部署侧。提取后将生成器输出映射到同一 D140 来源描述；不迁移 fleet56 注册库、独立租约/stdio、旧节点角色。已有查询摘要、doc_index、期刊系列和原生 item/edition identity 必须保留。

### 4.2 历史最小资产与 Agent 知识

保留完整累计 A（而非最后一个 delta）、已接受证据和结算回执、实际已完成原件/版次/范围/解析版本、provider 消耗与冷却，使用 `d140/history.inventory/freeze/prior_scope/seed_provider_history` 与既有一致快照入口。只迁移仍有用途的真实未消费来源和目录见证；已完成期刊版次不因迁移再获取。旧未结算结果直接退出本轮工作量，不为旧数据库全面转换表结构。不得把弃置结果解释为审核完成。

同时从历史对话、子 Agent 交付与预制清单生成脚本，提取能证实的查询、保管方、馆藏、系列、年代、材料筛选与排序规则；记录依据、版本、实际选择范围及已观察结果。26,297 份子 Agent 交付是优先可追溯样本，不按成功版次倒推虚构策略。Agent 清单中自动生成的部分与真正人工/模型筛选要分别标注。

A 验收：两个发现生成器在原有保留元数据上的输出可以重放核对，版次/文件身份、出处、范围与去重一致；已完成/拒绝/未尝试可区分；缺少部署侧资产时列出实际缺件和受影响路径。无须重抓已处理 384,034 份版次或旧待审记录。

## 5. B：改造现有 D140 协议与首批适配器

### 5.1 分离获取身份、内容绑定、覆盖与证据

复用 `source_identity.acquisition_identity(url,size,checksums,qualifiers)`。来源描述可只有可核实 URL、原生 item/版次、已知长度、MD5/SHA1/ETag 或明确未知字段；有访问权限、用途和真实范围见证才能准入。获取/任务身份稳定，不以未知 SHA-256 阻断登记。完整获取计算真实 SHA-256、长度并验证已声明校验器和原件格式，再建立内容绑定。Range 仅证明实际区间及对象表示版本；不伪造整件 SHA-256。任务与 attempt 不因内容绑定被无声改写。

建议以现有 protocol 的兼容扩展承载以下事实（字段名在实际实现中按现有契约确定）：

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
    P["D61/D64 期刊系列 / 版次自主生成器"] --> I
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
| incumbent | 已运行的 D61/D64 自主检索/系列选择与通用 planner |
| candidate | 从真实 Agent 记录编译的有限确定性检索与筛选策略 |
| hybrid | incumbent 覆盖广度 + 已验证 Agent 策略优先；保留有限未知探索 |

先用已保留决策和实际标签做冻结重放：训练和 holdout 按系列/时间/对象摘要隔离，禁止将作者见过的样本作独立发布留出。若无历史标签，不编造反事实；直接进行合法小预算新生产。预登记新、未消费、不重叠的 scope，控制提供方/年份/格式与相同真实成本预算；记录选择前特征和实际观察。在相同 B 下比较合格 B 外键/权重与跨源重叠，再核算最终 A 外实际 EED；来源先到先得不能当因果质量。通用来源另保留具名见证、已有馆藏原生枚举、有限新保管方探索三种对照，比较全链定位/获取/审核成本与收益。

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

- [ ] A：通用实际配置、D61/D64 生成器/固定依赖、可复核查询与版次元数据、Agent 真实筛选依据已登记；必要权威资产与精确历史范围保全。
- [ ] B：D140 旧 CDXJ 故障回归；未知 SHA-256、inspect、零/多记录、source_link、原生覆盖、整原件/包身份、版本兼容测试；期刊 TXT/OCR 旧新证据对照。
- [ ] C：通用和期刊自动发现均有真实未消费范围进入新生产；重放去重、冷却、实际授权与故障对账；不依赖 Windows 在线完成补给。
- [ ] D：三节点真实 RSS/磁盘、GCP I/O、RPC、实际离线恢复及权威结算冷备核验；旧新相同口径成本/收益报告；用户确认正式切换后按范围退役。
- [ ] E：Agent/自动/混合策略以独立系列和实际成本对照，报告非空、资格、B 外、净 EED、未定年及重叠，明确采用或保留原策略。
- [ ] F：至少一个来自新生产的具体诊断经过工作单、规则/代码、冻结对照、独立 QA 和生产采用；继续按真实收益接必要格式。

测试基线复用 tests/test_d140_frontier.py、test_d140_delivery.py、test_d140_pipeline.py、test_d140_local.py、test_d140_supply.py、test_d140_learning.py 及旧 test_source_supply_planner.py、test_source_discovery_integration.py、test_source_discovery_content_parity.py、test_source_catalog_pagination.py、test_source_page_discovery.py、test_source_research_inventory.py、test_source_relevance_intake.py，按实际改动增量补跨边界真实/合成回归。源数据、访问授权及未决成本与 fixture 隔离。报告所有实际未执行、失败、缺件与生产证据边界。

本次仅重整既有文档，未操作生产、执行新代码或宣称新增收益。开发从 A/B 实际交付开始，不再新增纸面架构。继承已有自主发现规模，继承证据语义，改善选源质量，以真实净 EED 和全链成本判断成效。
