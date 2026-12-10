# 把解析规则维护交给 Agent，并接回来源发现

本分支的规则维护单位是一个有具体来源依据、固定域与页面类型、可独立验收的任务。发现程序提供事实，维护 Agent 编写候选，固定程序验收与采用；实际抓取进程继续执行确定性代码。

新增接口位于 `parser_factory/tasks.py`、`workbench.py` 和 `research.py`。任务来源与采用收据保存在当前来源库；Agent 研究执行复用固定 RSIforme `1f3790a92b830afa62f332b0565835494eaeb38c` 的 `ResearchController`。没有新增模型服务、Agent 租约框架、抓取器或消费队列。

## 1. 真实接线与职责

```mermaid
flowchart TD
    D["来源研究与补给"] --> P["Pages / Catalog 与已有解析"]
    P --> S["来源候选与既有 intake"]
    S --> C["Worker 消费、审核与反馈"]
    C --> D
    P --> T["具体目标或诊断任务"]
    T --> A["维护 Agent 与训练搜索"]
    A --> Q["独立标签与发布验收"]
    Q --> R["按任务采用与保留页面重投影"]
    R --> P
```

| 负责者 | 输入、动作与交付 | 实际接口 |
|---|---|---|
| 来源发现 / 研究 Agent | 指出值得继续解析的具体来源对象、所需字段、现有提取缺口；登记域、页型、路径和完整 HTML 文档引用 | `request-task` / `tasks.request()` |
| 固定发现程序 | 在普通链接、结构化数据和原生 inventory 投影之后，为已经声明的任务范围补充少量新文档引用 | `Frontier.project_document_metadata()` → `tasks.note_document()` |
| Probe / Encoder | 先判断已有提取是否足够，诊断业务页与登录/挑战页；依据训练材料修改有限规则、解释字段主体和证据位置 | `prepare-task`、`training-check`；可接 RSI 训练搜索 |
| 独立 Quality | 独立核对标签，持有发布留出集，检查完整语义结果及反例 | `evaluate` / `compile` |
| Steward | 核对任务范围、现行版本、样本覆盖与通过的 QA；采用新版本并推进定向重投影 | `adopt-task` → 既有 `store.install()` / `project_changes()` |
| 既有消费与反馈程序 | 文件候选变更进入同一 intake、租约、Worker；消费结果和审核事实沿既有回流接口传播 | `source_file_changes`、`SourceQueue`、`SourceLinkHandoff`、`discovery_feedback` |

Catalog 的 JSON 响应继续由原生 `materialize()` / `parsed()` 处理。此版工厂接管的是完整 HTML 的规则投影，不把 Catalog JSON、原件二进制解析和页面规则混在一起。`source_strategy.py` 是保留 CDX/CDXJ 分片筛查，也不是模型调度器。

Catalog 和 Pages 的状态报告、心跳 `last_tick` 均增加 `parser_agent_tasks`。它是请求、诊断、重验与采用的元数据摘要；不会读取页面正文、启动模型或把待维护任务计成活跃 HTTP 工作。没有规则和显式任务的普通页面不会建立任务表。

## 2. 什么问题交给哪个 Agent

| 已有事实 | 任务或处理路径 | 判断依据 |
|---|---|---|
| 当前规则出现 `failed_contract` | `triage_rule_input` | 绑定规则 revision、错误、失败页和旧成功页；先判断输入是否仍是业务页 |
| 当前引擎与旧规则验收身份不一致 | `revalidate_rule` | 依据已采用版本及引擎身份，不归因为网站改版 |
| 发现侧声明具体提取目标并提供完整 HTML | `assess_rule_gap` | 明确 scope、goal、文档和 evidence；已有提取摘要作为上下文 |
| 已配置检索配方耗尽 | 来源研究 / 补给 Agent | 扩展具体来源和操作；配方耗尽不是所有来源耗尽 |
| 原件 intake 返回 `parser_required` | 原件格式适配器维护 | 检查 ISO、PDF、Help 等实际格式绑定 |
| robots、401/403/429、传输错误或截断 | 抓取与访问路径 | 保留实际响应状态、访问边界和重试节奏 |
| 日期主体、内容时期或网站资格不明 | 来源证据审核 | 保留具体对象和原文依据，按现有 inspect / review 机制继续 |
| 合法空页、零新候选、队列暂空或零 EED | 读取具体阶段的事实 | 单独这些计数不会自动产生 HTML 规则任务 |

HTTP 200 的登录页或挑战页也可能导致合同失败，因此派发的是输入诊断。原件已释放时记录缺样本；任务准备和重投影都不自动重新下载已消费原件。

新模板请求不要求先证明网站年度。它要求明确页面用途和提取对象；用途明确、有历史线索的原件仍可沿现有 `inspect` 入口取得内部依据。

## 3. 来源发现如何提出任务

发现 Agent 使用当前来源库中已经完整导入、仍有正文的 HTML 文档 ID，写出以下结构的请求。`evidence` 是请求者提交的具体依据；所称研究操作仍须由调用者引用真实记录。

工作单身份包含它所评估的 incumbent。相同 scope、goal、evidence 在相同 incumbent 下去重并合并有限样本；规则升级后同一问题可以产生新工作单。旧任务及 adoption ACK 保留，重放旧 ACK 不重新激活旧规则。旧格式 task ID 仅在 incumbent 一致时复用；取得写锁后重新核对当前规则与样本保留状态。实现及并发回归见[2026-12-10 状态边界修复](PROJECT_INTEGRITY_REPAIR_2026-12-10.md)。

```json
{
  "schema": "creeperman-parser-task-request-v1",
  "scope": {
    "host": "catalog.example.org",
    "page_type": "download-list",
    "path_prefix": "/records"
  },
  "goal": {
    "purpose": "从指定历史档案馆目取得具体文件链接及文件自己的覆盖时期",
    "requested_fields": ["url", "title", "temporalCoverage"]
  },
  "documents": ["实际来源库中的完整HTML文档ID"],
  "evidence": {
    "reason": "具体页面中的文件列表与现有投影之间尚缺什么关联或字段"
  }
}
```

任务身份由 scope、goal 和 evidence 决定。同一问题的新样本会合并为有界引用，不因每到一页就新建任务。后续同范围 HTML 在正常发现流程结束后自动补充，最多保留 5 个文档引用，不另存一份原件。无 factory 规则本身不构成错误，Agent 应先读取 `existing_extraction`。

```bash
python -m creeperman.parser_factory request-task --state path/to/sources.sqlite --request work/parser-request.json
python -m creeperman.parser_factory tasks --state path/to/sources.sqlite
python -m creeperman.parser_factory prepare-task --state path/to/sources.sqlite --task-id TASK_ID --out work/parser-agent/task.json
```

`TASK_ID` 使用前一条命令返回的真实身份。输入诊断和引擎重验直接从既有状态派生，无需另写新模板请求。

工作包包含目标、范围、现行版本、触发依据、原有提取摘要、脱敏样本、材料状态、交付合同和命令 argv。`input_digest` 绑定样本及其各自来源 URL；同一正文出现在不同 URL 时仍须分别验证相对链接。包中不包含发布留出材料，也不替标签作者生成期望答案。

## 4. 维护 Agent 的具体工作单

1. **先诊断任务。** 区分正常业务页、登录/挑战页、结构变化、引擎不兼容和现有提取已满足目标。记录可定位的观察。
2. **确认字段主体。** 明确链接描述文件、集合还是目录页；说明日期是内容覆盖、版次、出版还是保存时间。沿用 Discmaster 试点的主体区分。
3. **编写 `candidate_rule.json`。** 保持任务的 exact host、页型和路径；修复已有规则时保留规则 ID 并提升版本。优先结构化字段，字段路径保持条目局部。
4. **准备训练回归。** 已展示给 Encoder 的每份可用任务样本均属于训练材料，使用原始来源 URL 和独立核对的期望输出；不能再把它们当作发布 holdout。
5. **提交 `analysis.json`。** 至少包含 `task_id`、`input_digest`、`candidate_revision`、`field_subjects`、`changes`、`covered_states`、`remaining_gaps`。解释中的事实必须对应样本位置。
6. **交独立 QA。** 规则语言无法表达必要对象关联时，报告最小复现和引擎扩展需求；样本或标签不足时报告相应材料状态。完成前不扩大抓取范围、修改年份资格或改写历史结算。

训练自检单独运行：

```bash
python -m creeperman.parser_factory training-check --rule work/parser-agent/candidate_rule.json --corpus work/parser-agent/train/corpus.json
```

它只读训练正文和标签，返回独立的 `creeperman-parser-training-check-v1` 报告。缺输入或标签分别是 `needs_samples` / `needs_labels`；这份报告不能用于生产采用。

## 5. 交给已有 RSI 研究执行器

已增加训练搜索适配器。它将模型工作限制为一个 `candidate_rule.json`，冻结规则 ID/域/页型/路径、评价器、Creeperman 解析代码、必要依赖与训练语料。只在准备和研究阶段使用这些有限资产，页面运行路径不引入模型。

搜索目标是完整训练案例的精确匹配数：

$$
J_{\mathrm{train}}(r)=\sum_{i=1}^{N}\mathbf{1}\!\left[\operatorname{canonical}(F_r(x_i))=\operatorname{canonical}(y_i)\right].
$$

这里 `valid=true` 表示候选是范围内的合法有限规则，且冻结训练评分完整执行。一个尚未提取正确结果的初始规则可以是 `0/N` 的有效基线。`ResearchController.finalize()` 会重新确认同一搜索合同；发布另要求训练和独立留出案例全部精确通过。

在 Linux 研究节点安装准备依赖，并使用仓库 CI 相同的 RSIforme 固定版本：

```bash
python -m pip install -e ".[source,research,test]"
git clone https://github.com/Qesire/RSIforme.git work/rsiforme-reference
git -C work/rsiforme-reference checkout 1f3790a92b830afa62f332b0565835494eaeb38c
python -m pip install -e work/rsiforme-reference
python -m creeperman.parser_factory.research prepare --rule work/parser-agent/candidate_rule.json --corpus work/parser-agent/train/corpus.json --task-id TASK_ID --program work/parser-agent/program.json --rsiforme-root work/rsiforme-reference --out work/parser-agent/research
rsiforme research-run --store work/parser-agent/research/store
rsiforme research-finalize --store work/parser-agent/research/store
```

若已有固定版本 checkout，直接复用。`program.json` 使用已有 RSI 程序合同，至少提供显式 `worker.argv`；可配置 `budgets`、`lanes` 和 `instructions`。Worker 可使用 RSI 支持的 `{workspace}`、`{handoff}`、`{proposal}`、`{schema}` 占位符，读取工作目录中的 handoff，按既有 proposal schema 提交 `evaluate` 或 `stop` 决策。模型和授权继续由实际维护 Agent 的运行环境提供；准备命令不会自行启动它。

准备命令实际测量基线并调用 `ResearchController.initialize()` / `prepare()`，返回 `store`、首个候选工作区和确认后候选的路径。后续使用同一 store 的 `research-run` 和 `research-finalize`，不重建 store 来重置预算。确认后的候选仍须执行下一节的发布验收。

**候选路径必须随研究结果切换。** 使用 RSI 时，后续三条发布命令的 `--rule` 应替换为 `research.json` 返回的 `confirmed_candidate`，本例通常为 `work/parser-agent/research/store/research/confirmed-source/candidate_rule.json`；不能继续验收工作包目录里的初始规则。`--task-id` 始终使用来源库返回的原任务 ID。独立研究的默认 `parser-<rule-id>` 不能代替这个绑定。

固定 RSI 执行器在 POSIX 环境验收；Windows 可执行任务准备、规则 QA、采用和普通发现流程。冻结依赖包含本机 Python ABI 与原生库，研究资产绑定准备时的 Python/platform，不声称可直接搬到另一系统执行。研究目录是有限实验资产，不是生产原件保管库。

## 6. 验收后怎样回到发现与消费

独立 Quality 持有未暴露的发布语料，执行：

```bash
python -m creeperman.parser_factory evaluate --rule work/parser-agent/candidate_rule.json --corpus work/parser-agent/train/corpus.json --holdout private/release/corpus.json --out work/parser-agent/qa.json
python -m creeperman.parser_factory compile --rule work/parser-agent/candidate_rule.json --corpus work/parser-agent/train/corpus.json --holdout private/release/corpus.json --out work/parser-agent/builds
python -m creeperman.parser_factory adopt-task --state path/to/sources.sqlite --task-id TASK_ID --rule work/parser-agent/candidate_rule.json --receipt work/parser-agent/qa.json
```

`adopt-task` 校验仍然是同一任务范围和现行规则，要求 QA 明确覆盖全部可用任务样本的 SHA、来源 URL 和训练身份。旧任务不能覆盖之后已采用的新版本。同一候选重复采用返回已有结果；有界重投影未完成时返回 `adopting`，再次采用同一候选或沿普通 Pages/Catalog 周期推进。采用只消耗该规则的待重投影项，其他规则的积压继续由原服务处理。

输出继续走 `observe_many()` → candidate witnesses / `source_file_changes` → 既有 `SourceQueue.intake()`。目录关系、同源页面、元数据详情与分页继续走已有路由，不另建交付口。后续 `SourceLinkHandoff` 回流原件中的链接，`discovery_feedback` 回流已完成消费与审核事实。

| 证据 | 可以说明什么 |
|---|---|
| QA 全通过 | 当前规则与本次独立标注合同一致 |
| `adoption.state=adopted` | 已采用指定版本，任务样本重投影完成；正文不可用时另有未核实标记 |
| `projection.records / witnessed_candidates` | 本任务文档中、该规则版本实际产生的记录及候选见证；不是全库增量 |
| intake `enqueued` | 候选已变成消费队列中的任务 |
| Worker `claim` | 实际取得任务；尚不能说明原件已解析完成 |
| 已提交 parser、审核与结算 | 分别说明消费完成、资格依据和扣除完整 B / 最新 A 后的净贡献 |

回退仍只影响之后采用哪个解析器。历史见证、资格或结算的错误需要按既有版本和证据位置重审。

## 7. 一条命令验收发现衔接

```bash
python examples/parser_factory/agent_demo.py --out work/parser-agent-discovery-rehearsal.json
```

该演练使用公共构造样本和独立写出的标签，执行具体来源任务 → 3 份同范围样本 → 工作包与训练自检 → 独立发布 QA → 按任务采用 → Pages 重投影 → 原有 intake / claim。模型调用和网络请求均为 0；候选使用随附规则，不能把此演练称为模型自主发现或生产恢复。临时原件、数据库和构建完成后释放，只保留小量工程报告。

RSI 专用测试另行验证 `0/1` 初始规则 → 脚本测试 Worker 修复 → `1/1` → 新鲜确认，并有日期主体错误、范围扩大、缺依赖和留出隔离的反例。测试 Worker 验证的是真实控制器协议，不是模型能力评测。

实现边界和实测结果分别见[规则工厂说明](PARSER_RULE_FACTORY_2026-12-07.md)及[本轮接线收据](../audit/engineering/parser_agent_handoff_20261207.json)。

### 跨平台续验发现的既有退出缺陷

本轮 CI 暴露了 InstallShield 截断流附近的 Windows 原生异常。核对固定 `dclimplode 0.0.1.0` 源码及真实解码器后，确认未结束输入的默认析构不能可靠等待 Windows 原生线程退出。现在所有提前退出路径都会结束解码器输入并等待线程回收，原有截断、超限及读写错误仍向上传递。回归使用真实解码器，覆盖截断以及读取、报告、大小和资源预留失败；旧实现的 6 个对照案例均因解码器尚未结束而失败。

同时修正 Hub 大请求负例：普通路由按请求头提前拒绝超额长度，测试直接核对该行为，避免继续发送正文与服务端关闭连接发生竞争。Windows CI 输出正在执行的测试名称，以便后续原生异常定位。首次失败、上游源码身份、线程实测和验证范围保存在[CI 续验收据](../audit/engineering/parser_agent_ci_followup_20261207.json)；原始不完整崩溃栈不被写成唯一根因的完整证明，最新远端结果以 PR 检查为准。

## 2026-12-10 正文规则补充

本文件的 HTML 工作单与 `adopt-task` 约定继续有效。正文规则现通过 `prepare --rule`、`training-check`、`evaluate`、`compile` 及 `adopt-text` 接到已有来源任务；训练/留出分离、真实字符定位和 RE2 约束见[正文工厂续修](TEXT_RULE_FACTORY_REPAIR_2026-12-10.md)。`adopt-text --queue` 使用来源 Hub 目录，仅更新从未领取的现有任务。它不把 HTML 活动规则表变成另一套原件队列。
