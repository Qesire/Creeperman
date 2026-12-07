# 编译期生成规则，运行期确定性解析

分支：`feat/deterministic-parser-factory`。最初从 `4b43745d4a59fcd796dfb2e1fcebbdb9b89d8d3f` 开发；交付前已对齐 `main` 的 `a1d6d12924a4ab577d9114efd86e090de92a4161`，并重新执行整套离线回归。

本分支把 Agent 的工作放在规则编写和修复阶段：读取少量页面状态、选择字段及其出处、提出规则；固定程序负责全量标签比较、编译、版本采用和实际解析。已接入现有 Pages / Frontier 和来源队列。初始没有任何已激活的生产域规则，公共示例只绑定 `catalog.example.org`。

## 1. 对 Creeperman 的实际作用

当前任务需要从馆目、历史期次、finding aid 和文件列表取得**明确的来源对象、实际链接、对象自己的时期字段和原文位置**。这套工厂减少新增模板与改版模板的重复编码工作。下载、robots、Range、租约、内部记录试解析、原件回收、网站年度裁决和 B/A 差集继续走已有实现。

实际接入顺序为：

```text
Pages 得到 HTML → import_document_bytes → project_document_metadata
→ 已采用的域/页面类型规则 → observe_many → source_candidates
→ 现有 source_jobs / inspect / source_worker → review / settlement
```

失效分支把失败原因和少量文档引用写入修复队列。`prepare-repair` 能取仍保留的新失败页面与旧成功页面，构成下一次 Agent 编写任务。规则运行阶段没有模型、远端 JSON context、网络查询或任意 Python 代码执行。规则编译生成普通 `parser.py` 入口；其依赖是项目的确定性解析引擎及已有解析库。

`metadata_date`、`metadata_modified`、`temporalCoverage`、`edition_date`各自保留出版、修改、内容覆盖和版次含义。通用抽取的所有资源仍是 `historical_year_verified=false`、`qualification=not_evaluated`；目录年份不会自动赋给页面的全部外链。既有目录资格编译和保留结果重审仍由 `source_directory_rules` / `source_retained_review` 执行。

## 2. 四个角色和实际产物

| 角色 | 输入与职责 | 可检查的产物 |
|---|---|---|
| Probe | 查看不同状态的训练页面；优先确认结构化字段及其主体 | `prepare` 输出中的 `embedded_data`、DOM、标签及字段位置 |
| Encoder | 为一个 exact host / page_type 编写有限规则和明确 lookup 表 | 独立 `rule.json`；运行时不访问 Agent |
| Quality | 使用独立标签与单独提供的 release holdout 执行验收 | `qa.json`：完整输出比较、规则/引擎/语料身份、分组及结果摘要 |
| Steward | 将通过验收的版本编译并采用，处理回退与定向重投影 | `rule.json + parser.py + qa.json` 不可变构建；SQLite 激活记录 |

`prepare` 和 `prepare-repair` 输出可以交给现有 ChatGPT/Codex Agent。进一步的[Agent 维护接线](PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)已加入来源任务、`prepare-task`、训练自检、固定 RSI `ResearchController` 接口及 `adopt-task` 结果回写。研究准备真实冻结和测量训练基线，实际模型 Worker 使用显式运行配置；本分支没有配置常驻模型服务、自动 PR 合并或生产发布。Agent 生成候选后仍须执行独立发布验收。

## 3. 规则范围与字段语言

参见可运行的[域规则](../examples/parser_factory/catalog.example.org/download-list.json)。规则定义 `id`、`version`、`host`、`page_type`、`path_prefix` 和有序 `channels`。可选 `path_template` 允许字面路径段和 `{integer}`，例如 `/browse/{integer}` 会排除下层 ISO/member 页。一个规则的域、页型和路径范围在采用后固定；改范围使用新 ID。规则内容变化提升版本，内容摘要同时绑定引擎版本。

| 通道 | 实现 | 合同 |
|---|---|---|
| `structured` | 复用现有 extruct / schema.org / DCAT 投影 | `required_kinds` 指定完整目标类型；默认须有 `file_descriptor`，只有集合摘要时继续下一通道 |
| `json_script` | JSON 解码，按 `script_id` 或 `script_type` 选择 | `items` 使用 JSON Pointer，`*` 展开数组；字段指针相对于单个 item |
| `xpath` | 缓存编译后的 lxml XPath | items 选条目；字段只能使用条目内路径、数字下标、局部属性存在/等值条件 |

通道是**有序替代方案**。第一个满足契约的通道提供这一模板的完整目标集合；并不把不同数据源猜测拼接。缺 items 可以尝试下一通道；已经选中条目但缺必需字段、字段多义或 JSON 损坏，直接报告失败，防止降级选择器悄悄取错内容。真实模板若需要 JSON 与 DOM 联合推断，应显式设计对象关联，不能用此版的 fallback 冒充 join。

常用字段为 `url`、`title`、`description`、`format`、`size`、`record_id`、`temporalCoverage`、`metadata_date`、`metadata_modified`、`edition_date`、`page_edition_date` 和 `version`。`edition_date` 描述目标 item；`page_edition_date` 仅进入以响应页面为主体的 `parser_context_claims`，不会成为链接目标的日期。`required=true` 才要求非空；可选 JSON `null` 按缺值处理。`lookup` 只做明确列出的字符串映射，未知值报告失败。没有自动补日期、猜主机或修改价格/单位的通用推断。

DOM 相对链接遵循页面第一个 `<base>`；JSON script 中的相对链接使用响应 URL。JSON-LD 的别名、引用、冲突继续使用原实现。跨脚本合并对象在工厂输出中绑定全部本地 JSON-LD 脚本的位置和摘要，日期位置指向明确的 graph 范围，不伪称字段都出现在首个声明脚本。

合法零记录须有明确的空态：页面 `empty_xpath`，或 JSON 通道的 `empty_items` 指向 items 的空数组。登录页、模板丢失、必需字段缺失、重复资源身份、超过输入/输出资源限制或 HTML 深度截断都报告 `failed_contract`。一条坏记录不会让部分成功结果冒充整页成功。

## 4. 先跑可复现的工程演练

Python 3.11+；在仓库根目录安装已有依赖：

```bash
python -m pip install -e ".[source,test]"
python examples/parser_factory/demo.py --out work/parser-factory-demo.json
```

演练使用公共构造样本，执行：编译与实际标签验收 → 激活 → 正常页解析 → 改版页失败 → 相同失败页去重 → 新旧修复包 → 新版完整验收 → 两页定向重投影 → 回退检查 → 重新采用修复版。全部运行禁止网络；临时数据库、快照副本和构建目录在完成后释放，只保留小量报告。

初始案例为 3 个训练样本、7 个评估样本；修复后为 4 + 7。这里的 `holdout` 是验证分组机制的**公开构造样本**，不能作为真实隐藏评测或整站精度证明。报告中的 `net_new_eed=null`，不改变历史贡献账本。

## 5. 命令行操作

完整示例路径固定，以下命令在 Windows 和 Linux 的终端中均可单行执行：

```bash
python -m creeperman.parser_factory prepare --corpus examples/parser_factory/catalog.example.org/corpus.json --out work/parser-factory/authoring.json
python -m creeperman.parser_factory evaluate --rule examples/parser_factory/catalog.example.org/download-list.json --corpus examples/parser_factory/catalog.example.org/corpus.json --out work/parser-factory/qa.json
python -m creeperman.parser_factory compile --rule examples/parser_factory/catalog.example.org/download-list.json --corpus examples/parser_factory/catalog.example.org/corpus.json --out work/parser-factory/builds
python -m creeperman.parser_factory activate --state work/parser-factory/demo.sqlite --rule examples/parser_factory/catalog.example.org/download-list.json --receipt work/parser-factory/qa.json
python -m creeperman.parser_factory status --state work/parser-factory/demo.sqlite
```

`compile` 返回实际构建目录。生成的 Python 入口检查当前规则/引擎身份；引擎变化要求重验，不能把新执行行为归于旧验收收据。所有内容通过后才生成构建，同版本目录不覆盖写入不同产物。

对真实域，先制作该域自己的规则和标注语料，用其通过的 QA 收据替换示例文件，再对**实际 Catalog / Pages 使用的源库路径**执行 `activate`。这里的 `demo.sqlite` 只是隔离演练库；不能把成功写入新建演练库解释为生产规则已经生效。

```bash
python -m creeperman.parser_factory repairs --state path/to/sources.sqlite
python -m creeperman.parser_factory prepare-repair --state path/to/sources.sqlite --rule-id your-rule --out work/parser-factory/repair.json
python -m creeperman.parser_factory replay --state path/to/sources.sqlite --limit 128
python -m creeperman.parser_factory rollback --state path/to/sources.sqlite --rule-id your-rule --revision previously-passed-revision
```

`activate` 原子切换所指定源库中的版本，未来页面读取已采用版本；同一页面的一次执行固定版本。Catalog 与独立 Pages 维护周期消费定向重投影队列，也可以显式运行 `replay`。其他节点如维护独立源库，需要分发相同构建并分别采用；此版没有伪装成跨节点瞬时同步发布。

## 6. 标注与独立评测

语料清单模式是 `creeperman-parser-corpus-v1`。每个 case 包含 `id`、`group`、`split`、`input`、`source_url`、`expected`；路径相对清单。`corpus_kind` 明确是 `synthetic_fixture` 或 `recorded`，`labeler` 记录标注来源。

Expected JSON 的形式为 `{"status": "ok", "records": [...]}`。其内容应由具体页面和独立标注得到。`runtime.oracle_result` 比较完整语义记录，仅去掉调度分数、词面年份摘要和由收据另行绑定的规则身份字段；保留 URL、所有日期语义、主体、上下文和证据位置。缺字段、错字段、额外记录、错位置及布尔值与整数混淆都会失败。合法空页、范围不匹配、应拒绝页也必须精确匹配预期。

可以将发布盲样本放在不提供给 Encoder 的独立目录：

```bash
python -m creeperman.parser_factory compile --rule work/rules/site.json --corpus work/train/corpus.json --holdout private/release/corpus.json --out work/parser-factory/builds
```

`prepare` 只读取训练正文和标签，导出前拒绝已知的跨 split 输入/标签路径交叉；`evaluate` 再检查样本组和正文摘要不交叉，并要求两组都有正例。程序无法证明某个 Agent 从未见过某个文件；真正的隐藏性由独立目录权限、进程上下文和评估者保障。已用于修复的失败页转为训练/回归集，release holdout 由独立评估者补充，不能继续自称隐藏。

此版提供严格数据合同和精确 oracle，沿用项目现有 schema 实现，没有再新增 Pydantic 依赖。Pydantic 等类型校验器也不能替代页面事实及字段归属的独立标注。

## 7. 存储、失效与历史纠错

正常解析只新增该规则的版本引用、输出证据和执行状态。修复事件按 `(rule_id, revision, failure)` 归并，每项最多保留 3 个文档引用，重复执行同一原文不累加事件。不另建原件库，不改变现有消费后回收策略。

训练/修复包默认最多 5 份样本、单页 8 MiB、整个包 2 MiB。先取结构化 JSON，再清脚本/样式/SVG，保留页脚和相关邻文；表单值与明确密码、token、cookie 等字段脱敏，并列出处理记录。输出材料仍须按来源检查正文或 URL 中的特有敏感值。这些上限只管 Agent 样本包，不限制全网生产请求总量。

修复取样只能使用仍保留的页面。正文已释放就报告 `unavailable`，不为补测试自动重新下载已消费原件；可在下一次正常授权抓取中选择小量代表性样本。发布后的必要回归快照应只保留脱敏、最小化的结构片段及独立标签。仓库随附的全是构造样本。

**版本回退控制之后使用哪个解析器。它不会撤回旧版本已经进入下游的历史见证、资格或结算。**发现旧规则事实错误时，需按具体规则版本和证据位置重审其影响记录；不能以一次热切换宣称完成历史数据纠错。引擎变化时，旧规则标记 `requires_revalidation`，普通页面解析继续。

## 8. 验证和下一步实际收益

`tests/test_parser_factory_runtime.py`、`tests/test_parser_factory_workbench.py`、`tests/test_parser_factory_store.py`覆盖抽取反例、严格标签、隐藏材料边界、修复取样、真实 Pages/Frontier/SourceQueue 接入、失败隔离、版本回退和原件释放。现有 CI 的 Linux、Windows 全套回归会包含这些新增测试，Temporal 保留原有执行器 smoke；本轮实测与结果见[工程收据](../audit/engineering/parser_factory_20261207.json)。

本轮还从既有原件中找到三份 Discmaster 馆目页，字节和摘要均匹配旧获取收据。已实现[真实域候选](../examples/parser_factory/discmaster.textfiles.com/README.md)：两页训练、一页独立手标评估，三页精确匹配，编译入口再次匹配。原件及独立标签单独交付，公共仓库只保留规则、构造伴随回归与[真实回放摘要](../audit/engineering/parser_factory_recorded_holdout_20261207.json)。第三页在早先材料盘点时曾局部曝光，因此这里只称独立标签回放，不称完全未见盲测。

该试点发现过一个仅靠输出一致性检验无法发现的语义问题：单盘馆目指向的 Archive.org item 可能包含多盘，馆目版次不能成为整个目标集合的年份。v2 将它改为以 Discmaster 页面为主体的 `page_edition_date`；旧版通过情况和修正依据保留在审计中。未知版次标记仍需新增标签，不宣称三页覆盖整站；该真实规则未激活到生产。

之后优先从仍有可用样本的历史期次目录、馆目页或明确文件列表扩展。Internet Scout 的历史期次是候选之一，当前没有拿到可用的同模板真实样本。最先记录：精确字段/位置通过率、规则失败率、实际新增可消费来源、解析时耗和样本保留字节；最终以完整 B / 最新 A 结算后的净贡献衡量价值。这里尚无生产吞吐提升或新增 EED 测量。

## 参考依据

- [Hugging Face：Scaling Swarms to Thousands of Agents](https://huggingfaceswarms-scaling-swarms.hf.space/)：角色分工、独立评估和合并后回归。规模是作者报告，不作为本分支正确性依据。
- [PyBot 官方仓库](https://github.com/huggingface/pybot)：作者报告约 640k 行规则代码和 550k 行自写测试；本分支复用机制，不追求代码数量。
- [extruct](https://github.com/scrapinghub/extruct)：复用已有嵌入结构化数据提取。
- [Schema.org temporalCoverage](https://schema.org/temporalCoverage)、[datePublished](https://schema.org/datePublished)：内容覆盖时期和作品出版时间的不同含义。
- [Pydantic Models](https://docs.pydantic.dev/latest/concepts/models/)：类型/约束验证与事实判定的不同层次。
