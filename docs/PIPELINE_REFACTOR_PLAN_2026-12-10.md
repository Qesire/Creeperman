# Creeperman：原件读取、统一提取与 EED 证据链重构计划

**日期：** 2026-12-10（UTC+8）

**状态：** 本文保留修复前固定版本审计与规格。后续运行代码修复、实际验证及未完成范围见 [实施记录](PIPELINE_REPAIR_IMPLEMENTATION_2026-12-10.md)；部署和线上验收仍未执行。

**代码基点：** `e5bc750ae57b78be0ec987da3251531f6b2bc87e`。新分支 `refactor/evidence-pipeline-plan-20261210`。

**本轮决策：** 用共享提取内核、显式证据资格合同和可恢复读取状态，替换相互分叉的入口逻辑。继续使用现有来源队列、provider 预算、Agent 规则发布和中央结算。

本计划细化并调整 [12 月 9 日总集成方案](INTEGRATED_IMPROVEMENT_PLAN_2026-12-09.md) 的读取、提取、证据审核优先级。已有吞吐、来源操作和补证接线按当前代码保留；旧计划中的“尚未实现”须按本次基点重新核对。这里没有新增生产 EED，没有修改任务书、历史结果或已关闭来源范围。

## 1. 判断依据与本次实际完成范围

用户报告，截至 18:47 的半小时内发生 26 次旧租约相关续读失败、10 次经典 Mac HFS 不支持事件，19 项成功提交全部待补证。本次未读取这些生产收据；26 和 10 是事件数，不能直接解释为不同任务数，生产部署 SHA 也未核验。应按第 9 节逐单归因。

本次实际完成：

- 对固定代码执行 16 组合成 URL 输入，复现正式 HTML/TXT 漏提、截断链接、inspect 分块假主机和编码丢失。
- 对实际资格函数执行 13 项合成探针，确认入口的 profile 差异、普通 HTML/TXT 目录资格缺口及主机完整性行为。
- 执行已有读取/租约恢复测试：11 项通过、47 项未选；另 1 项经典 HFS 不支持分类测试通过。后者没有测试 HFS 正文读取。
- 核对任务书与更新日志原件、现有规则/补证/结算代码，核查经典 HFS 组件的实际支持范围。

公开工件全部使用合成输入。诊断探针成功退出表示“完成现状测量”，不表示被测缺陷已修复：

| 工件 | 用途 |
|---|---|
| [提取诊断脚本](../audit/engineering/diagnose_extraction_contract_20261210.py) / [实测结果](../audit/engineering/extraction_baseline_20261210.json) | 16 例当前行为，可离线重放 |
| [资格诊断脚本](../audit/engineering/diagnose_evidence_profiles_20261210.py) / [实测结果](../audit/engineering/evidence_profile_baseline_20261210.json) | 13 项局部谓词，不代替完整来源绑定与结算 |
| [机器可读重构规格](../audit/engineering/pipeline_refactor_spec_20261210.json) | 状态、合同、工作包、验收门及事实边界 |
| [本轮验证记录](../audit/engineering/pipeline_refactor_validation_20261210.json) | 实际执行与未执行范围 |

### 1.1 方法快照

| 材料 | 固定身份 |
|---|---|
| 代码 | `e5bc750ae57b78be0ec987da3251531f6b2bc87e` |
| [主任务书](competition/Internet_Digital_Ark_Project_1020_Update.docx) | SHA-256 `579f36ac222c435dfdc51230f085aa43f11135c92ddcf8a2311e7fca26884aa4` |
| [更新日志](competition/Update_Log.docx) | SHA-256 `e4188199b928ecdc4105c9b22a96c323237f69b3638e25c720f4d6888c76fc68` |
| 现行解释 | [来源与审核口径](SOURCES_AND_AUDIT.md)，保留 WHOIS 前后条款冲突 |

下文 `Pxxxx` 为 `word/document.xml` 正文段落的顺序定位符，空段落也计数；不是 Word 页码或新增条款号。正式条款节名优先。

## 2. 已复现的故障与结构性根因

### 2.1 当前行为

| 合成输入 | 正式解析 | inspect | 后果 |
|---|---|---|---|
| HTML `<a href>` | observation 与 source_link 均有 | 可识别 | 已有正确能力须保留 |
| HTML 可见正文完整 URL | 两类输出均无 | 可识别 | 试解析与正式结果分叉 |
| HTML 可见正文 `www.` | 两类输出均无 | 可识别 | 同上 |
| TXT 完整 URL | 只有 source_link | 可识别 | 未进入主机 observation、签名和审核 |
| TXT `www.` | 两类输出均无 | 可识别 | 漏提 |
| TXT `https://split.example.\norg/path` | 截断 source_link；相同 HTML 可见正文无输出 | 两者均有截断 hostname | 错候选污染后续补证 |
| TXT 大写 `HTTPS://` | 漏提 | 可识别 | 词法规则不同 |
| URL 横跨 65,536 字符读取边界 | source_link 完整 | 同时产生截断主机和完整主机 | 未等 token 完结就发出观察 |
| HTML 内联标签拆开 URL | 漏提 | 漏提 | 文本节点边界处理错误 |
| script 内 URL | 无正文输出 | 计入正文线索 | 非可见通道混入正文 |
| 声明 UTF-16 的 BOM TXT | 漏提 | 漏提 | TXT 路径固定 UTF-8 |
| 声明 Windows-1252 / MacRoman 的 TXT | ASCII URL 存在，上下文乱码 | 同样损坏上下文 | 日期、标题、条目关系可能丢失 |

这些用例没有对应的正式 rejection 或 inspect coverage gap。独立 EOF 尾点不能一律判错：它可能是合法 DNS 根点；上述截断结论来自可见的后续换行内容。MacRoman 文本解码和经典 HFS 文件系统读取是两个独立问题。

### 2.2 必须替换的五套入口

| 当前代码 | 替换边界 |
|---|---|
| `source_execution._html` / `extract.References` | 只负责 HTML 事件、属性、可见文本和定位；统一内核生成 occurrence |
| `source_execution._text` | 删除独立起始正则、UTF-8 硬编码与仅链接输出，改用共享增量解码/提取 |
| `extract.text_clues` | PDF、Help、CSV 等兼容适配器，转调共享内核 |
| `source_native_trial._Observer.text_observer` | 删除独立 regex + 512 字符尾部猜测；消费同一 finalized occurrence 流 |
| `source_frontier.document_links` | 消费 occurrence 的来源边投影；来源扩展资格另由发现策略决定 |

现有 `parser_factory.text_rules` 是第六条可改变语义的路径。已采用规则现在可替换通用 TXT 分支；重构后通用提取始终执行，有限 DSL 只补充记录边界、语义角色和日期事实。规则错误或不适用不能抹掉通用 URL。

还有两个后继接口断口：`CaptureEvidence._suggest` 虽接受 `literal_www`，却要求字符串 `original_url`；裸 `www.` 正确保留的 `original_url=None` 因而无法提出查询。DSL 的 `text_rule_reference` 又不在该入口白名单。补证路由应按明确语义角色与查询假设消费统一事实，替换解析器专用 kind 白名单。

## 3. 目标结构：事实连续、职责分开

```mermaid
flowchart TD
    R[原件读取与视图覆盖] --> E[共享解码与提取]
    E --> F[可定位的观察事实]
    F --> Q[版本化证据资格]
    Q --> S[中央 B/A 差集与 EED]
    R --> W[类型明确的后继工作]
    E --> W
    Q --> W
    W --> R
    W --> Q
    S --> D[来源收益与发现反馈]
    D --> W
```

这是现有模块的边界调整，不增加第二个任务系统。`source_jobs`、lease token、网络意图/许可/收据、现有 evidence task、规则 release/adopt、`source_settlement` 继续各司其职。现有 capture review→settlement→来源归因已经存在，应接入统一合同。

### 3.1 五份合同

| 合同 | 输入与输出 | 关键不变量 |
|---|---|---|
| `ByteSource / ReadOutcome` | 对象版本、范围许可 → 字节、覆盖、下一读取动作 | 同一流不得混入不同 ETag/版本；预算结束不是 EOF；必要换租约不能伪装解析错误 |
| `DecodedEvent / LinkOccurrence` | 字节或带定位的文本事件 → 原文片段、精确主机、通道、重建记录 | 分块不改变结果；未完 token 不发布为完整主机；假设不倒写为原文 |
| `EvidenceFact` | occurrence、原生记录、版次材料 → 日期/主体/关系等事实 | 提取器不授予年度资格；日期具有 subject、semantic、precision 与 scope |
| `QualificationDecision` | 事实 + 已审核 profile + 解释版本 → 判定、条款、缺口、动作 | 相同事实与同一 profile 在所有入口结果一致；逐项解释取代 `None` |
| `Settlement / Feedback` | 合格 exact-host/year + 当前权威 B/A + 固定模型 → 净量、来源信用 | 中央幂等；重复合格证据不能重复得分；未知或未完成不等于零收益 |

建议新模块放在 `src/creeperman/extraction/` 与 `src/creeperman/evidence/`，读取状态留在现有 inspection/worker 模块。模块名是实施建议，本 PR 不创建空壳运行代码。

`LinkOccurrence` 最小字段：来源版本、carrier/member/view/fork/page/record 定位、原文片段及跨度、原始 scheme、规范化精确 hostname、提取通道、解码依据、重建轨迹、歧义与状态、日期事实引用、extractor revision。位置是有类型的：PDF 用页/文本跨度，结构化数据用记录/字段；只有可证明时才给原始字节偏移。完整原件 hash 可用时绑定；有预算的部分读取使用既有对象版本/范围收据身份，不为建立事实强制先下载整件。

hostname/observed_url 在未完结或歧义状态可为空；歧义候选放 alternatives，不能选择截断主机作为事实。相对属性保留 raw reference 与 base/replay 绑定依据，resolved_url 作为有来源依据的派生字段。FTP、DOI 等已有资源标识保留独立的 source identifier/source edge 类型，不强塞为 HTTP 网站 observation，也不套用其 hostname-year 资格。

同一 URL 在 href 与正文各出现一次，保留两个 occurrence 及定位。调度在下游合并同一 exact-host/year 工作。裸 `www.example.org` 可有 hostname，`observed_url` 仍为空；后续 `http://www.example.org/` 只能存为带 `assumed_scheme` 的 query hypothesis。

## 4. 共享提取内核：先修基本正确性

### 4.1 确定性算法

1. **增量解码。** 使用标准库 incremental decoder。明确 BOM、声明编码、来源 profile 编码与回退优先级；相互冲突或解码器实际插入替换字符产生 decode 诊断，保留有效上下文，不能仅搜索 U+FFFD 判错。Windows-1252/MacRoman 解码成功也不证明选对编码，缺依据时记录不确定性。UTF-16 的半个码元和多字节字符可跨读取块。字符计数与字节预算分开。
2. **结构事件。** HTML 保留 href 等属性引用和可见文本通道；内联节点允许连续文本，块级边界/换行具有类型。script/style/注释进入单独通道或按明确策略忽略，不能伪装可见正文。JSON-LD 等若有任务价值由结构化适配器处理，不先全部删除。
3. **URL 状态机。** 正则识别起始候选，状态机等待 token 真正结束；read chunk 结束不构成 token 结束。覆盖 http/https 大小写、裸 `www.`、标点和合法尾根点。最终主机仍由已有 `core.host/url_host` 校验，不能把 `urlsplit` 当完整验证器。
4. **跨行恢复。** 明确的排版软换行/内联节点拼接保留原片段与变换；含糊跨行保留 alternatives/ambiguity。行尾连字符可能属于 URL，不默认删除。识别为续接候选后，截断前缀不得先进入 accepted observations。
5. **投影。** 从同一个 occurrence 生成 observation、来源边或查询候选；角色决定是否可成为原件发现任务。新增文字 URL 不直接授权网络抓取或授予年度。
6. **一次流处理。** inspect 只改变预算和保留上限，不改变提取语义。通用内核与已采用 DSL 消费同一解码事件；不为两条路径把大文件重复全读或整件建 DOM。

保留已有 HTML 相对引用、`base` 与归档 replay URL 还原行为。原文属性 occurrence 的完成与目标绑定分开：base 尚未确定时，目标保持待绑定；晚出现的 base 不能造成先后发布两个不同主机。必要引用状态可受限缓冲/溢写，不能用一次读取为由提前猜主体。现有 FTP/DOI 来源边继续通过独立标识投影输出。

RFC 3986 §3.1 / Appendix C 说明 scheme 大小写、排版换行和连字符歧义。Python `HTMLParser.handle_data` 同样会收到 script/style 内容，因此“扫描全部 handle_data”也不足以得到可见正文。见第 12 节原始资料。

### 4.2 验收不变量

对同一字节串 `x` 及任意分块 `x = c1 … cn`：

`finalize(E(x)) == finalize(E.stream(c1, …, cn))`。

比较包括完整主机、通道、原文定位和重建状态；不能只比较总数。inspect 与 formal 在共同完整覆盖范围内得到相同已完结 occurrence，未结束尾部均为 pending。正文读取中断、保留上限、decode 失败分别说明覆盖，不报完整零提取。

对已经识别的候选起点记录 `accepted + rejected + ambiguous + pending` 及原因；这只能检查已识别候选的去向，不能证明从未被识别的字符串全部召回。召回率仍由独立标注夹具和留出集测量。

## 5. EED：将规则编译成证据谓词

### 5.1 自动化的边界

主机身份、逐年关联、来源/文件定位、已批准字段含义、B/A 去重与权重均可确定性执行。来源权威、目录版次、字段是否真正表示网站存在，必须先形成经复核的来源合同。Schema 能保证字段和类型，不能单独证明“这条文字说明这个网站在 1998 年存在”。

对主机 `h` 和年份 `y`：

`Qualified(h,y) = HostIntegrity(h,y) ∧ ProvenanceOK ∧ ∃ approved_profile(all_required_facts_satisfied)`。

路线之间是“至少一个充分证据组合”，路线内部是“必要条件同时成立”。一个错误或不适用 witness 不抹掉另一个独立有效 witness。不同日期先比较主体与语义，上传年与 capture 年不同不自动构成冲突。

| 规则依据 | 可执行要求 | 缺事实时的动作 |
|---|---|---|
| §IV P0052–P0054、§XI P0156、§XIII P0190 | exact hostname-year；www/bare/子域分开；每年独立 | 精确主体恢复或目标年度证据；不猜变体、不外推连续年份 |
| §XIV P0198–P0200 | 语法及主机语义完整性；版本化当前 IANA/有日期依据的历史 TLD；隔离 bare www.TLD、无法认可的 TLD、紧邻重复末尾后缀 | 缺权威表先补资料；坏值进入含来源/位置/原因的排除账本，不能丢掉原始证据 |
| §IV P0046(1)、§XIV P0195 | 精确主机的捕获索引/快照、捕获日期和可复查记录 | 补原始记录/缺字段；未覆盖状态进入解释分支 |
| §IV P0046(2)、日志 09-23 P0216 | 有日期、可追溯的权威目录或链接图明确列出 exact host | 补版次、条目定位、图字段语义或来源审核 |
| §IV P0046(3)、日志 09-23 P0216 | 可信 custodian 的逐项网站年度记录及充分字段定义 | 补来源合同、schema、年度条件或逐项出处 |
| §XIV P0196、日志 09-17 P0194 | 普通正文引用、邮件、DNS、未证明网站存在的注册事实先作线索 | exact-host/year 补网站证据；不能给全部出链继承来源年 |
| §XIII P0186 | 查询不完整、限流、超时不形成完整零收益测量 | 续读/等待；已取得的单条合格正证可以独立处理 |
| §III P0019–P0037、§V P0081 | 固定 TLD 权重；官方 B 与已接纳 A；CC 语料排除 | 缺 B/A 时 score_pending；不能把未知计为零或禁用官方 CC 权重 |

**WHOIS 仍有正式文字冲突。** §IV P0044/P0051 声称优先且允许 creation-year；§XIV P0196 与 09-17 更新要求未建立 web presence 的注册事件先作发现。继续沿用仓库已记录的严格网站证据解释，保存解释版本和可重审事实，不让 Agent 自行裁定为赛事最终答案。

`HostIntegrity` 包括上述语义门；`core.host/url_host` 的语法校验只是其中一部分。复用现有 `_integrity` 与导出检查，保证 active candidate、annual merge、score、export 的入口都不能绕过。排除账本至少保留 host、year/scope、source/file、locator、reason、normalization 与原证据引用。缺少 TLD 权威资料是待补事实，不应冒充该主机已经证伪。

EED 是按官方 TLD 权重的聚合估计，无须为每个历史网站增加语言分类、摘要或复杂语义理解。提取所需复杂度来自载体恢复和证据定位，不应引入逐页 LLM 推理。

### 5.2 七个 profile，共享一个引擎

| Profile | 最低事实 | 适用结果 |
|---|---|---|
| `archive_index` | original URL/exact host、capture timestamp、原行 locator、query/response 身份、日期语义及批准的状态条件 | 索引记录资格 |
| `native_snapshot` | 原生记录主体、捕获时间、response 语义、适用状态、成员/记录位置 | 只为被捕获主体证明；正文出链另判 |
| `reviewed_directory` | 来源权威、版次/日期依据、文件身份、成员/页/条目范围、literal URL/www/host、目录条目关系 | HTML href/正文、TXT、PDF、Help、光盘共享目录语义 |
| `dated_web_graph` | 数据集版本、edge/host record、source/target 角色、year-bearing 字段及含义 | 批量精确年度证据 |
| `custodian_host_year` | custodian、授权/版本、schema、行位置、exact host、网站年度 flag 的充分含义、可核验路径 | 不强制每行另造 HTTP status；按审核合同解释 |
| `archive_derivative` | 容器链、schema、original URL、crawl date/precision/subject、状态或其允许缺失的来源条件 | 可审计的档案衍生记录 |
| `discovery_reference` | raw span、主机、角色、来源身份及日期观察 | 固定产生候选和缺口，不直接授予年度 |

当前 `source_review` 的普通 `dated_directory` 仅支持 DMOZ RDF；媒体/PDF 目录另有硬编码路线。媒体 HTML 规则要求 `a/area href + navigation`，不会自动接纳新提取的可见正文 URL。R3 必须提供经审核的通用 `reviewed_directory`，按条目关系与版次范围验证。不能仅删除 `year_evidence_for_target=False` 或把 `text_rule_reference` 改名来绕过证明。

现行捕获自动快速 profile 要求 `200 + text/html + 32 位 Base32 digest`；`source_review._qualification` 的 `capture_index` 局部谓词接受 XHTML，且不强制该 digest。探针只证明这两个局部入口的差异；`consume_capture_review` 的索引核验还会经过严格的 200/text/html lookup，不能据此声称显式 capture review 全链接受 XHTML。这些条件必须按具体 profile 命名和版本化，自动快速路线未通过应有下一步。**这组三条件不是任务书对全部证据路线的统一定义。** 本次没有证明所有 301/revisit/缺 MIME 都应被自动接受。

### 5.3 逐项结果与下一动作

每个谓词返回 `satisfied / missing / conflict / not_applicable`，决策状态为 `qualified / evidence_required / profile_required / interpretation_required / conflict / quarantined`。合格后的 core/extended 范围另列；本期仍以 1996–2001 核心生产为主，扩展年的完整独立结算尚未实现。

每个决定保存：`profile_id/revision`、`policy_revision`、条款、采用的 fact IDs、逐谓词结果、缺失事实、冲突位置和下一动作。相同 Fact + 同一 profile 在 Worker、capture 自动审查、保留结果重审与导出检查中保持一致。

缺口工作项使用现有任务系统，至少包括 claim/candidate ID、exact host、target-year scope、missing_fact_type、支持动作、来源 scope、去重键、依赖、blocked reason、retry-after、resume reference、已有事实引用和解释版本。无年记录不再只增加一个汇总计数。

资格和评分拆开：来源 authority 是资格必要条件；竞赛 B/model authority 属于中央计分。`source_review._decision` 当前以 `context.binding/rule_version/tlds` 提前返回，重构应把来源可信度与评分绑定拆开；TLD 完整性资料仍要保留明确版本。

本期核心范围内：`Q = {(h,y): 有合格决定且 1996 ≤ y ≤ 2001}`；`N = Q \ (B ∪ A)`；`net_EED = Σ_(h,y)∈N w[rightmostTLD(h)]`。扩展年须使用独立的 `B_ext/A_ext`；现有导出已可分开保留扩展记录，缺扩展基线时只报告已列记录/毛量，净量与官方百分比保持 null，不能因未出现在六年 B 中就算新增。

合格且已在 B/A、合格但评分资料未到、合法 TLD 没有模型权重、证据不足，是不同状态。中央结算保留历史 A 身份和幂等边界；本地净量不冒称主办方最终审核值。

## 6. 正文之前：租约恢复与载体能力

### 6.1 修复恢复状态的表达和推进

当前 lease token 已与 job、worker、状态、有效期核验；网络请求已有 request/intent/permit 身份，提交有 durable outbox 与 ACK。新代码也已实现 prior-lease reconciliation：无 grant 的旧意图可退休并隔离晚到授权，无法确认的已授权请求按未知实际字节保守结算。

当前 `inspection replan requires resolution of the prior lease` 有时是在要求真实 lease rollover，以隔离尚未确定的授权。它通过通用 SourceFailure/fail_job 进入失败和重试指标。重构应把这类控制转换写成有类型的持久结果，随后真的退休/转移租约；不能捕获异常后继续使用旧租约。

| 状态 | 动作与收据 | 后续唤醒条件 |
|---|---|---|
| `recover_resume` | 校验版本并复用已提交缓存/检查点 | 可继续的当前租约 |
| `reconcile_pending` | 对同一 request/intent 核对 grant、HTTP 收据与缓存 | 调解结果或确定的恢复时点 |
| `lease_rollover_required` | 保留旧请求事实、退休旧归属、fence 晚到 RPC | 新租约接续并记录 old→new 关系 |
| `blocked_capability` | 记录 reader/view/backend revision 与缺失范围 | 匹配能力升级或新可读视图 |
| `retry_transport` | 保留实际错误与 provider 冷却 | 合法 retry-after |
| `blocked_source_version` | 停止拼接变更前后的字节 | 新对象版本的独立任务 |
| `commit_ack_pending` | 重发同一不可变提交/收据 | 同一幂等 ACK |

将“租约归属、网络意图/许可/收据、字节保管与版本、提交确认”分开建模，复用已有 ID。HTTP 外部副作用不能承诺 exactly-once；可实现的是幂等授权/结算/提交、旧 worker fencing 和不确定成本的保守记录。`actual_bytes_unknown` 不等于零成本。

### 6.2 光盘读取按四层拆解

`carrier → partition map → filesystem views → member/fork content`。

声明 `ISO Image` 只是载体提示。当前只有 ISO 打开失败后才探测部分 APM/HFS；ISO 成功会选 Rock Ridge/Joliet/ISO 视图，不枚举 HFS 专有内容。新增接口：

```python
ByteSource.read_at(offset, length)
probe_partitions(source) -> list[PartitionRef]
probe_views(source, partition) -> list[FilesystemView]
list_members(view) -> Iterator[MemberRef]
open_fork(member, fork="data") -> BinaryIO
```

每个 view 分别记录 `readable / unsupported / corrupt / incomplete / complete`；ISO 已读完不能代表 HFS 视图已读完，一个视图损坏也不阻断其他可读视图。member 身份至少绑定对象版本、分区偏移、视图、file ID、fork；跨视图只按已验证内容/物理范围去重，不能仅按文件名。

### 6.3 经典 HFS 组件决策

优先适配 **CiderPress II / DiskArc**，核查版本 `47f2729533f6ca0360f31cd663d646aa07338c8b`。官方项目源代码 Apache-2.0；CLI 支持 .NET 8 的 Windows/macOS/Linux。代码提供经典 HFS、APM、数据叉/资源叉和 `IChunkAccess` 块读接口。此次只核查上游代码，尚未构建项目适配器或测性能。

采用只读常驻 helper，将 `IChunkAccess.ReadBlock` 映射到既有 Python ByteSource/RangeReader。helper 不自行 HTTP、不另下整件、不逐块启动进程；块读取走原来的缓存、许可、取消与空间预算，按已有范围策略合并邻近块，避免每个 512 B 逻辑块发一次网络请求。明确禁止 helper 写入原件。

保留原始文件名/编码、Mac type/creator、fork 长度；无后缀 TEXT/HTML 用类型与 magic 分发。资源叉只交给明确支持的 reader，不能把二进制整体正则扫描视为正文解析。文件系统时间不得自动成为网站年度。该上游版本 HFS 卷上限 4 GiB、文件长度小于 2 GiB，接入前检查实际 HFS 卷与成员文件是否超限；整个混合镜像的大小不能代替分区大小。

`libfshfs` 官方说明不支持 traditional HFS；The Sleuth Kit 当前 HFS 代码也明确拒绝普通经典 HFS，只处理 HFS+/HFSX 及其包装。不能因为组件名称带 HFS 就选用。`hfsutils/libhfs`、HFSExplorer 可作差异对照，部署与许可按实际固定版本另核。

## 7. 迁移现有结果：按缺口做最小重放

| 已有材料 | 迁移动作 | 限制 |
|---|---|---|
| 旧 TXT `source_link` 及原片段/上下文 | 经新 kernel 核对后生成新版 occurrence，保留旧结果引用 | 旧链接本身可能已截断；仅有合法 URL+locator 不足以证明原文完整，只可作 legacy candidate/query hypothesis |
| inspect lead/已留解析物/上下文 | 按事实可信范围进入新版候选或资格重审 | 旧 lead 可能含分块假主机或人为补出的 scheme；未核对原片段不得提升为 accepted occurrence/observed_url；上限内样本不是完整覆盖 |
| 目录条目已有，缺 profile | 审核版次和条目合同，重审保留事实 | 所需版次、条目关系与定位已保留时无需重取；必要事实缺失转 source_material_required |
| 原件/成员仍在有效保管期 | 用新内核读取受影响成员并产出新 revision | 不修改旧 parser digest 或旧完成收据 |
| 正文已释放且必要片段从未保留 | 明确 `source_material_required`，按通常预算恢复特定对象/范围 | hash 不能还原丢失文字；不能宣称零字节修复所有历史漏提 |
| 经典 HFS / 混合盘未读视图 | 新能力上线后只派生受影响 view/范围的新操作 | 不清空旧完成状态，不重开无关已关闭范围 |
| 历史已接纳 A | 保留成员身份并做差异导出 | 新合同字段缺失不能让同一 key 再得分 |

“完整 URL”必须由保留原片段或足够上下文确认。旧 source_link/lead 的 token 完整性、原始 scheme 和通道若无法恢复，就保持未知；已识别截断前缀进入隔离或歧义记录。legacy 候选仍可按既有策略提出有限查询，但不能冒充新版内核已确认的原文事实。

保留来源、版本、条目位置、必要小量上下文与审核/提交/释放收据。原件沿用 consumed proof/release check：同一原件所有已知消费者均已持久化结果，并满足共享依赖、进行中重试和有效续传约束后释放。硬预算退出或 unsupported 暂停，仍按已有 inspection 协议持久化成本与检查点，再释放退出处理的缓存；未来新能力取得必要范围时继续累计成本。此次重构不增加永久保管。

短期 shadow 比较只复用同一已读字节或保留材料，比较事实差异，不重复网络获取。发布记录须标记 parser/profile revision 和采用范围。回退回到前一个已发布规则/投影；新的事实与旧收据保持可追溯。

## 8. 实施工作包与 Agent 分工

| 工作包 | 明确改动 | 依赖 | 可合并验收 |
|---|---|---|---|
| R0 基线与合同（本轮完成） | 固定源码/任务书、16+13 诊断、状态与规则规格 | 无 | 探针可重放；已执行/未执行明确 |
| R1 读取恢复 | inspection/worker 用类型结果替代控制型 SourceFailure；capability wait；恢复收据与指标 | R0 | 授权前后丢回复、旧 RPC、缓存/ACK 中断均有确定归属与下一动作，无同意图无进展热循环 |
| R2 统一提取 | 新 decoder/event/occurrence kernel；五条入口转适配；DSL 增强；补证消费修复 | R0 | 16 例修复后断言、分块/跨入口不变量、www 查询假设；标注夹具及声明范围内无静默漏提，超限/解码/歧义/部分覆盖显式报告 |
| R3 证据资格 | 单一谓词引擎、七 profile、通用目录 scope、逐项 missing facts、B/A 解耦 | R0；与 R2 约定 Fact schema | 每条观察有去向；同 profile 同决定；全部规则反例不误授予年度 |
| R4 经典 HFS | DiskArc 只读桥、APM/bare/hybrid views、fork/member 适配 | R1；输出接 R2 | 真正读出测试盘正文；坏视图不损伤好视图；同一预算/缓存；Windows/Linux 验收 |
| R5 定向迁移 | 旧 links/leads/retained parser 重投影，新 scope 操作与差异报告 | R2、R3；HFS 范围等 R4 | 旧收据/关闭范围不变；不重复得分；缺原文显式列出 |
| R6 生产验收与收益 | 版本核对、逐单阻塞归因、端到端台账、按来源 cohort 计净量 | R1–R5 对应范围 | 实际新领取/恢复/审核/结算收据；与离线验收区分 |

R1、R2、R3 可并行；R4 在接口冻结后并行，不能阻塞普通 HTML/TXT 的修复。每个工作包是可独立 review 的 PR，不以一次整体切换替代迁移验收。

Agent 分工沿用已有 prepare→独立 QA→release/adopt：Reader Agent 负责恢复/格式；Extraction Agent 负责共享 kernel 与适配；Evidence Agent 负责条款/profile/来源合同；Quality Agent 维护隐藏样本和跨入口反例；Steward 负责集成、现行 revision 核对及迁移。实现 Agent 不自己批准自己的留出集。数据源规则的发布可复用既有 evidence tasks 和 parser factory，来源发现 Agent 接收明确 missing facts 与已结算反馈。

**暂缓扩张：** 在 R2/R3 的契约通过前，不用新增大量站点脚本、逐页 LLM 或更多抓取并发来掩盖丢失。已有正确生产路径可以继续；只把实际有问题的 scope 路由到相应工作包。

## 9. 如何验收用户报告的 26 / 10 / 19

先用部署 SHA、时间窗口、job/lease/request ID 关联旧收据、新租约、后续提交；只作只读归因。不得把本次离线测试描述为线上恢复。

| 观察 | 必须产出的诊断 | 通过条件 |
|---|---|---|
| 26 次续读失败事件 | unique jobs、unique intents、实际 rollover 次数、调解成功/未完成、恢复耗时、连续无进展次数 | 正常 rollover 与真正失败分开；每个未解意图有明确所有者/动作；健康传输下不反复重开同一未变请求 |
| 10 次 HFS 不支持事件 | 实际对象/view 去重、签名、reader revision、可读视图、未读范围 | 同一缺能力范围停止同版本重试；新能力实际读出正文；合成 unsupported 测试不能充当读取成功 |
| 19 项提交后待审 | 逐 observation/claim 的缺失事实、已有证据、适用/缺少 profile、next_action | 每项有确定出口；目录资格、正文缺失、普通引用需补证、冲突分别计数；不能只减少待审总数而误接纳 |

19 项的实际分布当前未知。没有材料证明它们都只是缺规则，或修好规则后都会得到净 EED；完成资格后仍可能全部在 B/A 中。

### 9.1 最小 release gates

- **提取：** anchor/可见 URL/www/TXT/大小写/标点/尾根点/内联节点/软换行及歧义；所有字节与字符边界分块；UTF-8/UTF-16/cp1252/MacRoman；同 URL 多定位；script 通道；晚到 base/replay 绑定；FTP/DOI 来源边不退化；DSL 不覆盖通用结果。
- **恢复：** grant 回复丢失与晚到、HTTP 完成而缓存未提交、缓存完成而 ACK 丢失、旧 worker 抢写、新 ETag、完整提交后 ACK 丢失。可用 Hypothesis stateful 生成顺序，断言现有 token/receipt 不变量。
- **HFS：** bare/APM/hybrid、碎片 extents、data/resource fork、无后缀 TEXT、损坏目录树、HFS 失败而 ISO 继续、只读与范围缓存复用、能力升级只唤醒受影响 scope。
- **规则：** 每条证据路线的正例和错主体/错年/错角色/上传年混淆反例；同事实同 profile 跨入口一致；有效独立 witness 不被坏 witness 覆盖；incomplete 不是 zero。主机语义 gate 覆盖当前/历史 TLD、bare www.TLD、紧邻重复末尾后缀、缺权威表与排除账本，所有 active/annual/score/export 入口一致。
- **迁移与结算：** 旧结果只引用不改写、同 key 多次重放只得分一次、legacy A 不丢、core/extended 分开、无 B/A 时未知状态保留。

以上是后续实现必须通过的验收，不是本轮已通过的测试清单。性能验证只针对具体风险：流式常量级 token 状态、受配置约束的记录缓冲、单次读取、多 worker CPU/内存和 Range 请求放大；不能用扫描行速宣称净 EED 吞吐。

## 10. 发现策略如何接回稳定产出

当前代码已有防止错误零收益学习的保护：pending/undated/excluded 不直接触发 `learn_zero`，capture 结算不按缺证训练零收益，消费也有 unknown 分类。本次实际确认的缺口是逐条 `None/undated` 丢失可操作原因，尚未证明这些生产事件被错误学习为来源零收益。重构应保留这些保护，让反馈继续携带来源版本/范围、阶段和完成性；基础设施中断、reader 不支持、提取缺口、等待来源合同、已合格但 B/A 重合分别更新对应判断。只有完成规定范围后，才记录可解释的零收益。

现有来源操作库、epoch/cohort、source dispatch、exact-host 年掩码、evidence tasks、capture settlement 继续作为执行组件。发现 Agent 的输出改为可消费操作包：具体 inventory/对象、来源祖源、尚未消费 scope、预计载体与 reader 能力、年度证据 profile 候选、样本边界、获取动作、预算/成本、残余容量与退出条件。只交付搜索关键词或页面总数不能算来源供给。

按可核验材料选择三类队列：

| 队列 | 选择依据 | 进入生产的门 |
|---|---|---|
| 原生年度证据批量来源 | 可定位索引/快照/图/custodian schema，exact-host/year 与网站语义明确 | 已审核 profile + 样本 B/A 净量 + 可继续取得的独立剩余范围 |
| 有明确版次的目录/软件介质 | 具体原件与目录条目，reader 可读或明确可实现，版本/日期可追溯 | 小量真实条目完成提取、版次审核与差集；同盘重复引用单列 |
| 未定年引用补证 | 保留事实、exact host、目标年度假设及实际档案线索 | 按现有公网配额或本地批量索引取得网站证据；没有证据时保持候选 |

优先修复“已有正文/条目但合同不完整”的可复用工作，其次消费有原生年度条件的批量来源；普通文字引用作为受证据预算限制的补充。某来源的样本失败只限定其已测 scope，不能关闭整个格式/馆藏；一次 query 不完整也不能形成全局耗尽结论。历史已关闭范围不因新 epoch 自动重开。

Agent 在新增模板、来源解释、能力缺口与改版时生成经过独立验收的静态适配；运行期按批准的有限规则执行。对本竞赛，摘要、情感和商品属性不在核心证据链内，无须建设通用语义解析平台。

## 11. 30 万净 EED/日的容量门槛

对核心六年的同一完成窗口和去重 cohort，设 `U` 为实际处理的不同 candidate-host/year 假设键，`q=合格核心键/U`，`n=全局净新增核心键/合格核心键`，`w̄=净新增核心键的平均官方权重`。候选年度假设不等于已证明年度，未知值保持未知。扩展年不能混入本式。则：

`EED/day = U/day × q × n × w̄`。

这使用逐阶段条件比例，不假定读取、资格与新颖性相互独立。重复来源必须按中央 exact key 去重，延迟补证应回归来源 cohort，不能拿当天提交量除以历史结算量。

仅作算术场景：若 `q=0.8、w̄=0.7`，`n=0.05` 时达到 300,000 EED 需要约 **1,071 万**个候选键/日；`n=0.5` 时也需要约 **107 万**个候选键/日。两者都不是当前实测预测。相同权重下净新增合格键本身约需 428,571/日。修复漏提可提高 U 和 q，但无法自动提高源外新颖率 n。

因此先通过以下产出门，再谈扩容：

1. **正确性门：** R1–R3 的共同事实、恢复与资格合同通过，线上不存在上述已知静默丢失。
2. **来源门：** 至少有可持续补给的来源操作，给出真实小批合格键、B/A 净量、成本、读取完整性及未消费容量；不能拿理论页面规模填数。
3. **稳定性门：** 在实际 provider 配额和节点资源下连续测量，七日目标对应不少于 210 万净 EED 的可交付来源容量和实际结算记录；每日、滚动均值和低谷分别报告，不只报峰值。

当前资料不能证明上述来源容量已经存在。逐候选公网回放受现有配额限制，也不能替代批量证据路线。发现工作的关键交付是“可取得、可证明、全局有新量”的独立来源库存；基础设施吞吐只是其中一个条件。

## 12. 原始技术资料与复现

以下是组件事实来源；本计划的具体接口与选型推导属于工程设计，不代表上游已经适配 Creeperman。

- [RFC 3986](https://www.rfc-editor.org/rfc/rfc3986.html)，§3.1、Appendix C：scheme、文本 URI 边界、换行与连字符。
- [Python codecs](https://docs.python.org/3.12/library/codecs.html)：增量解码状态；[HTMLParser](https://docs.python.org/3.12/library/html.parser.html)：feed/data 行为；[urllib.parse](https://docs.python.org/3.12/library/urllib.parse.html#url-parsing-security)：解析不承担完整验证。
- [linkify-it-py](https://linkify-it-py.readthedocs.io/en/latest/linkify_it.html)：可作词法候选的对照组件，保留 raw/index；默认模糊域名、邮箱和自动补 scheme 不能直接作为证据语义。本次未安装或测速；优先复用现有 host 校验与流式内核。
- [CiderPress II](https://github.com/fadden/CiderPress2)、[固定版本 HFS](https://github.com/fadden/CiderPress2/blob/47f2729533f6ca0360f31cd663d646aa07338c8b/DiskArc/FS/HFS.cs)、[IChunkAccess](https://github.com/fadden/CiderPress2/blob/47f2729533f6ca0360f31cd663d646aa07338c8b/DiskArc/IChunkAccess.cs)、[APM](https://github.com/fadden/CiderPress2/blob/47f2729533f6ca0360f31cd663d646aa07338c8b/DiskArc/Multi/APM.cs)、[HFS 格式说明](https://ciderpress2.com/formatdoc/HFS-notes.html)。
- [libfshfs README](https://github.com/libyal/libfshfs)、[The Sleuth Kit HFS 源码](https://github.com/sleuthkit/sleuthkit/blob/develop-4.1x/tsk/fs/hfs.c)：经典 HFS 支持限制。
- [Hypothesis stateful testing](https://hypothesis.readthedocs.io/en/latest/stateful.html)：有状态操作序列与不变量测试。

在安装项目所需解析依赖的仓库根目录运行：

```sh
python audit/engineering/diagnose_extraction_contract_20261210.py
python audit/engineering/diagnose_evidence_profiles_20261210.py
```

探针默认只向 `work/` 写临时报告，并检查直接使用模块与冻结基线的身份。它们记录旧版已确认问题，不作为后续修复版的成功断言；R2/R3 应把这些输入及新的明确期望转为生产回归测试。固定基线 guard 拒绝代码漂移，是为了避免把后来的实现误报为本轮实测。
