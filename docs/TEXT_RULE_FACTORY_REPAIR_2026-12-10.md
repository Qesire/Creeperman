# 正文提取与 PyBot 式规则工厂续修

本轮在 `refactor/evidence-pipeline-plan-20261210` 继续修复，起点为 `384cddb`。
这里的 PyBot 方法指 Agent 根据样本编写有限规则、独立质检、固化后确定性执行；本项目没有引入另一个聊天机器人框架，也没有在运行期调用模型。

## 1. 已复现的故障与修复

| 故障 | 实际修复 |
|---|---|
| 弯引号、全角括号和中文句读混入网址，导致拒绝或错误路径 | 共享扫描器识别正文边界，保留原文跨度；平衡括号、合法逗号/分号及查询中的嵌套 URL 有阳性对照 |
| Tab、CRLF 包络、行末连字符或非法续接产生短主机 | 只有可确认的闭合包络恢复；连字符歧义和非法续接保留诊断，不能退回截断前缀 |
| `template` / `hidden` 子树误作可见正文，删除后两侧又拼出主机 | 抑制显式隐藏正文；跨隐藏边界的词保留歧义及 HTML 文本节点出处 |
| 专用规则把 `www.target.example` 用 `urljoin` 接到原件来源域 | 规则选取共享扫描器确认的完整字面量，裸 www 的 `original_url` 保持空值 |
| 规则匹配 `new.example-evil.org` 的 `new.example` 前缀或 `/pathology` 的 `/path` 前缀 | 正则捕获必须覆盖完整网址；否则记录拒绝理由 |
| 通用扫描拒绝含糊换行，专用规则却重新发布短主机 | 两者使用同一完整性判定；来源专用规则不能覆盖歧义状态 |
| 定宽字段截断主机，或 lookup 字典凭空提供网址 | 原始字段必须有可核对的字符跨度，字典不能制造来源中不存在的网址 |
| 真实表格列被全局 URL 扫描误判为一个无效长网址 | 显式列分隔供应字段边界；跨物理换行的歧义仍拒绝 |
| 正文训练实际调用 HTML 引擎 | workbench 和研究评分按 schema 分派正文引擎 |
| 固定标签包含候选规则自身版本，修改正则即导致标签失效 | 事实 oracle 排除规则/引擎指纹，保留完整提取语义、定位和拒绝信息 |
| QA 固定 UTF-8，而生产按 BOM/声明编码解码 | 作者包、训练、留出、固化 wrapper 复用 `decoded_chunks` |
| 绑定规则后重新 enqueue，原任务因去重没有更新 | `adopt-text` 在已有 SourceQueue 事务中采用规则，然后走正常 claim / parse |
| 旧通用解析结果使新规则任务直接变成 `reference_reused` | 复用身份包括规则、绑定和上下文；领取前再核对当前 task，旧派生索引不能跳过新规则 |
| 字符串正则过滤器可被 `(?:(a+))+$` 绕过并长时间回溯 | 所有正文规则执行要求 RE2；缺依赖明确失败，Python re 只用于定义的语法检查；计划缓存同时绑定实际引擎 |

HTML/TXT、CSV、PDF 和 Help 的通用字面量提取复用上述扫描修复。来源专用正文 DSL 本轮接到已有的 `format=text` 任务；HTML 结构化规则继续走既有 HTML 工厂。没有把全部原件格式改造成一个新解析框架。

CSV/TSV 采用正文规则后仍由原生 CSV 解析器读取字段；专用规则伴随同一次增量解码执行。原生捕获提示、行列位置、无效捕获日期诊断均保留，规则失败或超过自身输入限额也不能关闭原生解析。不进行第二次原件读取或重新下载。

## 2. Agent 实际对接方式

| 角色 | 输入与产物 | 采用依据 |
|---|---|---|
| 探针 / 发现 | 现有来源对象、失败诊断、具体范围、仍可合法使用的训练样本 | 先区分取件失败、文本解码、字面量边界、记录结构和年份证据，不以零 EED 推断解析坏了 |
| Encoder | `prepare --rule` 生成的训练包；正文布局与编码上下文保留 | 输出有限 JSON DSL；使用 line、text_block、fixed_width、table、state_machine 或 lookup，不执行生成的任意代码 |
| 训练 / 研究 | `training-check` 及既有 RSI 冻结 evaluator | 只读取训练输入和固定标签；训练分数不能授权发布 |
| Quality | 独立的 holdout 输入与标签，性能及反例 | 逐项精确比较；train/holdout 分组、案例 ID、文件路径、原件哈希不能交叠，两个 split 均须有正例 |
| Steward | 通过验收的 `rule.json`、`qa.json`、现有任务 ID | `adopt-text` 原子绑定任务；正常 Worker 领取并验证运行指纹和来源上下文 |

训练包默认最多选择 5 个样本。实际来源维护应选 3–5 种有区别的训练状态，再留出独立状态与负例；验收器不声称仅凭最少正例数量就能证明模板覆盖充分。固定标签应由独立质检者根据来源事实编写，不能把候选解析器的输出抄成标准答案。

正文标签只排除 `rule_id` / `rule_version` / `rule_revision` / `rule_channel` 和 `extraction.revision`。主机、原网址、日期主体、年份状态、字段原文、解码后字符跨度、片段、重建依据、`skipped` 和 `error` 都进入精确比较。换正则而不改变事实无需改标签；改变了事实就必须说明依据。

原件的 SHA-256 与字节数、来源定位和解码后字符位置是不同维度。CRLF、Unicode 和多字节编码不会被伪称为相同的字节 offset。文本块也保留原有换行，不先拼成新正文再编造位置。

## 3. 可执行命令

命令在项目环境执行。`train.json` / `holdout.json` 是既有 corpus manifest；其中每例可用 `context` 指定 `origin_family`、`member_path`、`charset` 和 `record_locator`。
生成物留在本地工作目录，生产原件和私有标签不提交到公开仓库。

```bash
python -m pip install -e ".[parsers]"

python -m creeperman.parser_factory prepare \
  --rule work/source-rule.json \
  --corpus work/train.json \
  --out work/authoring-packet.json

python -m creeperman.parser_factory training-check \
  --rule work/source-rule.json \
  --corpus work/train.json \
  --out work/training-check.json

python -m creeperman.parser_factory evaluate \
  --rule work/source-rule.json \
  --corpus work/train.json \
  --holdout work/holdout.json \
  --out work/release.json

python -m creeperman.parser_factory compile \
  --rule work/source-rule.json \
  --corpus work/train.json \
  --holdout work/holdout.json \
  --out work/compiled-text
```

`compile` 返回具体不可变构建目录，内含 `rule.json`、`parser.py`、`qa.json`。wrapper 只执行固定 DSL，并复核运行版本。它没有网络请求或模型调用。

采用时选该构建中的规则和 QA 文件，以及已有的目标任务：

```bash
python -m creeperman.parser_factory adopt-text \
  --queue /path/to/existing-source-hub \
  --job-id EXISTING_JOB_ID \
  --rule /path/to/compiled-build/rule.json \
  --receipt /path/to/compiled-build/qa.json
```

`--queue` 是已经存在 `queue.sqlite3` 的来源 Hub 目录，不是 Frontier 数据库路径。任务必须为 `queued`、从未领取、`attempts=0`，且无 worker、token 或完成结果。同规则同收据重复采用幂等；不能替换其他规则，不能改写已尝试或已完成任务。采用证据存入已有 `source_job_witnesses`，没有新增生产队列。

发布绑定包含规则版本、正文与共享扫描/解码/QA 的实际实现指纹、RE2 版本、数据类别及来源 / member / charset / locator。采用时已知原件 input 也固定下来；远端任务在领取后获得原件 input 的原有流程保持。实现升级后，旧 QA 不能直接授权新引擎。

## 4. 年度证据与 EED

正文规则输出始终保持 `observed_year=null`、`year_evidence_for_target=false`。即使字段解析出了 1999 年，也只保留该字段声明的日期主体与语义。

完整字面量可以进入补证查询。裸 www 的 HTTP scheme 只属于查询假设。`reviewed_directory` 仍必须有原件和版次摘要、来源权威、年度语义及精确条目选择器；批准后的 decision 保留片段和字段证明，接收端可以重新核对。旧 regex-only 记录缺少完整词法跨度，不当成已经确认的网页出现事实，更不能自动补写网站年份。

这次修复提高的是读取后提取、验收及采用的可靠性。实际净贡献仍需经过来源资格和完整 `Q \ (B ∪ A)` 差集，再按竞赛口径结算。没有以匹配数、queued 数、测试通过数或规则生成数代替 EED，也没有测出 30 万净 EED/日。

已消费原件仍按既有回收约定处理。真实失败样本不在本会话中；本轮的伴随测试都是明确标记的合成样本，不能声称已修复具体生产原件或已训练生产模板。

## 5. 验收与依据

冻结源码的本地完整离线验收为 **3063 passed / 0 failed / 37 skipped，282.92 秒**，使用真实固定 HFS helper。本轮新增 8 份伴随回归文件、127 个用例；平台条件、固定 RSI 参考 checkout 与 xorriso 缺失等跳过原因逐项记录在收据中。远端 Linux / Windows / Temporal / HFS 结果在 PR 中按最终提交更新。

专项测试覆盖正文边界、逐字符切块、完整 literal、六种规则模式的来源定位、训练/holdout 隔离、真实队列采用和结果复用、独立目录审核及查询、CSV 伴随规则、缺 RE2，以及冻结 evaluator 子进程。原有 HFS、租约、补证和结算回归进入同一完整测试运行。

完整结果以 [本轮验收收据](../audit/engineering/text_rule_factory_validation_20261210.json) 与 PR 对应提交的 CI 为准。修复前的回溯复现单独保存在 [合成探针](../audit/engineering/text_rule_fallback_probe_20261210.json)。各测试组合有重叠，计数不能相加。

首轮提交 `6b87322` 的远端 Linux 为 3061 passed / 33 skipped，Temporal 为 5 passed，Windows/Ubuntu HFS 均通过。Windows 完整套件出现一个冻结 evaluator 失败（3064 passed / 1 failed / 29 skipped）：成员路径已解析别名，临时根目录却保留原拼写，合法模块因此被误判为归档越界。本地使用同一冻结包，仅改变临时目录别名即可复现；统一解析根目录后恢复，真正的父目录和绝对路径越界仍拒绝。Windows 当次具体别名拼写没有日志证明。

随后追加根目录规范化和 5 个独立进程回归；含原失败用例及本轮正文回归的本地组合为 132 passed。Windows CI 现在提前运行完整冻结 evaluator，再跑完整离线套件，继续核验原生 RE2 导入、返回结果和临时文件清理。该修复的发布前记录见 [路径修复收据](../audit/engineering/text_rule_factory_windows_validation_20261210.json)，最终原生结果按 PR 对应提交核实；本地结果不代替 Windows 验收。

提交 `2d6acc1` 的 Windows 提前测试确认路径误报已消失，随后在退出临时目录时遇到 RE2 的 DLL 文件锁（1 failed，完整套件未执行）。冻结 evaluator 因此改为父进程持有解压目录，受信子进程加载原生依赖并评分，待子进程退出后再清理。范围改变仍返回无效候选，缺失或损坏的原生依赖仍是基础设施异常；没有忽略清理错误。子进程继承既有 RSI 控制器的进程组和时间预算，运行目录属于现有输出树，避免硬超时后遗留系统临时目录。正文运行时的逐记录解析路径不增加子进程。

生命周期修复后的正文相关组合为 **138 passed / 0 failed / 0 skipped，9.75 秒**。新增路径测试现覆盖 11 项，包含实际 RE2 和 HTML/lxml、缺失/损坏依赖、范围拒绝、子进程内网络禁用，以及加载原生库后父中断时的终止与回收。首次本地完整离线运行没有在默认路径找到 RSI 固定参考，因此相关项跳过；随后找到并核验既有固定 checkout `1f3790a92b830afa62f332b0565835494eaeb38c`，独立复核的 14 项全部通过，其中包括两项真实 controller 回归及基线→改进→确认流程。这些运行使用手工标签和脚本 worker，没有调用模型生成生产规则；与 138 项组合的重叠用例不能重复计数。

提交 `28420d6` 的 Linux 完整套件为 3072 passed / 33 skipped，Temporal 与双平台 HFS 通过。Windows 提前冻结评测成功；完整套件为 3075 passed / 1 failed / 29 skipped，唯一失败发生在中断测试：测试钩子误把 Windows 系统版本查询的 `ver` 子进程当成评分 worker。其余 10 项路径/生命周期用例通过。随后只修测试注入范围，明确限定到受信评分入口，并加入不应受影响的普通子进程对照，保留真实加载、终止、回收和目录清理断言；Windows 提前验收同时覆盖这 11 项及原冻结正文用例。业务源码沿用已验证的生命周期实现，最终完整结果按 PR 最新提交记录。

词法设计参考 [RFC 3986 Appendix C](https://www.rfc-editor.org/rfc/rfc3986#appendix-C) 对正文包络、布局空白和行末连字符的说明。正则执行依据 [RE2 官方实现说明](https://github.com/google/re2) 的线性匹配与资源预算机制，以及 [RE2 支持的语法](https://github.com/google/re2/wiki/Syntax)。这些依据说明选择的边界，不替代本项目反例和端到端测试。

本次仍由用户部署。生产租约恢复、真实来源覆盖率、待审消解和净 EED 必须在实际运行收据中另行确认。
