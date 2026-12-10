# 原件续读、正文网址和年度证据：实施记录

日期：2026-12-10（UTC+8）。基点为 `e5bc750ae57b78be0ec987da3251531f6b2bc87e`，实施沿用 `refactor/evidence-pipeline-plan-20261210`。对应 [PR #10](https://github.com/Qesire/Creeperman/pull/10)。

本轮已经修改运行代码和回归测试。原 [重构计划](PIPELINE_REFACTOR_PLAN_2026-12-10.md)、16 例提取基线和 13 例资格基线是修复前的冻结记录，保留原样解释。没有访问生产状态库、部署节点或重算生产 EED；用户报告的 26 次续读事件、10 次 HFS 事件、19 项待审仍需用实际 job/lease/result 收据验收。

## 1. 现在改变了什么

| 故障 | 实际实现 | 验收边界 |
|---|---|---|
| TXT 只有来源链接，HTML 可见正文与 `www.` 漏提 | HTML/TXT 共用 `source_text`，一次提取产生主机 observation 和来源 source_link | 保留 exact hostname；裸 `www.` 不倒填观察到的 scheme |
| 换行或读取分块产生截断主机 | 增量解码、未完 token 延迟发布、可解释的续行重建 | 明确续行才重建；含糊续行、超长 token 和解码错误有诊断 |
| inspect 与正式提取分叉 | inspect 消费正式 parser 的 finalized records；原文本回调只找版次线索 | 相同输入产生相同主机，不把读取块末尾当真实 EOF |
| 已采用 DSL 遮住通用提取 | 通用扫描始终运行，DSL 追加有定位的语义记录 | DSL 不适用、错误或超过输入限制时，已有普通网址继续保留 |
| WinHelp/PDF 先按行扫描造成同类截断 | 页面/显示记录整体进入共享扫描器，保留页码、记录和字符定位 | 不扫描任意二进制；Help 的对象边界与原生 URL 控件仍单独验证 |
| 旧 lease 的恢复被计作解析失败 | 新 `/v1/recovery`、独立 durable outbox、同事务退休旧意图和结束旧归属 | ACK 丢失可以幂等重放；迟到 grant 不能复活已退休请求 |
| 缺 HFS reader 周期性重试 | `capability_wait` 与 typed `reader_capabilities` | 对应 reader 可用且 revision 改变才唤醒；保留累计成本和缓存释放 ACK |
| 经典 HFS 正文读不到 | 固定 DiskArc 提交的只读桥，复用现有 seekable stream/RangeReader | 真正读取目录、数据叉和资源叉；文件系统日期不授予网站年份 |
| 同一光盘好视图掩盖坏视图 | manifest 和 inspect 保留 HFS 分区及 optical 各视图完成状态 | ISO 成功不代表 HFS 完整；损坏、未知格式和未解码资源叉明确报告 |
| 可见正文有线索但没有可用目录规则 | 通用 `reviewed_directory` 接入既有规则编译、重审和结算边界 | 需要原件/版次身份、权威判断、年度语义和精确条目选择器 |
| `original_url=None` 的裸 `www.` 无法补证 | 单独的 query URL / query assumption，接入既有 capture 路线 | 查询假设不改写原文；捕获证据必须另行证明同一 exact host/year |
| 待审只有粗粒度原因 | 逐条 `evidence_gap`，包含缺事实、冲突和下一动作 | gap 不进入 `host_year + verified_web_year` 结算通道 |

核心代码：[共享扫描器](../src/creeperman/source_text.py)、[正式解析入口](../src/creeperman/source_execution.py)、[恢复事务](../src/creeperman/source_acquisition_recovery.py)、[HFS 桥](../src/creeperman/source_hfs.py)、[资格审核](../src/creeperman/source_review.py)。

## 2. 网址事实和查询假设

共享记录保留 `raw_reference`、清理/重建后的 `reference_value`、`hostname`、`original_url`、来源定位、上下文和 `extraction`。后者包括通道、字符跨度、原片段跨度、重建动作与 accepted/rejected/ambiguous 状态。HTML 可见文本另保留文本节点与 HTML 位置；它不会被伪装成 `a href` 导航。

例如：

```text
显示的完整包络： <www.new.\ncom/catalog>
原片段：         www.new.\ncom/catalog
reference_value: www.new.com/catalog
hostname:        www.new.com
original_url:    null
query_url:       http://www.new.com/catalog
query_assumption: http_scheme_for_literal_www_lookup
```

`query_url` 只用于查找独立捕获。词法重建不证明网址在哪一年属于网站。无明确边界的 `https://wrap.exam\nple.org/path` 以及 `https://split.example.\norg/path` 保留为歧义；不会先输出前缀主机再提交一个猜测主机。行尾句点可能是句号或 DNS 根点，不能仅凭下一行像 TLD/path 就拼接。通用词法层接受完整闭合的 URI 包络；PDF 的独立 URI annotation 可另外提供明确网址，来源专用规则仍须经留出验证。

读取中断会保留 pending continuation，正常 EOF 才最终完成 token。HTML 的块边界、内联标签、script/style 与 TXT 的字节分块有各自明确处理。编码顺序为 BOM、有效声明、UTF-8 默认；实际替换错误记字节跨度，原文合法的 U+FFFD 不算解码失败。

## 3. 续读和缺能力的实际状态转换

`lease_rollover_required` 使用现有 job 与 lease，增加一条控制收据。Hub 核对 request ID、URL、Range、ETag 后，在一个事务里终止旧归属、封住尚未授予的旧请求、重新开放 job。已授予网络 permit 的事实继续由原 HTTP 收据结清，不虚构为零成本。

`source_recovery_successors` 记录实际旧 token、新 token 和 request ID 的首次调解关系。它可用于关联“26 次事件”对应的任务和恢复结果，不把事件数当作 26 个不同原件，也不把 grant 调解当作下载完成。

缺少读取能力进入 `capability_wait`。HFS 的等待绑定 `classic_hfs` 与 reader revision，改一段无关 TXT 规则不会唤醒它。旧无 typed 信息的错误保留 parser identity 后备。native inspection 继续按 checkpoint → 退出缓存释放 → release ACK 的既有流程执行；能力升级不重置 HTTP/字节预算。

已有旧状态通过一次性精确迁移接入：只处理有原收据支持、尚未完成且错误为 `unsupported_optical_filesystem: classic Macintosh HFS` 的 parser failure 或 inspection pause。旧收据、无关暂停、已完成来源和已关闭范围都保持原身份。

## 4. HFS 组件与部署前置

后端固定为 CiderPress II / DiskArc 提交 `47f2729533f6ca0360f31cd663d646aa07338c8b`。该提交的项目文件实际目标是 **net10.0**，应使用 **.NET 10 SDK** 构建；上游旧 README 所写 .NET 8 不适用于这个固定版本。构建脚本校验提交、拒绝上游已跟踪源码的改动，输出许可证与源码/二进制摘要 manifest。

```sh
python scripts/build_classic_hfs.py
export CREEPERMAN_HFS_HELPER="$PWD/work/classic-hfs/publish/Creeperman.Hfs.dll"
export CREEPERMAN_DOTNET=dotnet
```

这两个环境变量必须传给 Worker 及其 parser 子进程。构建用 SDK 和运行用 runtime 区分；自包含包可按目标系统发布。详见 [构建与支持范围](../tools/classic_hfs/README.md)。

桥接程序不取得原件文件名或网络 URL；Python 经同一 RangeReader 服务有界读请求。因此既有缓存、对象版本、预算和取消语义继续有效。支持 bare classic HFS、Apple Partition Map 内 HFS，以及与 ISO 共存的视图。定位包括分区、CNID、fork、Macintosh 文件名原始字节；无扩展名的 TEXT/HTML 类型可进入现有解析器。

资源叉可以精确读出，但任意应用私有资源格式尚未通用解码。非空未解析资源叉产生 `hfs_resource_fork_unparsed`；HFS+/HFSX/嵌入 HFS+、后端容量限制和损坏视图明确报告。不会把它们的零提取当成完整扫描。

## 5. 年度资格和待审动作

竞赛依据仍是 [正式材料](competition/README.md) 和 [现行解释](SOURCES_AND_AUDIT.md)。本轮没有扩大证据门槛，也没有改变 WHOIS 冲突的处理。普通网址、出版日期、文件系统日期、DNS/注册事实都不能独立授予网站年度。

已审核的 `reviewed_directory` 要求 source URL、格式、原件/版次 SHA、权威、版次年、日期定位、年度语义和精确条目关系。HTML/TXT、DSL、HFS、PDF/Help 可共用这条合同，不必伪装成 ISO 导航或 DMOZ。旧媒体/PDF专用规则仍保持自身范围。

`capture_index_v1` 与严格的 `capture_auto_v1` 共享主体、年度、状态和 MIME 谓词。自动路线仍要求 200、text/html 与有效索引 digest；经批准的来源 profile 可有自己的允许值。这是具体 profile 的差别，不是把一个入口的宽松结果偷渡给另一个入口。

`evidence_gap` 绑定原 parser SHA/行号/locator 和解释版本，区分：没有来源合同、缺年度 witness、版次身份冲突、条目不在已审范围、主体不一致、缺计分绑定等。同批独立有效证据可覆盖同一 exact host/year 的重复缺口，原 observation 保留。只有明确来源范围才能界定未知年缺口的剩余年度；不从一个已证明的年份推断其他年份。

`Coordinator._records` 继续只接收 `host_year + verified_web_year`。新 gap、原文 occurrence、查询成功与 source-local 候选均不会直接计 EED。核心计分仍为经过资格审核后相对当前 B/A 的差集；没有实际 B/A 就保持未知。

## 6. 现有待办怎样恢复

部署顺序为 **Hub → Worker**。先使 recovery API 与能力等待状态可用，再升级消费者；HFS helper 到位后重启 Worker，确认启动 probe 报告可用能力和新 revision。保留现有 journal、request.json、范围缓存与数据库，让新租约调解原意图。

对已完成的 19 项结果，先使用已有 `source_review_status`/保留结果重审入口读取逐项缺口。缺规则就补真实来源合同；有正确 parser 但缺年度就进入既有补证；已批准版次则编译精确 `reviewed_directory` 后重审。原件已释放且 parser 中从未保留的正文不能凭空恢复。

旧 TXT source_link 只可成为带旧结果出处的查询假设。没有保留 token 终结边界、原片段和完整上下文时，不升级成新版扫描器确认过的 occurrence。既有 parser、完成收据、历史结算和 A 均不改写；旧条目的新捕获必须独立通过审核和全局去重。

实际兼容筛选已使用新 `SCREEN_REVISION` 接回待审 feed；两条旧链接对同一 host/year 只产生一个查询任务，出处均保留。若有已知截断/歧义标记，或上下文反证完整性，不进入查询。此处的未知完整性不会通过升级代码变成“已确认原文”。

原件已释放但解析与完成链完整时，可复用既有导出重审命令；其中 `--spec` 必须是据实际材料审定的合同，不能用空白模板代替：

```sh
python -m creeperman.source_retained_review \
  --retained-bundle work/worker-export.zip \
  --job ACTUAL_JOB_ID \
  --config config/node.json \
  --spec work/reviewed-edition.json \
  --out work/repair-review
```

该离线命令创建来源审核材料，不自动上传 Hub 或结算全局增量。普通在线 Worker 的版本化重审与中央采纳继续使用原协议。

## 7. 验证和剩余工作

所有新增文件系统与网站夹具为合成数据；真实 HFS 后端被实际调用。Windows 的文件共享语义和 HFS bridge 构建由已准备的 CI 工作执行，不能用 Linux 结果代替。

首轮整套结果为 2,825 passed / 18 failed / 37 skipped。逐项检查后，4 个失败在未修改的 HEAD 隔离副本上原样复现，属于陈旧测试契约：目录拒绝的既有字段、重定向恢复的有界中间队列、以及批处理查询数量的固定阈值。只修正测试，保留授权、最终恢复、旧收据不变和查询随批次增长的硬条件。另有一次 Catalog 子进程失败来自相对 PYTHONPATH 在切换工作目录后找不到依赖；绝对依赖路径下复测通过。

其余失败涉及新增 observation/evidence_gap 行、记录定位和歧义诊断的契约更新。联调另修复了来源边上下文串行：普通 Contact 链接不能借下一行“Web archive”标签取得来源相关性。来源边现在使用同一行关系文本，较宽上下文作为单独出处保留。独立反例复核发现并修正了句点、TLD 中间换行、未闭合 URI 包络与 HTML br 产生假主机的问题。

最终全套离线验收为 **2,875 passed / 0 failed / 37 skipped**，用时 **274.81 秒**，实际启用固定 HFS helper。命令为 `python -m pytest -q -rs tests --ignore=tests/test_temporal.py`。跳过原因包括本机未安装 xorriso、缺固定 RSIforme 研究 checkout、仅限原生 Windows 的文件共享/进程用例及可选测试前置；详细逐项原因保存在下述 JSON。Temporal smoke 明确未运行。

最终验证详见 [机器可读实施记录](../audit/engineering/pipeline_repair_validation_20261210.json) 与 [真实 HFS 后端记录](../audit/engineering/classic-hfs-validation-20261210.json)。各专项存在重叠，计数不能相加。

R1 和 R2 的已报告故障已落到运行代码；R3 的通用目录、缺项解释和 capture 谓词接通；R4 已有真实后端及合成介质验收；R5 完成恢复状态迁移和安全的保留结果接线，不能还原未保存原文；R6 的生产验收尚未执行。任意 custodian schema、资源叉的任意应用格式、扩展年度独立 B/A 结算，以及 30 万净 EED/日的真实吞吐均未因本轮代码测试而被证明。
