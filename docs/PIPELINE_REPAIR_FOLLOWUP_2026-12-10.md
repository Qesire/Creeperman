# 解析和补证链续修：CI 故障与遗漏入口

日期：2026-12-10（UTC+8）。沿用 `refactor/evidence-pipeline-plan-20261210` 和 [PR #10](https://github.com/Qesire/Creeperman/pull/10)。本记录接续[第一批实施与验收](PIPELINE_REPAIR_IMPLEMENTATION_2026-12-10.md)，不改写此前的测试快照和生产收据。

## 1. 已复现的剩余问题

| 入口 | 实际故障 | 修复后的行为 |
|---|---|---|
| HFS Ubuntu / Windows CI | runner 安装 SDK 10 后，默认仍选择预装的 SDK 11，构建被版本检查拒绝 | helper 目录的 `global.json` 固定 `10.0.405`；SDK 探测、构建和 CI 安装使用同一声明 |
| 无通知的首包复审 | 已完成包进入目录，但目录时间戳未变时，最多 60 秒不再枚举 | 无通知消费者最多 1 秒主动复查；通知模式保留原 60 秒校对 |
| CSV / TSV 完整 URL | 只生成来源链接，缺主机观察 | 每个接受的网站字面量同时形成 observation 和 source_link |
| CSV / TSV 裸 `www.` | 只有主机观察，缺可执行的查询投影 | 保留无 scheme 的原文事实，另外建立带明确假设的查询 URL |
| CSV 含糊换行 | 被旧兼容函数丢掉，没有诊断 | 输出定位到行、列、条目的 rejection，禁止发布截断主机 |
| CSV 编码 | 固定 UTF-8 且静默替换，UTF-16 等内容可能零提取 | 使用共享增量解码器：BOM、有效 charset、UTF-8 默认；保留实际错误字节跨度 |
| Catalog 导入 CSV | 按普通 TXT 扫描，把分隔符与下一列并入网址，实际得到零链接 | Catalog、正式解析和 inspect 共用 CSV 字段解析，保留相同来源链接 |
| CSV 原生捕获字段 | URL 内部换行被底层 URL 分析器吞掉，或错误日期列被另一列掩盖 | 先验证完整 URL 拼写；非空日期字段无效或年份冲突时，不产生原生捕获年份提示 |

## 2. HFS：构建成功与读取成功分别验收

旧提交 `a302bc7` 的 [HFS CI](https://github.com/Qesire/Creeperman/actions/runs/48542296214) 在两个系统上都报告选择了 `11.0.100`。这不是原件解析失败，也不是固定上游源码变脏。

修复提交 `fcb01f2` 的 [HFS CI](https://github.com/Qesire/Creeperman/actions/runs/48544548572) 已在 Ubuntu 和 Windows 通过真实构建、协议握手、bare / APM / hybrid / fragmented 文件系统读取。两个系统各 **52 passed / 1 skipped**。新增回归从指定 SDK 11 的调用目录运行完整 builder，仍必须采用固定 SDK 10，并实际启动产物。

固定 DiskArc 提交、拒绝上游已跟踪源码改动、只读范围读取、文件身份及资源叉覆盖缺口均保留。操作入口见[构建说明](../tools/classic_hfs/README.md)。

## 3. 首包复审：目录时间戳只能作提示

旧 [Windows 全量 CI](https://github.com/Qesire/Creeperman/actions/runs/48542296054) 的唯一失败发生在第二包开始打包后：第一包复审事件等待 12 秒超时。发送和打包本来已经分线程，不能通过把所有包先打完来解决。

受控对照先等待 Hub 完成空目录扫描，再保持目录签名不变，真实发送第一包。旧代码出现 **首包已完整落盘、Hub 无错误且零审核、12 秒超时**；修复后相同条件通过。另一个回归真实创建文件后恢复原目录 mtime，验证无通知消费者仍能发现新条目。原 12 秒验收、恢复后零重复和审核结果断言均保留。

该实验证明了目录发现的可复现缺陷。旧 CI 日志没有完整线程与文件系统元数据，不能把受控条件宣称为那次原生 Windows 故障的全部底层事实。提交 `4d4a8aa` 的 [CI](https://github.com/Qesire/Creeperman/actions/runs/48545012224) 已完成：Linux 全量 **2,876 passed / 33 skipped**，原生 Windows 全量 **2,880 passed / 29 skipped**，Temporal **5 passed**。这组结果对应 HFS 构建与首包复审修复，尚不包含后续 CSV 和补证路由改动。

## 4. CSV 的字段边界、解码与年份

CSV 仍由 Python 标准 CSV reader 负责引号、分隔符、嵌入换行和行号。新增物理行适配器在共享解码器之后运行，保留 CR、LF、CRLF；读取块边界不成为记录边界。中断继续抛出原传输异常，借用的输入流不被关闭，不将中断当 EOF。

Catalog 原先直接把 `.csv` 文档送入普通文本扫描。例如 `https://complete.example.org,1997-01-01` 的逗号和日期会并入主机分析，造成漏提。现按真实 `.csv` / `.tsv` 路径选择同一适配器，UTF-8 与 UTF-16 的整条 formal → inspect → Catalog 对照结果一致。相邻列的日期不进入网址上下文。

普通字段中的网址保留 `kind=csv_reference`、`reference_role=csv_field_reference`、`extraction.channel=csv_field_text`，并绑定原始物理行、列索引、列名及字段内字符跨度。`observed_year` 保持空值，`year_evidence_for_target=false`。查询所需的 scheme 不回填 `original_url`。

完整闭合的 URI 包络允许按已有共享规则还原续行；其他含糊换行产生 `ambiguous_literal_line_wrap`。带捕获字段的 URL 必须先通过完整拼写检查，避免 `urlsplit` 删除内部控制字符后悄悄改变原文。`csv_capture_field_invalid` 和 `csv_capture_year_conflict` 分别保留无效字段或冲突年份。普通出版年、创建时间和 `date` 列仍不能变成网站年度。

旧 `a302bc7` 与新代码的六组构造输入对照覆盖：HTTP、裸 www、含糊换行、UTF-16、原生 URL 换行、无效与有效捕获日期并存。对照只使用 `.example.org` 合成资料，不产生生产候选或 EED。

CSV 字段和 Help 正文中的裸 `www.` 也已接通 `reviewed_directory` 的显式条目合同。CSV 额外保留并核对行列位置；审核 decision 保留 `csv_record`，使接收端重验仍有相同字段证据。来源、原件/版次 SHA、权威、年份语义和精确条目选择器缺一不可。新的解释版本会使旧解释缓存失效，原始观察的空年份和无 scheme 拼写仍保持原样。

## 5. 补证队列实际消费审核动作

此前 `evidence_gap` 虽已保留逐项动作，CaptureEvidence 却没有消费这些动作：已 `qualified + score_pending` 的条目仍会请求 CDX；缺状态/MIME 的原生捕获提示，又会因已有年份被旧筛选门拦下。新接线复用现有 screen、target、provider 预算与退避，不另建生产队列。

| 审核事实 / 下一动作 | 实际执行 |
|---|---|
| `lookup_exact_host_year` | 只把该记录明确缺少的核心年份交给捕获查询 |
| 独立证据覆盖部分年份 | 从请求掩码中扣除已覆盖的 exact hostname-year |
| `qualified + score_pending` | 等待绑定计分 authority / rule version，不重复请求网络 |
| 目录条目范围、版次或来源合同仍待审核 | 保留具体来源审核动作；不替用户虚构合同或授年 |
| 新审核版本到达，旧 target 已排队 | 发 HTTP 前先核对当前 review 并等待重筛；跨年批量查询也按当前动作过滤 |
| 后续审核恢复 lookup，或另一有效来源仍支持该目标 | 恢复原 target / 采用可追溯替代 origin，不重置请求尝试和成本 |
| 成功筛选后审核文件暂时丢失或损坏 | 沿既有 screens 退避 900 秒；相同 SHA 的原字节恢复后重筛并恢复原键 |

`source_evidence_routing` 只建立可重建的连接内临时索引。它逐行验证侧车的 parser 绑定、行号、hostname、locator，并检查 coverage 中引用的见证确实存在于同一侧车的已验证 decision。只看一个格式正确的 `covered_years` 列表不能关闭查询。索引版本 token 跟随 SQLite 事务；外层回滚后，Python 缓存不会误报路由仍在。

Help 正文的 accepted `winhelp_text` 和 CSV 的 accepted `csv_field_text` 接到既有查询入口。裸 www 的 scheme 只出现在 query assumption。旧 `a302bc7` CSV 有一种中间形态：仅保留 `source_link`，但已有 accepted `channel=text` 和原字段定位。它现在作为 `retained_csv_link_query_hypothesis` 重筛，标明 `occurrence_confirmation=false`；不会把旧 parser 改成新观察。真实旧形态的整链回归核对了 parser、完成 manifest 与初始审核 manifest 的哈希不变。

新成对 CSV observation/source_link 共享审核结果。已覆盖或只缺计分配置时，配对 link 不能另开查询；确需补证时，一个 hostname-year 只产生一个现有目标。测试使用模拟捕获服务核对实际调用次数，不把“入队成功”代替“没有重复 HTTP”。

## 6. 验证记录

冻结代码的最终完整离线测试为 **2,936 passed / 0 failed / 37 skipped，279.58 秒**，使用真实固定 HFS helper。原生 Windows、固定 RSIforme 跨仓和 Temporal 条件由远端对应任务验证；本地跳过明细和日志摘要均保留在机器记录中。

发布前的分组验收包括：CSV/TSV、Catalog、inspect、共享扫描与流式解析 **243 passed**；CSV/Help 明确目录合同及既有资格组合 **57 passed**；补证关联组合 **151 passed**；独立补证风险组合 **110 passed**；旧 CSV 保留结果整链 **5 passed**。这些集合有重叠，不相加作为总测试数。

首轮完整运行只有 `test_tar_unknown_tables_and_graphs_do_not_invent_evidence` 失败：它仍要求 CSV 只输出 source_link。更新后的断言保留四条结构拒绝，检查两个投影均无网站年度，并核对相同字段/成员定位；相关 92 项先通过，再运行上述完整验收。

最终全量记录与代码摘要见 [机器可读验收](../audit/engineering/pipeline_repair_followup_validation_20261210.json)。该文件保存发布前的实际检查和已完成的跨平台 CI；新提交的完整远端结果以 [PR 的检查记录](https://github.com/Qesire/Creeperman/pull/10/checks) 为准。

## 7. 采用范围

本轮交付仓库修复，由用户部署。没有访问线上原件、租约数据库或结算库；用户报告的 26 次续读、10 次 HFS、19 项待审没有在本会话逐单恢复。原件消费后回收、保留解析结果重审、既有范围关闭规则和最新 B/A 差集不变。

本轮不提供已达到 30 万 EED/日的声明。吞吐验收必须读取实际净核心年度 EED 收据；代码测试数、可解析主机数和新增查询数均不能替代这个指标。
