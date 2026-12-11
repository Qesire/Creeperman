# 与基线保持同一准入基准

日期：2026-12-11（UTC+8）。用户明确要求：基线采用什么内容范围，新增来源就采用同一范围；即使是低质、SEO、成人、停放或重复模板，也不能自行排除。本轮在现有开发分支实现该要求，并接通保留结果的重新解释。

## 1. 当前执行原则

**内容质量不参与准入或 EED 计分。**记录来自原件、原始主机与年份对应、属于适用的网站证据类型时，普通网页、默认页和 SEO 模板使用相同的审核路径。发现排序按实际新增产出、取得成本和剩余供给安排，不另建优质网站门槛。

计数键继续是 `(year, exact_hostname)`，净贡献为：

\[
\mathrm{EED}_{\mathrm{new}}=
\sum_{(y,h)\in Q\setminus(B\cup A)}w(\mathrm{TLD}(h)).
\]

`Q` 是按适用来源证据规则形成的年度键，`B` 是基线，`A` 是最新累计结果。`h`、`www.h`、不同层级子域分别保留；正文相同不合并主机；固定 TLD 权重不因内容质量或网页语言改变。相同主机在不同年份分别判断。

真实原件中的异常主机形状也不能只因“看着像错误”剔除。解析器输出额外拼接了原文没有的后缀，才是原件对应关系错误。该区别已同时落实到发现、审核与正式导出。

## 2. 已删除的额外门槛

| 旧行为 | 本轮行为 | 实现 |
|---|---|---|
| `soft_http_error` 或未知质量标签触发额外扣留 | 整个 `quality_flags` 字段仅作诊断；真实身份、日期和字节冲突各用自己的验证状态 | `online.py`、`source_capture_evidence.py` |
| 三个及以上主机正文相同就进入特殊归属审核 | 保留 `shared_replay` 签名和数量，各主机继续普通审核 | `source_capture_evidence.export` |
| 可选正文签名解析失败使已核验原件降级 | 保存 `shared_replay_diagnostic`；可选诊断不决定证据资格 | `source_capture_evidence._replay_disposition` |
| 带软错误标题的回放不提取网址 | 继续扫描完整正文，引用始终标记为被链接目标的待证线索 | `online.run_online` |
| 注释、脚本内的 `<title>` 被当成真实文档标题 | 标准库 HTMLParser 读取文档标题；诊断最多读取 100,000 字符，找到标题或关闭 head 后提前结束 | `online.replay_result` |
| 相邻重复终端后缀一律排除 | 保留 `hostname_diagnostics`，检查原 URL 与输出主机是否确实一致 | `source_review.py`、`source_capture_evidence._suggest` |
| 已观察的导航链接指向 PDF/JPG/ZIP 等就不补证 | 文件扩展名不判断历史主机资格；原 URL 保留 | `source_capture_evidence._capture_url` |
| 原件成员位于 ads/software/setup/drivers 等目录就丢弃其中链接 | 已解析且可定位的真实链接进入原有候选流程，目录名不替代逐条判断 | `source_capture_evidence._suggest` |

标题诊断预算只作用于标题提示。完整正文仍交给统一 URL 提取器；测试将真实链接放在第 100,000 字符之后，确认没有随诊断一起截断。

成人、SEO、默认页和重复模板来源在既有发现链中本来没有主题黑名单。本轮固定了 Finding aid HTML → 来源候选 → Pages 相关性 → 原件文件候选的集成回归，确保不同标签获得同一类型与优先级，相同正文不抹掉不同原件 URL。

## 3. 获取阶段保留所有响应类别

新 CDX 查询范围为 `cdx-all-responses-20261211-v2`。IA 与 Arquivo 的默认 lookup、年度分页和结果 Catalog 不再预先要求历史 `200 + text/html`。

以下记录都保留真实原 URL、捕获时间、状态、MIME 和原始响应定位：

- 301/302 重定向；
- 401/403/404 等历史响应；
- 200 文本、PDF、图片等非 HTML 内容；
- `warc/revisit` 等需要继续解释的索引记录。

Arquivo 使用 pywb 字段名与显式正则修饰：`~url:` 和 `~timestamp:` 对应主机与年份范围。`status`/`mime` 缺失的最小索引记录用 `-` 表示未知，并附 `missing_index_fields`；不会因为一个 revisit 缺状态而丢掉同一响应里的其他捕获。原始 NDJSON 保持原样。协议依据：[Arquivo CDX API](https://github.com/arquivo/pwa-technologies/wiki/URL-search:-CDX-server-API)、[pywb CDXJ API](https://pywb.readthedocs.io/en/latest/manual/cdxserver_api.html)。

年度分页完整保留原始响应页。待审代表优先选择现有审核配置可直接处理的记录，跨页比较，防止第一页的重定向遮住后页的既有可自动处理捕获。其它类别仍在完整回执中；没有这类优先记录时，非 200/非 HTML 同样可以成为待审代表。

本地索引复用也读取真实状态/MIME，逐条核验至找到可复用记录；前一条迁移记录或坏候选不会挡住后面的有效 WARC，不为已经保存的证人重复发送请求。

获取记录与判定年度资格分别在既有模块完成。原 `capture_auto_v1` 是项目特定的自动判定配置，不代表全部来源的统一门槛。非 200/非 HTML 进入待审后，按具体来源的证据规则解释；本轮没有把它们改写成 200，也没有将其一律计入 EED。

任务书 §IV、§XIV 将 exact-host、目标年 CDX 列为证据模式，没有规定所有路线必须 200/HTML/回放正文。可信保管方摘录的 `non-error` 字段要求按该来源本身的语义解释。当前任务包没有基线逐项 HTTP 验收账本，因此不声称已证实官方统一接受某个错误状态。[正式材料](competition/README.md) · [来源核对](SOURCES_AND_AUDIT.md)

## 4. 新旧请求范围不会混用

| 对象 | 处理方式 |
|---|---|
| 新 lookup / verify job | 顶层写入新 `query_scope`，参与 job ID；相同输入不会撞到旧窄查询 checkpoint |
| 没有范围字段的历史 job | 按 `status200-html-cdx-v1` 原语义执行；已完成记录原样复用 |
| Catalog 导入 | manifest、单条结果和 job 的已声明范围必须一致；历史缺字段仍兼容 |
| 旧年度窄查询阳性 | 可零网络复验并导出，标记 `legacy_response_filters`；不把旧范围完成解释为新范围完成 |
| 旧窄查询空结果 | 不能作为新全状态范围的空结果；网络缓存按完整请求 URL 隔离 |
| 年度累计请求预算 | 保持原 frame identity 与已付成本，不靠换版本重置预算 |
| 未知 query scope | 明确失败，不默认为宽或窄查询 |

旧回执兼容还包含一个实际字段差异：旧 Arquivo 解释器把整数 `200` 投影为字符串 `"200"`。验证旧证人时，只兼容这个原始状态确为整数 200、MIME 为 HTML、其它字段逐项相同的旧投影；新记录保留原类型。不会对任意状态作宽泛强制转换。

## 5. 已保留结果如何恢复

### 5.1 内容提示造成的旧待审状态

现有 `source_capture_evidence --export` 会从保留原文和索引重新核验。旧 `replay_quality_review`、`replay_attribution_review` 不再因历史状态阻止普通审核。原 receipt、候选原字节和数据库不改写。

### 5.2 旧回放遗漏的正文链接

现有 `export-observations` 已接通本地补提取。仅当直接回放旧记录没有 `references_ref`、但保留了 `response_ref` 时，核对原件 SHA、请求/实际 URL、捕获时间和可用 archive digest 后，再使用统一 `html_clues`。

```bash
creeperman export-observations \
  --store EXISTING_OBJECT_STORE \
  --db EXISTING_CATALOG_SQLITE \
  --out work/recovered-observations.jsonl
```

这些是路径占位符；使用实际节点已有对象库和 Catalog。导出新增来源线索，不发 HTTP，也不改旧完成任务。每条补提取记录带 `source_response_ref`、`catalog_manifest`、`catalog_ordinal` 和 `reference_projection=retained-replay-references-v1`，且 `year_evidence_for_target=False`。

已有 sidecar 继续直接读取，不重复生成；缓存复用正文也保持普通引用语义。缺原件或身份/日期/摘要冲突会报告具体错误，不静默声称已补提取成功。

### 5.3 重复后缀曾被误排除的解析结果

审核解释版本提升为 `source-review-literal-repeated-suffix-20261211-v7`。旧解释 sidecar 不能继续覆盖新解释；可用既有按 `--job` 指定的保留结果重审入口处理。原政策哈希、来源规则、B/A 与原 parser 字节保持可追溯。[按任务重审](DIRECTORY_EDITION_REVIEW_2026-12-06.md)

## 6. 验收与交付范围

回归覆盖内容标签同等准入、共享正文独立主机、真实/伪标题、全正文链接、新旧查询身份、完整分页、旧窄回执、Catalog scope 绑定、实际状态/MIME保留、来源规则判定、精确 B/A 差集和旧保留正文恢复。真实原 URL 不匹配、年份冲突、原件摘要不符及迁移日期问题继续产生相应证据状态。

所有新增数据都是隔离工程样本。该变更交付代码和可复验的行为，不报告生产新增 EED，也没有重新打开已关闭采集窗口。生产已有 400/218 原始查询回执与最新成员表未挂载，历史实际过滤分布仍由原回执审计回答。

本地合并回归 **416 passed，1 deselected**（15.35 秒），覆盖 24 个测试文件；独立交叉审查发现的旧状态投影、L1首条遮蔽、Catalog范围不一致问题均已修复并固化回归。唯一未在本地复跑通过的是需要 RE2 的正文 DSL 专项：当前环境未安装该原生依赖，完整 CI 会安装并执行它，不通过替换正则引擎或修改预期掩盖依赖缺口。当前提交的 Linux、Windows、Temporal 验收记录见 [PR #11](https://github.com/Qesire/Creeperman/pull/11)。

### Windows 并发验收续修

首轮提交 `c50a041` 的 [CI #153](https://github.com/Qesire/Creeperman/actions/runs/48795683631) 中，Linux 为 3375 passed / 33 skipped，Temporal 为 5 passed；Windows 为 3378 passed / 29 skipped / 1 failed，新增准入及恢复测试全部通过，含本地缺 RE2 的 DSL 专项。唯一失败来自既有四线程冷建基线索引用例：锁前写入哨兵字节与另一句柄已取得的 Windows 字节锁冲突，`locking.py` 的 `flush()` 抛出 `PermissionError`。

随后修复删除了锁前初始化写入，直接在空文件或已有文件上锁定 `[0,1)`；锁文件不删除、不替换，原等待、快速失败和异常释放语义保留。[Python msvcrt](https://docs.python.org/3.12/library/msvcrt.html) 与 [Microsoft CRT](https://learn.microsoft.com/en-us/cpp/c-runtime-library/reference/locking?view=msvc-170) 都明确允许锁定超过 EOF 的字节，无须先扩展文件。

新增回归稳定复现旧代码的写入失败，并验证等待/立即Busy、空与旧哨兵文件兼容、异常释放，以及真实文件权限错误不会被吞掉。锁、基线索引及相关维护/恢复调用链的本地回归为 **73 passed / 5 skipped**（平台限定项）。新提交继续运行全套跨平台 CI，结果更新在同一 PR，不将首轮失败改写为成功或靠重复运行掩盖竞态。
