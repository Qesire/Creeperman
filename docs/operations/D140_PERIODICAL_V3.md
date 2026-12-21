# D140 期刊 OCR 与持续诊断

## 版次和位置

采集端继续执行 [v2 的公开原件与刊期校验](D140_PERIODICAL_V2.md)。v3 按完整的域名检查 253 字符总长和每个标签 63 字符的限制，保留原始字节位置。显式 HTTP(S) 或 www 标志允许清理分隔符附近的空白，并可处理句点后的单次换行。原始文字没有给出的协议、主机变体、路径或年份都不补写。修复项的 `repair` 为 `authority-space-v1`，`original_url` 和 `observed_year` 均为空。任务书第 199 段要求隔离裸 `www.<单标签>`。数字变体如 `www2.com` 按原文独立处理，不推断为 `www.com`。

旧版会把 `http://a . b . c . d . e . f . g . h . i . com . org` 截在 `.com`。v3 先标出完整字节区间，再由固定的 D139 排序器选择其余原文出现。仅在修复片段内部出现的前缀或后缀不会单独进入补证。相同主机若在别处具有独立文字或完整网址，仍可入选。合成回归包含 9,529 个这样的 11 标签网址和对应无空格版本，逐个检查主机、原始位置和缺年状态。

## 切换和回放

| 协议键 | 对应解析器 | 处理范围 |
| --- | --- | --- |
| `periodical` | `84e1eb73…` | 旧版原始日期和 OCR 选择 |
| `periodical-v2` | `a799c786…` | 扩展刊期和短 OCR，原修复规则 |
| `periodical-v3` | `native.version("periodical")` | v2 原件校验与完整主机修复 |

升级的 Worker 同时公布三个版本。旧任务和回执按各自 ID 领取或复核。v3 默认用于新任务。调用 `edition_upgrade.migrate_v3(frontier)` 可预览 v2 尚未尝试的 READY、DEFERRED 任务，显式传入 `apply=True` 才执行。分页使用返回的 `next_after`。任何已有请求、在途、已交付、恢复或已有正文收据的任务都不由该入口重新派发。已持有的旧原件供离线复核，不能因修改清洗规则就再次下载。

离线比较仍使用固定 D139 提取器。若旧版不能选择该版次，比较报告中的 `selection` 会记录经 v2 选择的原因。回放要求区间外的独立记录保持一致，按 `excluded_fragments`、`independent_literals` 和 `repaired_references` 分列受影响的原片段、重新选中的独立原文和修复条数。离线比较不贡献生产 EED。

## 持续诊断

`periodical_feedback.tick(controller)` 读取 `controller.fcfg` 指向的 Frontier，核对角色和数据种类。从上次记录的尝试行继续读取，未完成的请求另存为待查行，不阻塞后续已完成报告。再次检查待查行只访问数据库。结果存放在 `controller.status.parent` 下。

| 文件 | 用途 |
| --- | --- |
| `periodical-feedback.sqlite` | 投影位置、未回报尝试、时段统计、工作单和调度租约 |
| `periodical-diagnostics.json` | 累计分类、最近 24 个 UTC 小时区间按适配器拆分的统计和优先工作单 |

返回值的 `cursor` 与 `target` 表示整个 Frontier 的尝试位置，`pending` 表示还有未读页。`awaiting_report` 单列已见但尚未回报的期刊请求。`attempts` 只统计已回报的期刊尝试。`open_tickets`、`leased_tickets` 表示待领和租用中的数量。`sha256` 是 JSON 对象的规范化摘要。时段统计覆盖当前小时和之前 23 个完整小时。全部计数表示尝试成本，不能当作主机年或净 EED。

独立调用时，`refresh(cache_path, frontier_path, owner, kind, output_path, now=timestamp)` 默认读取至多 8,192 条新增尝试和 256 条待查记录。快照默认列出 32 张工作单，完整队列保存在数据库中。读取前沿和调度工作单使用不同的数据库。不要清空诊断库以刷新看板，否则会丢失工作单处理状态。

工作单按系列、解析器版本和原因合并，保留可核的尝试及回执摘要。领取后的样本保持冻结，同类新失败归入下一张工作单。租约到期可重新分配，过期令牌无法写回。提交的是离线调查回执 SHA-256，只有相同令牌、相同摘要可以幂等确认。

```python
import time
from creeperman.d140 import periodical_feedback as feedback

job = feedback.claim(cache_path, "ocr-review", now=time.time(), seconds=900)
if job:
    receipt = inspect_retained_receipts(job["observed"])
    feedback.resolve(cache_path, job["ticket"], job["lease"], receipt.sha256, now=time.time())
```

示例中的 `inspect_retained_receipts` 由独立审核端实现。诊断接口不执行工作单内容，不发 HTTP 请求、不重置旧任务、不修改来源权限或年度账本。期刊仍按补证结果评价，缺年失败统计不触发全系列暂停。
