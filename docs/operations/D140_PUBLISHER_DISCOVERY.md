# D140 出版物目录发现与续跑

`creeperman.d140.publisher_discovery` 将本地已保留的出版方目录、检索结果和刊页整理为下一批网址。它仅读本地原件，输出可交给现有调度器的 URL。请求授权、冷却、认领、采集、逐条证据判定以及最终入账仍由原有服务负责。解析器不访问外站，不生成网络授权，不修改账本，也不改变已冻结的 publisher_directories.py。

要将已见页面接入 Frontier、连续补取检索结果并交给 Worker，参见[持续供给配置与隔离实测](D140_CONTINUOUS_SUPPLY_20261227.md)。独立发现命令的输出仍只用于规划。

## 从本地接收回执恢复

在安装该版本的 Python 环境中运行以下命令。输入目录的两个子目录分别为 print 和 scout，对应文件为 fingerprint(url).json 回执和 SHA-256.body 原件。回执须绑定原 URL、HTTP 状态、长度和摘要。Scout 若有原有 catalog.json，放在 scout 子目录。

```sh
python -m creeperman.d140.publisher_discovery --root ../observatories --state ../publishers.state.json --output ../publishers.urls.json --site print
```

输出文件是绝对 URL 的 JSON 数组。标准输出给出本轮状态摘要、已取集合摘要、输出数组摘要和覆盖统计。把摘要与本次调度回执一起保存。下一轮使用相同的 state 路径。若已有授权但任务仍在处理，可把网址或任务键组成一个 JSON 数组并用 `--reserved ../inflight.json` 传入。它们只从本轮输出中扣除，原件到达前仍保留为缺口。

* `--expected` 可锁定上一轮状态摘要。状态缺失、被改写、丢子项或父项对不上时拒绝恢复。在另一路径从已核原件重建，可复核此前的检查点。
* `--site print` 或 `--site scout` 只过滤本次输出。若仅需黄页可用空的 `--years` 关闭期刊目录。若只需 Scout，可给 `--terms` 传一个内容为 `{}` 的文件。
* `--terms` 接收语言到关键词数组的 JSON 对象，例如 `{"zh":["工作室","企业"],"en":["library"]}`。默认有 118 个中文关键词和 33 个英文关键词。支持首页明示的中文、英文、西班牙文、日文、韩文语言选择器。仅中文及英文已有本地实物验证。每次启动需传入当次完整声明。关键词或年份改变时按新声明重建关系。
* `--credits` 接收按原 URL 索引的 JSON 对象。每个值含该页原件的 sha256 和非负整数 units，可另传正整数 elapsed_ms。同一轮需统一单位，优先用同一结算权威的已核净收益。离线可改用首次出现且在冻结 B 和旧 A 之外的主机年数量，须在评估报告标记该口径。反馈摘要不符时拒绝排名。

## 调度接口

```python
from pathlib import Path
import json
from creeperman.d140 import publisher_discovery as d

root = Path("../observatories")
cache = Path("../publishers.state.json")
catalog = json.loads((root / "scout/catalog.json").read_bytes())
plan = d.partitions(catalog=catalog)
prior = d.restore(cache) if cache.exists() else None
state = d.discover(plan, d.retained(root), previous=prior)
receipt = d.checkpoint(cache, state)
stats = d.coverage(state)
tasks = d.ranked(state, site="print", credits=verified_credits, reserved=inflight_urls)
```

任意已有内容库可实现 `load(site, url) -> bytes | None` 替代 d.retained。只向整理器交付与请求一致的已核原始字节。暂未获取时返回 None，损坏原件应抛出 ValueError。断点文件以临时文件和原子替换写入。处理新一批时，核对旧断点的状态摘要、已取集合、父 URL、父原件摘要、父记录摘要和链接位置。仍须检查原件是否存在。缺少父页时退回该页，不能沿用旧页产生的下游路线。来源页面变化后自动重算受影响的子链。发生异常的页面列在 state["problems"]，其余查询继续。

在现有主控接入时，tasks 各项的 key 为逻辑页键，url 为抓取地址，parent 携带父键、原 URL、原件 SHA-256、父记录摘要和行列位置。把当前已发出及在途的 URL 或 key 传给 reserved。调度前还要沿用主控的全局原件去重和来源授权。仅需给其他 Worker 下发当前缺页，后续任务由新到原页继续展开。

## 如何判断覆盖

**印刷黄页。** [Pastinter](https://dir.pastinter.net/) 的检索表单分语言、关键词。每一分区从第一页开始。后继任务取自原始 Next 网址，逐条核对同源、路径、检索词、筛选字段、书目范围和连续页码。页面真实链接中的 lot_ 前缀可能重复多次，抓取时保留出版方参数，比较书目范围时按后缀标识。分页总数和结果数须与上页一致。缺少下一页链接、跳页、行数变化或跨域地址会单列复核，不猜后续 URL。按发布者页面逐页走到终页，无手工前三页或每书 1000 条上限。

coverage 中 pages 是保留的检索响应数，rows 是目录行数，unique_ids 按目录 /url/ 详情 ID 去重。known_remaining 是所有已知分区的剩余页位总数，同一目录记录可能在不同关键词下多次出现。unmeasured 表示尚无第一页的分区。completed 仅代表已走到尾页的声明分区数量。按关键词走完不能证明馆藏所有条目均可检索。保留的 [项目说明](https://dir.pastinter.net/about) 明确存在未开放的分类。未见稳定的分类或 ISBN 分页入口，不构造虚拟全量接口。详情页和外部 Wayback 链接均不随检索自动下发。

**Scout。** [期刊索引](https://scout.wisc.edu/report/past) 按原始页面递减的刊期展开。用 catalog.json 中带哈希的原始索引页作为锚点，并回查每条记录的位置、日期属性和日期路径。无历史目录时，从官方首个索引页按上一页和下一页链接走到所选年度范围。只排实际存在的期号。listed、retained、sampled、pending 与 problems 分别表示列出、已留存、历史抽样但缺原件、待取和异常。历史抽样单列，既不重爬，也不宣称已有可复核原文。

**优先级。** 每个未结束的分区同时提供一个实际见证的下一页。无耗时记录时，按已有收益加一页全体样本平均值，再除以已评价页数加一，由高到低排队。未测量的查询取得总体均值，同分时优先较浅页，最后按 URL 排序。零收益页不会导致自动停采。若没有输入反馈，则按页码和 URL 排序。

**按耗时调度。** `publisher_stream.project_retained` 通过已核实回执的 seconds 提供向上取整的毫秒数。有计时反馈时，每个分区按已核页码截取最近四条评分，按（本分区合计收益 + 全池平均页收益）/（本分区合计耗时 + 全池平均页耗时）降序。全池使用同样的滚动样本，缺耗时的一页按有记录页面的平均耗时估算。保留同一主机年的首见归因。反复出现的 lot_ 在来源分组时按书目集合归一，原 URL 原样取证。

`publisher_window.advance(..., max_starts=N)` 限制这轮新发出的页数，设为 0 暂停。并发数由 capacity 单独控制，robots 等物理请求另计。遇到失败先派未失败的页面，普通分页每 8 次启动有一次轮换非首选分区的机会。轮换位置保存在 latest.json，新章节探索另计。每轮后重建发现状态并由新增回执刷新价格。短时间预算可缩小每轮新页数，让新回执尽早改变派发顺序。

已执行波次中，`pages` 计启动任务，`received_pages` 计收到正文的 HTTP 200，`failed_pages` 计未收到正文的任务。混合失败和全部失败均为 incomplete，成功的原件仍然有效。DNS 解析失败写入至少 30 秒来源冷却，重启时也读尝试记录。回执成功后仍需检查发现状态中的 problems。[真实搜索、派发和 OCR 验收](D140_OCR_DISPATCH_20261227.md)记录本次完整口径。

## 2026-12-21 离线实测

初始检查点摘要为 `d19dbf94cc7e77beb417b724f412b793ec8ef3431480959fd49ed95f6daec218`。

| 范围 | 复验结果 |
|---|---|
| Pastinter 初始 410 页 | 151 分区，11 完成，140 个下一页，0 异常 |
| 目录重复 | 4,025 行含 3,161 个不同详情 ID。69,051 个待走页位含跨分区重合 |
| 初始合格格式候选 | 5,195 个唯一主机年，其中 229 个在 B 与 prior-r6 旧 A 之外 |
| 逐轮隐藏第 2 至 5 页 | 按父页真实链接恢复 144、55、30、30 页，总计 259/259。最终检查点与整批构建相同 |
| 旧样本重排 | 同一页深度每次取排序前四分之一并向下取整，63 页覆盖 65 个候选。原有 259 页共 154 个候选 |
| 后续新取 57 页 | 与 5,195 个初始主机年去重后新增 773 个，B 与旧 A 外 64 个，前 35 页贡献 48 个 |
| Scout | 1996–2001 各年分别列出 51、51、51、51、52、50 期，共 306 期。304 期本地留存，另 2 期此前抽样 |
| 第二次续跑 | 已有 491 个检索页，用首批 140 条作为保留集后，排出 81 条不同的新后继 URL |

旧样本重排是回顾性对照，按收取时间给每个主机年首次出现的页面计一次。新到样本基于上次排名选择，没有随机对照组。上述数量不能换算成实际净 EED、全馆覆盖率或日吞吐。运行 `python -m pytest -q tests/test_d140_publisher_discovery.py tests/test_d140_publisher_directories.py` 复验代码。要同时回放实际语料，设置环境变量 D140_OBSERVATORIES 指向本地保留原件目录。
