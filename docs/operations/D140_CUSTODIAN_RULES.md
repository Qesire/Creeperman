# D140 逐站原始证据复核

任务书要求目标主机和年份能追溯到同一条站点证据。原件由主控从已认证的取件回执恢复。以下函数仅在主控或受信批处理程序中使用。普通 Worker 不能通过自报哈希、年份、来源或审核人取得认证。所有结果仍须由唯一结算端对当时的 B 和 A 去重。

## 调用

```python
from creeperman.d140 import custodian_rules, drum_graph

kwargs = dict(task=task, context=review_context, receipt=authenticated_receipt,
              location=original_location, reviewer=approved_reviewer)
rows = custodian_rules.pandora_decisions(html_bytes, **kwargs)
```

`task` 使用原始任务的 `source_url`、`source_id`、`origin_family`、`format` 和 `input={sha256,bytes}`。证据保存完整任务指纹。已审核的逐项观察经过旧 `source_review` 和 `competition_export` 两层判断。当前与历史 TLD 直接继承相同 ReviewContext。只有已认证的 HTTP 取件回执才能证明传输来源，校验和只证明字节一致。原件摘要不能用归一化切片的摘要代替。

- `pandora(data, source_url=..., input_sha256=..., tep=...)` 单独提取 NLA 实例。支持原站及完整 IA 原样回放、pan、nph-arch、parchive、刊期标题后置日期和归档标签前置日期。实例路径内的目标主机才是主体。路径日期与可见 Archived 日期须一致。保留原文、行号和字节列，补齐 URL 解析所需的协议时在见证中记明。专题、刊名年份和 IA 回放年不计入。
- `webkb_decisions(original_bytes, **kwargs)` 用 CMU 原包和旧时间规则重放网页本身的 HTTP Date。集合年份、Last-Modified 和普通出链不能给目标站定年。
- `retained_decision(task=..., record=..., line=..., context=..., rules=..., location=..., receipt=...)` 复用已经核实的原始解析行和绑定规则，支持原生网页、抓取索引、逐站衍生数据、JISC 两种图端点及 DMOZ 目录。WARC、ARC 保持退出。JISC 年份来自来源抓取，图中目标可作为站点证据，不声称目标 HTTP 状态。
- `drum_graph.inspect_members(path, source_url=..., input_sha256=..., input_bytes=...)` 和 `iter_edges(inventory, member)` 可先流式筛键。将差集传给 `drum_graph.drum_decisions(path, wanted={(host, year)}, **kwargs)` 重新读取证明。UMN DRUM DOI 10.13020/D62684 的 01 至 16 分卷共用规则。第 3 列 YYYYMMDD 必须为真实日历日期。前两列按原拼写分别校验，不增删 www。图证据不构造 HTTP 响应。每行保留源卷、恢复路径、成员、字节区间、原行和角色。残卷只认同目录同名 Hadoop 校验表能验证的完整块，并丢弃末尾半行。哈希对应实际取得的前缀。
- `arquivo_rows(data, input_sha256=...)` 只筛原始 URL 版本表。调用 `arquivo_decisions(data, capture_indexes={索引号: 已核准的时间语义出处}, **kwargs)` 前需有可追溯的官方版本和子集时间语义。不要从 SURT 猜测 www 或把迁移文件时间当抓取时间。

## 只读复验

设定 PYTHONPATH 为仓库的 src 后执行以下命令。输出只有摘要。回放会重新计算六个年度基线的 SHA-256。

```text
python -m pytest -q tests/test_d140_custodian_rules.py
python scripts/replay_d140_custodian.py --work G:/Creeperman/work --cmu G:/1996-2001KnowledgeDiscoveryCompetition/work/creeperman-v02-20261124/materials --inventory ../drum-current.json --out ../../outputs/D140-custodian-replay.json
```

历史对照为 prior-r6 的 495 项与 live-d140 冻结策略，历史 TLD 附表为空。36 份 NLA 题录中，34 条历史对照均精确匹配，含后续另取的两份题录中的两条。该对照是历史回放，不能外推新题录收益。WebKB 的 8,076 条网页证据中 754 个主机年，基线外 6 个，全部已收。NLA 基线外 13 个也全部已收。DRUM 完整五成员与新增可验前缀的 3,957 和 596 个基线外键均未通过同一 TLD 策略，这一结果不覆盖剩余卷。四个 CDX 归一化切片和 Arquivo.pt 映射只做预筛，两路各有一个合格主机名落在旧 B/A 之外，均需回查原件与现行账本。此回放没有生产入账或净 EED 声明。
