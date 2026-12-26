# D140 期刊目录试验与留存线索复核

## 新发现如何排队

在 D112 的现有搜索轮次内试验 ISP 名录、地方网站指南、Power Play 评分专栏、专题网站目录、多语种网址目录和专题资源列表。每组分别查询 1996 至 2001 年的出版物。标题只决定试验顺序，不能证明其中有网址或给网站定年。普通 ERIC、NASA 文章继续按已有系列反馈调度。

`periodical.Producer` 在搜索前读取自身状态目录下的 `growth.json`。使用 discovery 节点时，它位于该节点状态目录的 `periodical/growth.json`。默认关闭。控制端可原子写入下述文件，下一次新搜索轮次生效。

```json
{"schema":"d140.issue-growth.v1","enabled":true}
```

可选字段 `families` 和 `years` 指定试验范围和顺序。默认按 2001 到 1996 年依次试验 `isp`、`regional`、`rated`、`subject`、`web`、`resources`。例如以下配置仅试验 1997、1998 年 ISP 和地方目录。

```json
{"schema":"d140.issue-growth.v1","enabled":true,"families":["isp","regional"],"years":[1997,1998]}
```

试验范围只接受内置组名与有效年份，不能注入新的 URL、查询表达式或外部权限。缺失开关或 `enabled=false` 恢复原 D112 逻辑。格式无效时继续普通供给，并在该轮成功处理的普通页诊断中报告 `invalid_config_using_d112`。

`issue_growth.choose` 接收原有 D112 选择器及日期窗口选择器的结果。对同一规范查询，历史主题不同或第一页省略页码时仍可识别已尝试记录。只有上一页完整成功且仍有结果才选下一页。普通搜索与目录试验都有库存时交替运行，D112 历史断点续传另按原机制处理。沿用原授权、请求成本与冷却，未获授权不会消耗一个试验轮次。

启用时把完整的规范化配置写入 `decisions.features.issue_growth` 后计算决定摘要。回滚只影响新的搜索轮次，已取得的响应按原决定重放，已封存的发布批次按原发送位置续传。不要删除 `discovery.sqlite`、查询回执或页缓存。每页诊断 `issue_growth.accepted_titles` 只统计经过 D112 准入和历史去重的题名命中数，不代表来源已消费或网站已通过审核。

`prioritize` 仅重排 D112 已选入的行。原有访问资格、版次、查询凭据、文档位置、D112 预约、去重和抽样结果都不变。`aliases` 适用于原始查询页摘要已经核对的行。它复算系列、日期和标准化标题的 D112 别名，不明标题不得写入映射。别名仅用于估计价值，不跨版次复用网站、日期或项目身份。

`issue_growth.hint(edition, aliases=None)` 读取版次 ID 与可选的已核别名。对不透明的微缩版 ID，还可核验已准入的 D112 查询主题、原始年份、回执格式及规范查询 URL 是否匹配内置试验，阶层名使用 `-trial` 后缀。返回 `(rank, category)` 或空值。ISP 与地方目录对应 A2，纸质网址目录与专题资源试验对应 A4。保留采集角色 `ocr`，继续让实际补证、结算与成本影响排序。一个标题或出版年份不触发全系列放量或暂停。

## 旧 D139 台账的增量复查

以下命令在安装了当前包的环境中运行。输入包括已停止写入并完成 WAL 合并的旧台账、副本旁边的小型下载回执、既有年度基线索引和指定的审核快照。输出使用独立目录。可省略 `--covered` 查看完整清单。

```sh
python -m creeperman.d140.issue_growth_history \
  --ledger /snapshot/collector/source-ledger.sqlite3 \
  --review /snapshot/prior/review.json \
  --baseline-cache /snapshot/cache/baseline \
  --covered /snapshot/periodical-targets.json \
  --cache /work/issue-growth.sqlite \
  --output /work/issue-growth.json
```

`advance(cache, ledger, limit=8192)` 仅读取上次位置之后的版次。源台账按只读不可变快照打开，可在同一路径继续扫描保留原行顺序的追加快照。源台账有未合并 WAL、上个位置的版次或摘要改变、观测顺序或整组压缩观测摘要不匹配时，本页不会推进。替换为不同来源快照或更换筛选规则时使用独立投影文件。

筛选逐版核对下载网址、两个 SHA-256、字节数、出版日期、原文件名和每条观测的出处。保留出版时间的原始精度，例如 `1998-00-00` 只表示 1998 年，`1998-05-00` 只表示 1998 年 5 月。冲突日期、纯主机名、邮件地址、修复拼写、缺失位置以及裸 `www.<单标签>` 都不会变成完整网址。

`worklist(cache, index, prior, covered=())` 在独立投影上复核指定 B 与 A，避免重扫旧台账。相同主机年有多份观测时，优先保留完整网址。旧 v1 条目有时仅保留明确的 HTTP(S) 协议和主机，此时 `literal_url` 为 null，不补路径。重复运行用同一个工单摘要，已排入复核的键可通过 `covered` 排除。输出中的 `exact_host_years` 表示以刊年为检索条件的候选数，不能作为新增记录或净 EED。与生产 A 的差集须在实际复核时重新检查。

## 有原件时的目录复核

在独立审核环境中，`issue_growth_review.draft(item, metadata_bytes, body, index=index, prior=prior)` 接收 `edition_awards.packet` 已核验的 D140 批次和保留的原始元数据、OCR 字节。它只读取已保存的解析段，不重新执行采集或 OCR。

已知 Power Play 版式复用 `periodical_lists.inspect` 及 `spec`。目录字段必须有标题、评分、明确网址、可绑定的刊年，以及完全相同的已验收 D140 行。输出保留批内行号、原始行摘要、字节位置、入口选择器和证据。其他目录需要再核版式。普通引用、标题命中与缺失原件的 D139 观测不能直接进入年度账本。

草稿使用独立的 `d140.periodical-review-draft.v1`，没有审批权限。只有已审核的逐项选择器通过当前授权策略、冻结版本与 `edition_awards` 的复核后，才可进入单写者结算。

## 经独立采纳后的逐项结算

期刊规则由 `issue_growth_review.freeze` 记录独立留出验证。开发组、留出组必须分离，留出中需同时包含正负例，核验实际输出与独立预期的摘要。规则版本只绑定期刊实现与任务书摘要，不改动 Pastinter、Scout 或 LSM 的既有版本。合成数据证明仅适用于合成环境。只有审核端持有的 `registry` 和 `history` 可表达采纳与回滚，采集节点不得提供或覆盖这些输入。

```python
from creeperman.d140 import edition_awards, issue_growth_review

item = edition_awards.packet(inbox, batch_id, review_version)
plan = issue_growth_review.compile_plan(
    item, metadata_bytes, body, index=baseline, context=review_context,
    frozen=frozen_sha256, registry=registry, history=history,
    wall_millis=recorded_review_millis,
)
```

接口只读。没有生效的独立采纳、采纳已回滚或没有合格条目时返回 `None`。只有相同数据种类、授权、规则和审核策略可形成 T2 逐条请求。请求包含批内行号、原行摘要、选择器、字段见证、采用凭据和既有成本。重复处理同一请求复用已记录的审核耗时。审核端将批准的计划按规范摘要交给原有 `edition_awards.drain`，由单写者重读已验收段、复核 B、检查最新 A 并结算。审核前形成的草稿或计划不增加 EED。

当前普通 D140 段只携带证据与摘要。原件已释放且无其他留存时，无法仅凭段内网址重建版式。增量部署要在现有采集取得元数据和 OCR 时识别已批准版式，按原件摘要关联一次留存，待独立审核完成后按原件保留策略清理。禁止为版式复核自动重新下载。目录试验开关只控制发现与顺序，不开启原件留存或授予结算权。

## 限定新增日检索的范围

`families` 和 `years` 同时约束固定试探与后续 addeddate 查询。例如仅选 `rated` 与 1999 年，续跑也会带上 Power Play 集合与年份约束。历史上更宽的同日查询必须每页成功、页号连续、总数一致且收齐对应条目，才能抵扣子范围查询。失败或缺页不能证明当天已覆盖。常规 D112 轮次和未限制的默认配置沿用原有范围。详情见[来源选择与材料覆盖](D140_DIRECT_MATERIAL_ROUTES_20261227.md)。
