# D140 逐项审核刊内网站目录与印刷互联网黄页

规则依据是任务书《Internet Digital Ark Project 1020 Update》正文 XML 段 45–47、194–199。出版年只能支持该年明确列出的网站。整期年份不会自动赋给正文中的引用、提及、广告、作者署名、页脚、目录导航、邮件地址、FTP 地址或父域名。年度入账仍需经过原件、解析行、主机语义、权威 A 和冻结 B 的复核。

## 来源与年证据

* [The Scout Report](https://scout.wisc.edu/report/past) 由 Wisconsin 大学 Internet Scout 编辑。识别具体日期标题及卷号题名，刊头日期必须与真实日历和版次路径吻合。早期无日期类名的 h3、日月间距和句点变体也可识别。只收正文内有编号、有栏目标题且逐行展示的原文 HTTP(S) 地址，保留期名、日期、锚点、标题和网址行列。导航、正文叙述及错误标记不继承刊期。
* [Pastinter 的项目说明](https://dir.pastinter.net/about) 将数据定义为纸质 Internet Directory / Internet Yellow Pages 的 URL 转录。[保留书目](https://dir.pastinter.net/books) 中的完整书名和该版 Publication date 是日期依据。检索页必须在同一条目中出现书名、Title 字段、展示网址及相同的 Visit live 链接。详情页限定 Book Title / URL Information in book 表。页面生成时间、Wayback 导航、书名中的目标年、印次推测、另一版本均不用于定年。
* 书名中 2001/2002 的两册《因特网黄页网址簿》对应 200012/200112。《全球中文网址速查手册》和第二版分别为 199906 与 200101。Que 和 Dummies 两册在书目共用一个 ISBN，按唯一完整书名区分。重复同名、月份无效、重印日期混合或缺日期均不可自动定年。未单独核验纸本影印件，也不能从出版年月推断某站建立时间或首印日期。
* 两本书各自明确列出同一网址时，可分别支持各自的出版年份。同一解析行同一年只选择一次，其他同年版本保留在 corroborating。网址的 wwww 等异常拼写原样保留并标为待核，不推断 www 变体。

## 接入

```python
from creeperman.d140 import publisher_directories as pd

catalog = pd.books(pd.PRINT + "/books", retained_books_bytes)
for e in pd.entries(task["source_url"], original_bytes, catalog=catalog):
    spec = pd.spec(task, e)
    # Group by source URL, original SHA-256 and e["year"].
    # Join e["selector"] to a unique original parser observation.
```

Scout 可省略 catalog。控制端自行读取并保留已核验的书目字节和书页，不采信采集节点自行给出的年证据。selector 的 position 是 HTMLParser 解码后的行号与列偏移，起点分别为 1 和 0。匹配 source_review.directory_entry_selector 后，再从已保留的原 JSONL 字节填 line 与 row_sha256，送交 edition_awards。spec.reviewer 是可重放的算法名。程序没有独立审查人的身份，也不会自行写 A。

## 离线重放

在已安装本地项目和可选 source 依赖的环境下运行下列命令。审计脚本用 lxml 作单元格级独立比对，运行时规则只依赖标准库。

```sh
python -m pytest -q tests/test_d140_publisher_directories.py
python scripts/audit_publisher_directories.py --root ../observatories --review "$R6/prior-r6/review.json" --index "$R6/verify-r6/cache/baseline" --proposals ../portal-proposed.json
```

输入目录遵守原观测器格式，文件为 fingerprint(url).json 回执和 SHA-256.body 原件。脚本验证长度、哈希、目录和原生解析位置，按检索词或刊期月份整组分割。可加 `--family print` 单独刷新黄页。输出为私有文件，records 按主机年去重，包含原件和书目定位、完整 entry、旧 A 命中提示、异常与备用证明。详情页优先，不强制额外请求。不得把私有清单及路径提交到仓库。旧 A 快照只能预估，实时净 EED 以主控权威结算为准。

## 2026-12-21 本地既有原件回放

语料清单摘要为 `a6c161a7fa6d8c1628a3df8816f226fd144515280e80b75e2dd78910c5d39321`。书目原件 SHA-256 为 `c8cf8ab9a8999d5bdcdc831fe605ad1365a25611f7baecdd83a1f0947133144e`。

| 样本 | 页 | 可定位条目 | 唯一主机年 | B 外 | 旧 A 命中 |
|---|---:|---:|---:|---:|---:|
| Scout 全部 | 304 | 8071 | 5196 | 0 | 0 |
| Scout 回顾性留出 | 57 | 1584 | 1165 | 0 | 0 |
| 黄页全部 | 177 | 2672 | 2029 | 39 | 0 |
| 黄页回顾性留出 | 37 | 583 | 524 | 10 | 0 |
| 规则固定后另到的首批 118 页黄页 | 118 | 2242 | 1983 | 84 | 0 |
| 两批黄页合计，重新去重 | 295 | 4914 | 3737 | 123 | 0 |

回顾性留出已包含在首批样本内。语料摘要对应首批 304 期 Scout 和 177 页黄页。另取 09:16:33 UTC 起到达的 118 个检索页作为规则固定后的时间留出，跨批次有重复主机年。两批黄页合并后，1999、2000、2001 年分别有 3、103、17 个 B 外主机年。所有入选条目均通过独立 DOM 解析和原生位置比对，未做人工双盲认证。优先扩展有实测 B 外产出的中文黄页，Scout 同批次不再重复抓取。

## 期刊 OCR 缺口复核

只读打开 D139 的 source-ledger.sqlite3 后调用 `periodical_lists.retained_targets(db, index, prior)`。index 为本期完整 B，prior 为已审核主机年集合。只选已识别的期刊版式或明确标注网站指南的题名，过滤 B 与 prior 后按同名同年分组，保留备用原件 ID。2026-12-21 实测 73 期的 1734 条观察中有 541 条明确网址。分组后 34 期共 272 个原件内缺口，跨原件去重为 244 个主机年。优先核查 ERIC_ED447797、ERIC_ED455993 及 smart-computing-pc-novice-guide-to-the-web-vol-7-issue-7。三者旧 OCR 均已释放，留下的上下文摘要不足以证明属于正式网站名录。

本地有原件时，`periodical_lists.inspect(edition, metadata_bytes, body, source_file, index=index, prior=prior, records=records)` 复核原件、出版年份、单条栏目结构及原有解析位置。若该主机首次出现在正文，旧版只留下正文位置，不能把该位置套在随后出现的正式目录行。返回的 gaps 只供复核，entries 是拟审条目。接入前需验证控制器能从受信 OCR 记录生成同一字节位置 selector。

真实样例 powerplaymagazine-1996-13 含网站评分专栏，规则定位 27 个结构化字段，其中 12 个匹配名称，1 个为未知顶级域。馆藏标题和刊内特别号年份有冲突，全部止于复核。钱币目录的展示广告、署名、正文引用及无标题网址不满足此项规则。将 D140_RETAINED_PERIODICALS 指向本地保留 .ocr 和 .meta 的目录后运行 `python -m pytest -q tests/test_d140_periodical_lists.py` 可重放混年反例。当前没有同一类完整、日期无冲突且合格的独立实物正例，不应自动放量。

## 从发现检查点送到逐项复核

参考[来源选择与覆盖检查](D140_DIRECT_MATERIAL_ROUTES_20261227.md)。`publisher_stream.project_retained` 用本地检查点核对每页原收据、检索表单、父页、分页链接与内容摘要。检索页出现过的详情 ID 只用于寻找既有详情原件。重复 ID 只取一份，未见父页的孤立详情不参与投影。缺件不自动重抓。

当存在多个来源都能证明同一主机年时，先匹配真实解析行，再在可用的证据中选取。网页 URL、摘要、长度、选择器与验收状态必须一致，歧义行不参与送审。审核端调用以下接口，输入为已配置的本地审核上下文、只读基线对象、受信任的规则采纳记录和处理完成的批次。

```python
from creeperman.d140 import publisher_stream

result = publisher_stream.compile_retained(
    cache_path, root=observatory_root, state=verified_checkpoint,
    inbox=inbox, batches=[(b["batch_id"], b["review_version"]) for b in processed_batches],
    context=coordinator.review, index=coordinator._baseline(),
    history=adoption_history, registry=approved_registry, reviewer=reviewer_id,
)
```

- `active` 给出在当前权威身份和审核策略下生效的规则。无采纳、已回滚或缺少匹配批次时，相应原件不生成计划。版本失效、原件被改或解析段摘要变化会停止该次处理。
- `unmatched` 是扣除给定历史排除集后，当前没有唯一可用解析行的 B 外候选。检查原始批次、解析位置和授权记录。仅保存于私有审核端。普通 `project_retained` 若没有传入 `slices`，只提供初筛，不代表已匹配解析行。
- `credits` 延续首次出现的页级候选统计，供既有检索分区排序使用。每个主机年计一次。其单位为候选，不能当作已发布净 EED。
- `plans` 是供审核人确认的计划。每份计划重读已处理的 Inbox 段并实测逐项审核耗时。投影库按完整草稿摘要保存首次审核毫秒值，计时向上取整到毫秒。复跑同一批次要沿用同一个私有投影库和已保存的批准计划，以免重新计时改变批准摘要。该步骤没有写入生产待办或 A。仅对批准的计划使用原有 `edition_awards` 单写者。规划和发布之间，A 可能已经更新。
- 该接口需要保留经校验的书目及原始页面。普通 Worker 回报只含解析段时，单凭一个 URL 无法复原书目和条目关系。用现有留存件，原件释放遵循原有保留策略。

[集成回归](../../tests/test_d140_publisher_handoff.py)将合成检索及详情页经真实的本地 Worker、Outbox、Inbox、审核、批准、结算和门户对账。只有检索页批次时一个年份通过、另一个待补。详情页批次齐全时两个年份均可核实。重放沿用原费用，重复批准不再计入。替换解析原文后必须拒绝。
