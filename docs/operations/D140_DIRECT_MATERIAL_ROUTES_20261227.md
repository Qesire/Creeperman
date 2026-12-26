# 从年度证据反查来源和下载任务

2026-12-27，代码版本 `accc0e6`。先查哪份原件能证明目标主机和年份，再决定是否花一次请求、下载一个新卷或写新解析器。下文的“直接”表示原材料能独立支持逐项审核，无需再为该键发起 CDX 补证。所有正式净新增都要经过独立审核和单写者对当前 B、A 的精确去重。

## 先把资源投在哪里

[真实检索与原件处理](D140_SEARCH_FIELD_CHECK_20261227.md)补充了一个可行的组合。平台线索 A1 可以经 A4 的同期中文目录得到逐站证据。前五页 `163` 检索中有 21 个非 www 的 163.net 子域，分别按两本书的实际出版月份得到 38 个候选主机年。A1 本身仍缺平台专用审核器。下表的旧基线回放与这次实测应分别看待。

| 优先动作 | 依据 | 下一步判断 |
|---|---|---|
| 优先复用 Pastinter 中文黄页已取书目、检索页、详情页，随后试未覆盖的中文分区 | [295 页两批回放](D140_PUBLISHER_DIRECTORIES.md)有 3,737 个唯一主机年，123 个 B 外，旧 A 命中 0。2000 年贡献其中 103 个。另一组[410 页起始检查点](D140_PUBLISHER_DISCOVERY.md)续取 57 页，在原集合外增加 773 键，其中 64 键在 B 和 prior-r6 旧 A 外 | 先用最新 B/A 和冻结规则做回放。按每个分区首次贡献的可送审差集排序。两组实验有重合，禁止相加。未核真净值前保留未测分区探索 |
| 低成本核查 ibiblio LSM、已绑定的出版名录、Boardwatch 和 Linux 顾问名录 | [LSM 公开索引](https://www.ibiblio.org/pub/Linux/docs/LSM/)列出 1999 年 8 月两份和 2001 年 6 至 12 月七份压缩目录。[字段定义](https://www.ibiblio.org/pub/linux/LSM-TEMPLATE.html)将 Entered-date 定义为条目修改日期。另有十份固定原件可按精确摘要查库存 | 先查已有回执、跨版本重复和已入账键。Boardwatch 的 1997 年 7–8 月版仅覆盖该期 ISP 名录。LSM 只看条目内指定网站字段，剔除 FTP、注释和邻条日期。当前未测净收益 |
| 只对 Power Play 评分栏和新 PANDORA 题录试探扩展 | 评分栏目有专用审核器。既有 [NLA 对照](D140_CUSTODIAN_RULES.md)的 13 个 B 外键和 WebKB 的 6 个 B 外键均已收 | 保留可绑定的元数据和 OCR 到独立审核结束。只有 URL 的旧段不能重建评分或版式。NLA 先核实重定向后新站的访问许可和题录结构 |
| 只在有未覆盖范围或本地原卷时处理大图、历史光盘 | DRUM 既有两组 B 外键分别为 3,957 和 596，均未通过当时 TLD 策略。JISC 解压后逐边可审，新增价值还取决于已消费范围。Luckman 旧重审 5,480 键全在 B | 先核对已有数据的卷、成员、年份及图端点。先查 Luckman 恢复的两键。Bookshelf 有 2,475 个值得核查的主机，缺原件和版次日期依据，详见[五项任务](D140_RETAINED_MATERIAL_GAPS.md) |
| Scout 已覆盖期、常规泛刊和无网站级时间字段的目录暂缓扩量 | [304 期 Scout](D140_PUBLISHER_DIRECTORIES.md)的 5,196 个唯一主机年均在 B。书目、文章、软件说明中提到站点，尚缺独立的目标年证据 | 只跟进缺期、不同版本或可证明新增的栏目。一般网址保留为线索 |

Pastinter 历史两批的 B 外密度为 123 / 295 = **0.417 键/页**。另一组续取样本为 64 / 57 = **1.123 个旧 B/A 外键/页**。首批基线、时间和选页方式不同，后者有排名选择偏差。旧页深度回放中，排序子集 63 页给出 65 键，全样本 259 页给出 154 键，相对平均密度为 **1.74 倍**。这只支持优先试验的顺序。上述分母是检索页数，不含书目、重试和其他费用，不能直接换算为当前净 EED 或日吞吐。

## 入口实际覆盖

[检查程序](../../audit/engineering/check_d140_material_routes_20261227.py)对历史队列、发现包和已完成任务包按摘要验真，输出[机器可读汇总](../../audit/engineering/d140_material_routes_20261227.json)。这些快照均早于本次检查，不能代表当前在线队列。

- 历史发现队列的 13 条 pending 中有 9 条书目、3 条集合页和 1 个文件。另有 7 条 deferred。20 条均未直接匹配专用入口。唯一 pending 文件是 UKWA ds.1 分类表，JISC 规则需要 ds.2 主机链接图。应沿上游记录核验相应原件，不能替换 URL 片段后发请求。
- 发现包中的队列与上项相同，只统计一次。另查 Archives Unleashed 的 20 条 DataCite 书目，均无出版方提供的内容地址。11 条 Wikipedia 失效链接引用的归档地址均未命中专用入口，其中 2 条的原始网址与目标年时间戳可配对，1996、1997 各一条。先按这两条的原始网址和时间查留存索引或响应回执。只有引用元数据时保留为线索，不能按引用年或回放链接直接入账。
- 五项已完成任务中只有 Luckman 同时匹配来源、字节数、声明校验值。另有 3 个 ISO 和 1 份 PDF 需要新证据。在带实际回执的审核中，留存解析段还要经过内容摘要、成员位置和条目角色复核。
- 16 个发现方向中有 8 个映射到具体入口。A1、A8、B1、B2、B4、B5、B6 尚无此表中的专用规则，C 为对照。A1 即使获分配 30% 的平台探索份额，也不能由此推断有对应的直接结算能力。现有份额、生产开关、站点许可及基线策略均保持原状。

| 发现方向 | 具体来源与入口 | 必须随原件保留的证据 |
|---|---|---|
| A2 地方与 ISP | Boardwatch、Slackware 3.6 / 4.0 / 7.0 中 Linux Consultants HOWTO | 已固定发行包、原目录/元数据、期号或版次日期、逐公司网站字段及其位置。普通 ISP 安装软件仍需找目录 |
| A3 馆藏题录 | PANDORA `/tep/` 题录和对应的原样恢复页 | 同一题录下的原始目标网址、实例和配对日期。取回题录的时间与网站抓取时间分开 |
| A4 纸质目录及栏目 | Pastinter T2、Power Play T2 | 前者按唯一完整书名连接出版月份与网址条目，后者要求指定刊物、馆目、刊头、栏目、评分、网址及已验收的 OCR 行。两个入口分别统计 |
| A5 门户 | The Scout Report T3 | 真实刊号、刊头日期、被编辑列出的目标链接。其他语言门户还需各自的字段审核 |
| A6 离线目录 | Debian 三版 bookmarks、doc-iana、New Riders 1997，另有独立历史规则 Luckman、Harley Hahn 和 New Riders 1996 | 前五份走认证提取。后三份走已完成解析任务的版次规则，分别识别指定 PDF 评测首页、WinHelp 控件和 HTML 导航条目。同书不同版不共享规则 |
| A7 专题历史目录 | DMOZ / Yahoo 指定分类的历史快照 | 已核索引、原始 URL 与精确时间、回放正文、响应头和分类条目。入口到独立复核为止。DMOZ RDF 另需版次摘要与经审核的逐条日期依据 |
| B3 链接图 | UMN DRUM 01–16 卷，JISC UKWA 主机链接图 | 原卷、卷内成员/行号、源抓取年份和原始有向边。目标端表示图中列出的站点，不能推断其 HTTP 状态 |
| R 留存 | LSM、Archive95 NetControl、WebKB、Arquivo.pt、已留存的 IA CDX 两种记录与 Wayback 响应 | 分别取条目修订日、原页面归档时间、网页主体的原始 HTTP Date、子集合的版本时间依据、返回记录的 original 与时间戳、已解析快照的目标与日期。后面三条 IA 路径复用了存量档案证据 |

固定原件合计 13 份，包含四类认证目录的 10 份和三个历史版次。12 个 custodian profile、三种 directory_bot 规则、一个期刊专用规则与一个留存快照复核入口共同构成门户可区分的 17 类材料。一个 profile 可以对应多份固定原件，两种计数单位不能相加。其他通用规则见 [source_review.py](../../src/creeperman/source_review.py)。例如受审 PDF、逐年抓取衍生表、原生快照需按输入和行级语义另行判断。

## 两个缺专用规则的方向如何试探

**A1 托管平台。** 先按原始 URL 的精确主机名去重，再看目录里有多少个独立子域或自定义域，以及能否将各条成员记录绑定到目标时期。同一主机下的上万个路径只贡献同年的一个键。[计算机历史博物馆的 GeoCities 保存记录](https://computerhistory.org/exhibits/deleted-city/)描述了 2009 年关站时的备份。该备份可供定位早期材料，单凭保存时间无法为条目定到 1996–2001 年。第一批只核查带同期日期的会员目录和原始网址，按独立主机年密度决定是否扩量。

**A8 国家馆藏。** [新西兰国家图书馆](https://natlib.govt.nz/blog/posts/theyre-the-same-picture-collecting-memes-at-the-alexander-turnbull-library)给出了 1999 年 10 月 20 日采集 Elections NZ 的实例，可优先检查 1999–2001 年题录能否稳定提取原址和逐次采集时间。[捷克 Webarchiv](https://webarchiv.cz/en/faq)首个网页归档于 2001 年 9 月，先限于该年最后四个月。两者都要先核验逐站证据、访问条件和未覆盖比例，再决定是否增加专用规则。这里的窗口仅用于选样，尚未派发采集任务。

## 在目标节点做只读核查

```sh
python -m creeperman.d140.material_routes --queue "$PRIVATE/source_review_queue.jsonl" --matches
python -m creeperman.d140.material_routes --catalog "$PRIVATE/catalog.sqlite"
python -m creeperman.d140.material_routes --frontier "$PRIVATE/frontier.sqlite"
python -m creeperman.d140.portfolio_runtime --config "$PRIVATE/frontier.json" preview
```

每次读取一个输入。JSONL 按非空记录从 1 编号，`--matches` 只返回有映射的编号、状态和规则名。Catalog 只看 pending，Frontier 只看 READY、LEASED、DEFERRED。原始 URL、主机、正文和路径均不进入报告。多个可能的审核规则对同一输入只计一次。若文件包含相同 URL 的多条独立记录，报告按输入条数统计。

| 结果 | 操作 |
|---|---|
| `metadata_only` | 只发现书目、期刊元数据、索引或数据集页面。继续从可信页面取有依据的下级原件 |
| `pin_required` / `pin_match` | 仍缺固定原件声明，或已匹配声明。两种情形都要在本地重验原件、定位与独立凭证 |
| `review_required` | 来源与已知处理入口吻合。核实原件和具体字段，先送独立审核 |
| `invalid` / `conflict` | 隔离来源、长度或校验值冲突。按原收据查明版本 |
| `unmapped` | 没有专用入口。若提供了格式，`unmapped_checks` 列出可检查的通用规则，不能用于发放下载许可 |

授权端用 [出版物接线](D140_PUBLISHER_DIRECTORIES.md)和[图谱提取](D140_CUSTODIAN_RULES.md)处理实际原件。生产率门户的“直接结算材料明细”按已发布、非期初批次拆分净贡献。旧记录缺少可信归因字段时归到其他。送账量为各批的 qualified_count，可能跨批重复。全部命中 B 的审核没有新结算批，因此要另查审核回执。门户无记录不能推断无人处理。

## 衡量下一批的价值

对同批独立试验，记 U 为可复核且去重后的主机年，N 为从 U 中扣除当期 B、A 后实际首次发布的集合。报告 U、B 外键数、送账键数、N 和净 EED，同时记录冷却、请求、读取量、复核时间。批次收益率取 `sum(weight(k) for k in N) / 实际占用秒数`，带宽受限时再比较每 GiB 净 EED。用相同时间窗口、未重复的试验分区和相同的发行策略比较。同一条证据有多个来源时，保留备用证明，首次入账只归属一个来源。

从影子采样到预算调整的顺序为先恢复留存件，再小批探索，最后按当前发布收益调权。缺少可信原始任务关联的独立认证提案只计门户明细，不能拿来给相同站点的其他任务自动加分。现有 [source_price](D140_SOURCE_PRICE.md) 仍按真实原任务对账。新诊断不自动改变抓取量、优先级或审批状态。

## 复现

```sh
export D140_REVIEW_REPLAY="$PRIVATE/creeperman-retained-results-20261206.zip"
export D140_DISCOVERY_INTAKE="$PRIVATE/Creeperman_discovery_intake.zip"
export D140_MATERIAL_QUEUE="$PRIVATE/Creeperman_source_review_queue.jsonl"
PYTHONPATH=src python audit/engineering/check_d140_material_routes_20261227.py
python -m pytest -q -rs tests/test_d140_material_routes.py tests/test_d140_publisher_handoff.py \
  tests/test_d140_productivity.py tests/test_d140_jisc_awards.py tests/test_d140_issue_growth_producer.py \
  tests/test_d140_year_award.py tests/test_d140_retained_workload.py
```

环境变量缺省时，检查脚本只输出规则覆盖和合成图计时。留存测试还可按[原回放说明](D140_RETAINED_WORKLOAD_20261227.md)配置 HTML 样本。没有挂载当前生产 B/A 或真实 19 GB 链接图，未运行付费下载或更改生产。
