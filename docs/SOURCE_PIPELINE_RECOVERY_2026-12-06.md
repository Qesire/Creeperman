# 来源耗尽、解析容错与已裁决结果的自动采用

## 为什么在线节点没有消费

用户在 2026-12-06 21:11（北京时间）报告：Azure/AWS 已运行 `b6215cd`，四项探查均结束，Catalog 为空，没有新增原件入队、领取或提交；六份已解析结果仍待审核。这是用户提供的线上快照，本轮没有访问或修改云端状态库。

消费者不能从 `pending` 候选计数中领取原件。真正的工作入口是 Hub 中通过准入的来源任务。此前的缺陷是三个生产入口没有接续起来：

| 断点 | 旧执行行为 | 本轮改变 |
|---|---|---|
| 已配置查询耗尽 | 只能等待原查询重访、已有馆目补证或 Pages 回流；四个未定期对象全部结束后，没有新的检索范围 | Catalog 耗尽时，按当前实际目标生成未执行的“材料类型 × 目标年 × 载体”检索，继而沿已观察到的目录系列寻找其他版次 |
| 解析适配器失败 | 过严的 IO 类型检查或一条坏 ISO 记录使该对象提前结束；修复代码后，旧终态探查仍不会再排队 | 修复实际读入协议；PDF/ISO 探查按适配器版本增量恢复一次；已取得合格范围和已完成来源继续复用 |
| 已裁决规则停留在手工入口 | Luckman 的精确版次规则已经存在，但默认 `rules=[]` 不采用；普通 Worker 不会自动重审已完成结果 | 将已裁决规则随包分发，Worker 启动选出精确匹配的完成结果，复用原有版本化重审与 Hub 更新协议 |

这三项改变分别产生新的来源任务、可完成的解析结果和可进入差集的年度证据。任何一项的本地验收都不等于线上消费或新增净 EED 已经发生。

## 1. 耗尽后继续寻找具体材料

新增 `source_supply_planner`，由普通 `source_watch.tick` 自动调用。它仅在当前可运行的 Catalog 搜索与详情任务耗尽后补充新问题；选中提供者的真实冷却仍有效，已禁用提供者的旧待办不再挡住其他平台的供给。`daily_budget=0` 仍暂停；`null` 仍表示连续运行。

计划依据来自当前种子的实际查询内容及其目标年份，不使用 `family` 标签代替对象相关性。目录路线查询 IA 中的软件/光盘和文字材料；捕获索引路线使用 IA、DataCite、Zenodo 各自支持的字段。已观察到的明确目录题名可以生成其他目标年度的系列查询。普通论文引用、DOI 参考文献扩展和任意网页外链不因此取得新的授权。

每个查询按提供者与实际查询的自然键去重；重试、分页、重访和经过时间不创造“新”操作。发请求前重新核对当前种子和来源依据。种子撤回、对象状态改变或明确关闭操作会唤醒对应任务的相关性重评。没有剩余的具体问题时报告 `scope_exhausted`，不通过反复改写同义词制造忙碌。

这采用了成熟定向采集器把“发现新入口”作为独立能力的做法。[ACHE SeedFinder](https://ache.readthedocs.io/en/latest/seed-finder.html) 从初始查询和相关性模型生成后续查询；这里将后续问题约束在可记录、可撤回的历史来源范围，不照搬示例请求数量限制。

### 真实馆目到可领取任务的验证

使用新模块实际生成的 1996 年软件目录查询，IA 返回 10 个馆目。其中包括已经处理过的来源，所以 10 不能算新来源。选择查询实际返回的 [New Riders Summer–Fall 1996 Edition](https://archive.org/details/New_Riders_Official_World_Wide_Web_Yellow_Pages_Summer-Fall_1996_Edition_1996)，继续获取其官方 metadata：

- 共 2 个公开元数据请求、10,545 B 响应，没有下载 ISO。
- 馆目给出的 ISO 大小为 11,685,888 B，SHA1 为 `c30f33d1481b0e2a5160c4aafbb30b8c45c074f6`；本轮未计算原件摘要。
- 在临时隔离账本中，现有准入与 Hub 代码完成 `enqueued=1`、`claimed=1`，对象目标范围为 1996。
- `historical_year_verified=false`：允许处理这份材料，并不自动证明其中所有链接的年度。
- 临时账本已删除，没有生产领取，也没有全局新颖性或净 EED 声明。

完整计数、查询 URL 和响应摘要见[公开元数据链路验收](../audit/engineering/source_supply_catalog_validation_20261206.json)。线上仍按既有来源身份排除已经完成的相同原件。

## 2. 正确读取 PDF 和 ISO

### PDF seek 与探查页码

`RangeReader.seek` 原来要求 `type(offset) is int`。pypdf 读取增量保存 PDF 的 `/Prev` 交叉引用链时传入 `NumberObject`，它是合法的整数子类，因此被错误拒绝。现在使用 Python 的[整数索引协议](https://docs.python.org/3/library/operator.html#operator.index)，同时保留真实负位置、非法 `whence` 和非整数偏移的错误。

回归使用含文字、URI 注释及增量 `/Prev` 链的真实 PDF 结构，在旧代码上复现 `invalid seek`，新代码结果与 `BytesIO` 一致。来源时期探查也取消了固定只读前两页的限制，继续受原有字节与请求预算约束。

另对公开 Turing/UK National Archives 报告做了范围读取，49 页目录可读，前两页文字可提取；读取器阶段 15 次 Range / 1,722,662 B，初始化另有 1 次 Range / 4,096 B，robots 为 1 次 / 2,027 B。这个公开副本在旧代码上也成功，不能据此认定它就是线上报错的那个对象。探查修复与这一公开副本的验证分开记录，见[PDF IO 验收](../audit/engineering/pdf_seek_validation_20261206.json)。

### ISO 局部损坏不丢弃全部可读成员

在 Microforum Internet Connection Lite 的公开镜像中，根目录声明为 3,026 B；最后一条记录从相对偏移 3,000 开始、长度 46 B，实际结束在 3,046，仍位于同一个分配扇区。旧代码只读声明长度，最后一条记录被截成 26 B，随后抛错，前面已经读到的成员也不能交付。

新的共享目录读取器读到最后一个分配扇区，只尝试起点位于声明目录范围内的记录。完整的尾记录可以恢复；无法恢复的记录保留具体目录、偏移、长度和原因，并继续其他已知边界及兄弟目录。损坏的长度字段不会触发任意字节扫描。真实传输失败、对象越界和下载预算仍按原协议处理。

选择性 `ISOReader` 与完整消费者共用该读取器。完整消费者保留 PyCdlib 的 Rock Ridge、Joliet、多 extent 和文件读取实现，通过局部子类覆盖目录记录读取，不改写原件字节，不额外遍历一遍目录树。使用的两个私有调用点由接口回归覆盖，依赖限定为 `pycdlib>=1.22,<1.23`。分配扇区读取参考 [libarchive `read_children`](https://github.com/libarchive/libarchive/blob/41a7b7330a0d29fad90d2508d789c0587200792d/libarchive/archive_read_support_format_iso9660.c) 和 [Linux isofs](https://github.com/torvalds/linux/blob/744e5400b36f84b4816e3ff8531ec2dff52b474c/fs/isofs/dir.c)。Linux 遇到真坏记录仍可返回 EIO，本项目的局部失败继续策略不是对 Linux 行为的照搬。具体版本、实物偏移和完整入口结果见[ISO 实物验收](../audit/engineering/iso_directory_validation_20261206.json)。

此次恢复的目录成员数不是网站数；Microforum Lite 的 1995 馆目、上传者 1996 年购买描述也不自动证明光盘条目属于 1996 年。解析成功后仍需使用该对象自身的可适用时间证据。

### Listings 的 Write 文件与 CSV 状态

Listings 的说明在 `README.WRI` 中，旧探查只选 TXT/HTML，根本没有读到这份说明。新增这一前言格式读取，按 [Microsoft Windows 3.1 SDK 第 8 章](https://bitsavers.trailing-edge.com/pdf/microsoft/windows_3.1/Microsoft_Windows_3.1_SDK_1992/PC30211-0492_Programmers_Reference_Volume_4_199204.pdf#page=118) 的 128 B 头及 `fcMac` 正文结束位置解码，排除格式区和过期尾文。实际 README 为 Pro CD Internet Directory v2.0 release notes；旧版兼容性说明中出现的“Second Edition 1996”没有被赋给整张盘或全部链接。`.MDB` 也没有仅凭扩展名被当成 Access 数据库。

旧 CSV 路径还有一个状态误导：`.csv` 被归入 `text`，原探查适配器并不支持它，所以此前的状态不能表述成“读完 CSV 后未找到时间字段”。升级后明确标成 `unsupported`、`content_inspected=false`。另一次独立公开读取确认，[Webarchiv 这份 CSV](https://webarchiv.cz/en/topic-collections/10-webu-pro-vecnost/urls.csv) 为 4,079 B、149 行 URL、没有日期列，SHA256 为 `3802160ea54699294af2aef200385caa713d7a4884534af4c3f22dd0532a07a6`；这个事实只适用于该确切 URL，不能替代尚未绑定身份的生产候选证据。

## 3. 让已裁决规则进入普通服务

仓库已有的 Luckman v1.2 / 1996-09-23 规则现在进入 recorded 模式默认政策。绑定仍包含精确 URL、628,613,120 B、SHA1，并连接完成链中实际核验的 SHA256。选取范围仍是 `/CATALOG/PUBFILES/` 的 PDF 评测首页。HELP、其他成员、其他页面及其他来源不会因为光盘标题含 1996 而获得年度。

Worker 普通启动只扫描小量 journal 元数据，按有效规则选中匹配的完成来源，再读取已保留的 parser 生成新版审核 sidecar，按原有协议上传 Hub。有效规则包含明确写入配置的已裁决规则和包内默认规则；默认仍只有已核准的 Luckman 范围。相同审核能力已采用则跳过；旧任务、parser、原完成收据不改写，不请求原件。Worker、审核状态报告和结算器使用相同的静态有效规则与政策身份。

Hub 暂时不可用时，审核更新保留在持久 outbox 中，由同一次普通 Worker 运行的上传池恢复。服务继续领取和处理其他任务，实际 `Retry-After` 和退避期限写入回传状态；冷却不占上传线程。恢复复用已生成的 sidecar 和完全相同的提交正文，不重新下载原件或重复执行相同审核能力，也不在每次轮询时扫描完成历史。

以用户已提供的真实 retained ZIP、原 `rules=[]` 配置、未传 `--spec` 运行新默认路径，取得 **5,480 个有规则依据的 1996 exact-host 键**；与此前手工核准标准 sidecar 的集合完全相同，新增差异和减少差异均为 0，37 条 HELP 引用仍未定年。原件请求 0、原件读取 0，临时 parser 已清理。见[默认规则实际采用验收](../audit/engineering/default_adopted_edition_validation_20261206.json)。

这解决的是“已裁决规则没有进入服务”。本地未挂载完整 B 和最新 A，净 EED 仍为 `null`；5,480 不能作本轮新增贡献。独立拒绝恢复附录的另外两个主机仍按原记录保留，没有混入标准 parser 的本次集合。

## 4. 升级与线上验收

本轮只修改仓库，由用户部署；本机生产继续关闭。沿用当前配置和状态库安装更新后的解析依赖，重启 Catalog、Hub/结算服务及两台来源 Worker。无需重置来源库、重下六份已完成原件或手工逐条释放旧探查。

- Catalog 自动记录新的 `supply_planning` 计划，再由现有请求、候选、准入、领取协议继续推进。
- 旧 PDF/ISO 未解决探查仅因对应适配器版本变化而重新进入一次；已有合格范围和其他格式不被一起重做。
- 普通 Worker 自动生成 `adopted-edition-review.json`，其重审与更新计数应能对上 Hub 的新审核版本；相同政策再次启动应跳过。
- 新原件完整消费并完成收据确认后仍自动释放；诊断范围缓存结束即释放。不会为了重新审核而长期保存 ISO/PDF。
- 消费恢复以新的获准任务、领取及提交收据为准；结算恢复以完整 B、最新 A 和明确规则下的 `Q \ (B ∪ A)` 为准。心跳、探查次数、parser 行数和原件释放计数不能替代这两类证据。

回归覆盖真实缺陷所影响的边界：PDF 增量交叉引用、第三页版次、ISO 尾记录和坏兄弟目录、完整消费的命名空间/多 extent、Write 正文结束、探查升级恢复、供给范围撤回与去重、默认规则采用及原件已释放后的普通启动重审。首轮合并定向组在 Python 3.12 下为 **311 passed、2 skipped**，57.67 秒；最后的审核回传补修及相关 Worker/回收组为 **69 passed、2 skipped**。跳过项要求原生 Windows 文件共享，两组存在重叠，不能相加。回传测试实际使用 HTTP Hub，覆盖首次 503 + Retry-After 后同次运行恢复，以及旧能力 pending 与当前规则的依序采用；两种情况均不重新获取原件或解析，相同审核能力只执行一次。完整跨平台回归由仓库 CI 执行；其成功仍不作云端业务恢复的证明。
