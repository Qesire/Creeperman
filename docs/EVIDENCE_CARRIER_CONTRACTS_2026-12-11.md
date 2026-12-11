# 历史网站证据载体合同与接入设计

日期：2026-12-11（UTC+8）。范围：同主机任意路径的档案索引、浏览器/代理缓存、软件包内网页、历史静态镜像及现存旧页。

**结论：优先复用已有逐年 CDX、原件解析和来源审核入口；为新载体补齐来源、对象、时间与网站事实的绑定。** 内页无需因不是首页而被排除。缓存、README、镜像及旧页也无需因不是 WARC 而被整体排除，但各自必须有实际可复核的来源合同。

本文包括可实施设计、事实核对及第 10 节已完成的仓库修复，不是新增来源的通过名单。源码基线为 `e71890f`；查询、历史导出、Archive95 元数据与保留正文复用的变更和实测分列。本文不修改共享时间内核，不宣称缓存解码器已经实现，也不把公开馆目、构造测试或旧结算重复记作本轮产能。

## 1. 规则依据与记录层次

### 1.1 本地正式依据

本轮读取并核对了以下原件；两份 DOCX 的字节摘要与 [manifest](competition/manifest.json) 一致。节号指 Word 原文节名，不把 XML 抽取行号当作页码。

| 依据 | 用于本设计的条款 |
|---|---|
| [正式任务书](competition/Internet_Digital_Ark_Project_1020_Update.docx)，SHA-256 `579f36ac222c435dfdc51230f085aa43f11135c92ddcf8a2311e7fca26884aa4` | §IV 逐项、精确主机、目标年证据及可复用既有证据；§IV-A 要求交代年代语义、来源和可操作性；§XI—XIII 约束发现范围、变体、逐年查询与来源责任；§XIV 区分网站证据与普通提及 |
| [更新日志](competition/Update_Log.docx)，SHA-256 `e4188199b928ecdc4105c9b22a96c323237f69b3638e25c720f4d6888c76fc68` | 09-17 明确网站级证据分类与主机完整性；09-23 明确 CDX、权威同期目录/链接图及可信保管方逐项记录的证据路线 |
| [来源与核查记录](SOURCES_AND_AUDIT.md) | 现行解释、自动审核覆盖面，以及 WHOIS 条款仍有文字冲突的边界 |
| [当前证据与决策](CURRENT_EVIDENCE_AND_DECISIONS.md) | 已完成、部分处理、待补证及明确关闭的具体范围 |
| [原件试解析](SOURCE_CONTENT_INSPECTION_2026-12-07.md)、[原件消费后回收](SOURCE_RETENTION_2026-12-04.md) | 未知时期的具名历史原件可有预算 inspect；完成后的原件释放与保留证据收据 |

任务书认可的逐项 CDX 或明确权威目录，不统一追加目标网页回放。`HTTP 200 + text/html` 是现有自动捕获路线的默认筛选条件，不是所有证明载体的唯一官方形式。目录可以依版次及明确网站条目证明年度；普通文本引用不能借用同一规则。

### 1.2 将要求拆成四个可执行判断

下面是对正式条款的操作化，不另造竞赛规则。对候选主机 `h`、年份 `y` 和见证 `e`，来源规则需要分别回答：

| 判断 | 必须回答的问题 | 不足以替代它的材料 |
|---|---|---|
| `H`：主机身份 | 证据究竟支持哪个合法 exact hostname？原始拼写与规范化能否复核？ | 父域、相似拼写、自动添加/删除 `www`、SURT 折叠后的别名 |
| `T`：年度事实 | 哪个原生字段或明确版次证明目标年，字段指向什么事件/对象？ | 上传年、文件名中的年份、文件 mtime、另一年的捕获、单独版权年 |
| `W`：网站事实 | 见证说明当年存在网页/网站服务，还是只说明名字被提及、被注册、被 DNS 观察？ | 普通 README 外链、邮件地址、软件作者联系信息、没有正文的访问历史 |
| `P`：可复核来源 | 谁负责保存/发布，具体文件和记录在哪里，如何重现提取及原件关系？ | 只剩聚合计数、不可定位截图、没有原始 URL 的孤立文件、无法解释的重写结果 |

合格年度键要求存在同一条闭合证据链满足 `H ∧ T ∧ W ∧ P`。不同记录可以按明确合同互相补足，但不能把无关联文件的 URL、时间和正文拼成一条见证。

合格与净贡献分开。设本批合格键为 `Q`、适用完整基线为 `B`、最新累计合格账本为 `A`，结算仍是集合差 `Q − (B ∪ A)`；EED 继续用[官方计分器](competition/equivalent_english_domain_calculator/equivalent_english_domains.py)和固定权重。多个路径、端口、文件或见证支持同一 `hostname-year` 时只计一项。缺 B/A 时报告未知，不把源内数量写成净新增。

## 2. 四类载体的合格与待核边界

| 载体 | 可以通过的证据形态 | 仍应待核/仅作发现的形态 | 最小接入动作 |
|---|---|---|---|
| 同主机任意路径的 Wayback/CDX 捕获 | 原始 `original` 对应确切主机；捕获时间属于目标年；索引来源、状态/MIME 与当前规则相符；原始响应/记录定位保留 | 只查过 `/` 或某一 URL 的空结果；只剩 canonical key；跨年；错误/不支持状态；未完成查询被说成无捕获 | 复用 host 范围和 `annual-cdx`；核对 exact URL 与 host 查询的选择/覆盖状态，不另建分页器 |
| 浏览器/代理缓存 | 真实索引或缓存元信息把请求 URL 与保留响应对象绑定；日期事件有明确语义；正文/响应条件及来源谱系满足已审核规则 | 只有 `index.dat`/`fat.db` 名称、历史列表、访问时间、孤立 HTML；正文缺失/混配；仅知缓存整体年份 | 先取得具体原件和配对样本；使用版本明确的解码器输出证据事实，再接来源级审核 |
| 软件压缩包中的官网静态页/README.html | 原件发布者、软件版次、成员、原 URL 和历史网页保存/发布事件能闭合；或者条目本身满足已审定的同期 WWW 目录合同 | 离线文档有 `<base>`、作者首页链接、1998 mtime；教程示例 URL；发布包在某年存在但未说明目标网页的历史状态 | 复用 ZIP/TAR/文本/HTML 与原网址映射；分别判定“网页原件”“目录条目”“普通引用” |
| 历史镜像、现存静态旧页 | 可信出版方的历史版本、当时 exact URL、正文与持续保存/镜像关系有明确记录；同期权威 WWW 目录可按条目审核 | 今天 200 + 旧版权/Last-Modified；原站与镜像主机混淆；重新制作页面继承旧年；恢复站做过未说明的拼接 | 建具名 publisher/version 或 mirror 合同；无此合同的旧页作为可追溯线索并保留待补条件 |

“缓存与 Wayback 独立”只能在具体来源谱系成立时使用。混合 Wayback、现代抓取和手工修复的恢复站不能整体算作独立原件来源。

## 3. 任意内页取证：覆盖范围与现有实现

### 3.1 规则和协议所允许的范围

§IV/§XIV 的主机年度要求没有首页限定。原始 URL 的路径不参与年度主机计数；`/about/`、`/faculty/index.html` 等内页可以提供同一主机的见证。非默认端口也不成为新的 hostname，但必须保留在原始 URL 和取证定位中。

IA 官方 CDX 文档区分 `matchType=exact`、`prefix`、`host`、`domain`；`host` 按一个主机取各路径，`domain` 会包含子主机；尾部 `/*` 表达 prefix 查询。它同时说明日期过滤、字段过滤和续取/分页。[R1]

### 3.2 源码事实

相关入口：[cdx.py](../src/creeperman/cdx.py)、[annual.py](../src/creeperman/annual.py)、[source_capture_evidence.py](../src/creeperman/source_capture_evidence.py)、[source_capture_intent.py](../src/creeperman/source_capture_intent.py)。

- `query_params` 已区分带 `original_url` 的 exact 查询与未指定原始 URL 的 host 查询，并用 `original` 字段过滤和本地 URL 解析复核主机。当前能力不能笼统称为“只查根路径”。
- `annual_params` / `annual-cdx` 已按单主机、单目标年收集全部路径，具备分页、断点、预算和原始响应账本。`annual-review-export` 可读取保留结果，不需重新请求上游。
- CaptureEvidence 当前默认 `public_lookup_mode="selected"`，可处理已有索引及选定的 exact intent；显式 Teleport intent 绑定 exact URL，且 `same_host_fallback=False`。普通 host fallback 属于 `all` 模式；不能因已有底层能力，就宣称生产默认会自动遍历所有内页。
- 当前构造默认还有 `ia_daily_budget=12`。本文不更改该默认、当前运行配置或既有停止窗口，也不以设计文档自动扩大在线范围。

### 3.3 实施要求

先读取保留的查询/审核收据，区分“exact URL 未命中”和“该 host-year 已完成所需范围”。明确需要内页补证的有限 `hostname-year` frame，使用已有 annual 入口，保留来源与 B/A 筛查身份。不要先硬猜多个 `/index.*` 路径。

服务端过滤和本地复核必须同时覆盖协议、主机、合法单个末尾根点及端口，并拒绝父/子域、`www` 另一形态、userinfo 或拼写后缀造成的误配。原始 URL 不因规范化而丢失。保留的旧窄过滤证人可以继续支持其实际命中的记录；它不能自动证明新扩大范围已经查询完。

`limit=1` 可以发现一个正面见证，不能用来报告全部捕获数量、年度枚举已完成或查询的完整产率。错误、超时、限流、截断、已完成空结果分别保留。§XIII 要求测量完整验证产率前完成分页；实现不能把“已经得到一个合格见证”和“查询覆盖完成”压成一个布尔量。

**端口范围另行核验。** `original` 正则接受 `:8080` 不表示后端索引检索范围包含它。已核对的上游 `UrlSurtRangeComputer` 用 `hostSURT + ")/"` 到 `hostSURT + "*"` 表示 host 范围，根路径 prefix 也会转换为 host；`HandyURL` 将非默认端口放在 SURT 的 `)` 之前。按这一实现，带端口的键不在普通 host 范围内。[R17] 本轮没有实测 IA 当前部署，因此记录为来源级覆盖不确定性。已保留的具体带端口原 URL 可用现有 exact URL 查询，不将本地正则通过冒充服务端端口穷尽。

## 4. 缓存索引—正文—日期合同

### 4.1 格式事实及组件选择

| 格式 | 已查明的事实 | 可采用组件与限制 |
|---|---|---|
| IE Temporary Internet Files | `index.dat` 的 URL 记录可通过目录编号与文件名关联正文；不同类型的同名文件不能共用时间解释。该类型的主 FILETIME 是客户端最后访问，次 FILETIME 是服务端修改时间；部分记录无对应缓存文件。[R2] | `libmsiecf` 专门读取该格式，当前 README 自标 alpha，需固定版本与真实样本回归。[R3] Windows `web-cache-exporter` 可独立导出 IE 4–11 缓存，作为交叉核对。[R4] |
| Netscape Classic | Mozilla 官方文档把 `fat.db` 归于 Classic 的 `dbm` 缓存索引。它不能与后来 Mozilla 缓存格式混用。[R5] | Flashpoint 实际恢复流程列有 Tim Johnson Cache View 对 `fat.db` 等入口的处理，可作样本对照工具。[R6] `web-cache-exporter` 主分支声明 Netscape 6.1–9，不能据此宣称支持 4.x。[R4] |
| Squid 磁盘缓存 | 对象由 TLV 缓存元信息及 HTTP 响应数据组成；元信息包含 URL、key、若干时间和大小字段，正文可能为空。历史结构含原生 `time_t`/`size_t`，必须识别版本/平台。[R7] | 取得真实对象后按对应 Squid 格式解码前缀，再复用 HTTP 解析器；不在无样本时编写“兼容全部历史 Squid”的 decoder |

WinINet 官方接口分别定义 URL、本地文件、LastModified、LastAccess、LastSync，并区分普通缓存、历史、Cookie；还存在已编辑和部分响应的类型标志。具体早期版本是否支持某标志，以实际格式为准。[R8]

旧 Netscape/Mozilla 官方 FAQ 列出的缓存状态包括 200、203、206、300、301、410，reload 可以用 304 重用旧正文。缓存存在不等于完整 200 响应。[R9] Squid 的 `swap.state` 是缓存索引日志；`store.log`、访问日志与实体对象各有作用，索引日志不能代替响应体。[R10]

### 4.2 需要持久化的事实

以下为适配器输出合同设计，**不是已经注册的新 schema 或新时间内核类型**。尽量映射到现有任务、观察、locator 和 sidecar 字段；只给确实缺失的事实增加字段。

| 事实组 | 最低保留内容 | 校验目的 |
|---|---|---|
| 来源身份 | `source_id`、保管方/发布方、取得或恢复 URL、版次、原件名称/大小、可用摘要/强验证器、取得收据 | 明确取证对象及其来源，不凭文件名判断真实性 |
| 索引记录 | 索引文件身份、格式/版本、记录编号或字节位置、原始 URL、原始缓存文件键/目录/文件名、原生状态标志 | 能独立重做 URL 到对象的关联 |
| 正文对象 | 容器成员/磁盘视图/数据叉、偏移与长度、实际读出摘要、索引所指对象是否存在且唯一 | 防止同名文件、过期槽位、不同缓存目录或视图误配 |
| 响应字段 | 原始状态行、按原顺序保留的头部及重复值、头/体边界、MIME、实际正文长度、完整性 | 区分头部缺失、截断、压缩/解码及非网页内容 |
| 时间声明 | 各字段原值、字段定位、时区/精度、事件语义、解析状态；原生 Date、Last-Modified、last access/sync/created 分列 | 能解释为何采用某个目标年，不用通用 `year` 覆盖原字段 |
| 处理谱系 | 解码器版本、源格式配置、解压/重写步骤、原始与派生摘要、独立 QA 结果 | 导出后的网页不是未经处理的原始 HTTP 字节时，仍可复核 |
| 审核决定 | 来源规则版本、适用 exact host 与目标年、通过/失败判断、缺项动作、当前 B/A 绑定 | 重审现有结果并回到现有结算和反馈 |

只读取 Range 的阶段保留对应范围摘要与原件强验证器，不冒充已经计算全件 SHA-256。完整解析后按现有协议释放已消费原件；保留足以重审的解析证据、日期/邻文小片段、映射与完成/释放收据。待处理的共享输入、有效续传前缀和真实未完成范围沿现有保管规则处理。

### 4.3 日期和主机的判定次序

1. **先绑定请求主体。** 优先使用原生缓存索引、Squid URL 元信息、请求日志或受信原件清单。`Content-Location` 是表示位置，可能不同于请求 URI；`<base>` 是相对 URI 的解析依据。两者不能单独替代请求 URL。[R11、R12]
2. **保留每个时间的主体。** HTTP Date 表示消息生成时间，Last-Modified 表示表示的修改时间；客户端访问/同步、备份、上传和导出时间继续分开。1999 年 HTTP 规范已经允许/要求接收者为被缓存的缺 Date 响应补 Date，因此不能把所有保留 Date 都命名为“原站原始抓取时刻”。[R11]
3. **解释缓存事件。** HIT 的访问时刻不自动变成向原站成功抓取的时刻；304 的新头与旧正文若要合并，须有具体同对象、验证关系和日期语义。只有同名缓存文件或相同正文摘要不建立该关系。
4. **按来源规则裁决。** 明确可复核的响应/重验证事件或可信保管方记录，可以交给对应合同判断；字段缺失、冲突、时钟无法解释时保留待核。不得从一条日期推出区间内每一年，也不得将目录整体日期广播给所有缓存对象。

年度资格不要求虚构日级或秒级精度。若可信来源确实把某个对象绑定到目标年，年精度记录也可按该来源合同审核；跨年区间或估计日期则须说明究竟支持哪一年，不能对区间内每一年各记一次。

`_native_headers` 当前把 `Content-Location`/`X-Original-URL` 当作未审表示身份保留。新缓存适配器若利用这项能力，必须另补请求主体依据，不能把既有字段名 `source_original_url` 误读为已经完成请求绑定。

### 4.4 正文与状态

先区分完整响应、部分响应、无正文、已删除记录、外部编辑标志和无法解释的格式。默认 HTML 200 路线要求能支持真实网页；206、重定向、304 配对、错误页或损坏页不得偷偷套用该规则。其他具有同等证明力的情形可由明确的新来源合同审核，不将它们永久一刀切排除。

正文长度检查要作用于明确的编码层。第三方导出器解压后的长度不能直接与压缩表示的 Content-Length 相比；保留处理步骤和两种对象身份。摘要能证明当前字节一致，不能单独证明那些字节在 1998 年已经存在。

## 5. 已定位的缓存与混合恢复来源

本轮公开页面核查已经定位具体来源说明及媒体内缓存路径，不能再写成“没有缓存原件候选”。下表仅记录公开 finding aid：**完整缓存、索引和逐对象日期尚未取得并验证**。没有访问个人备份正文或完整条目列表，也没有据此计算主机差集或 EED。

| 来源页 | 公开说明实际提供的线索 | 下一步所缺 |
|---|---|---|
| [Bi-Weekly Backup SyQuest Disks](https://archive95.net/sources/bwbackup) | 类型 Backup Disk；声明缓存时期 1997-03-11 至 1998-02-12；两个 Discmaster `browse/46522` 下的 `.img` 内 Netscape cache 路径；说明 allocation tables 可把文件映射回 URL，数据未修改。页面计 390 URLs、46 text files | 精确媒体身份、缓存索引实际变体、对象映射、逐项日期语义；总数不是 host-year |
| [G3 BU Volume 1 Jaz Disk](https://archive95.net/sources/g3buvol1) | 类型 Backup Disk；声明缓存日期 2000-05-11；Discmaster `browse/46643` 下具名 `.img` 缓存路径；说明 URL database 存在、数据未修改。页面计 83 URLs、7 text files，并列 1 broken page | 同上；不能由少量 Apple Store 页面推测基线外容量 |
| [NetControl Archived Pages](https://archive95.net/sources/netcontrol) | 类型 Web Archive；声明历史页面范围 1996-04-14 至 1997-06-25；原入口 `http://netcontrol.net/english/`。恢复说明明确合并约 2000 年 Wayback、2021 与 2026 抓取并修复 HTML | 每成员来自哪个版本/哪次恢复、哪些字段是历史事实；不能将来源级 Archive Date 统一赋给恢复后的全部页 |

这些页的 Links 不是直接的 IA `details` 原件入口。来源发现应保留真实链接与类型，再由现有 research/source relation 查明具体可读对象；不能仅把 `Type == CD-ROM` 放宽，就把 `.img`、网站入口或公开介绍页假装成 ISO 任务。来源详情发现、实际原件可领取、解析提交和合格结算是四个不同进度。

NetControl 属于已有研究路线。既有 netcontrol/inetcontrol/cdweb 残差仍按原成员与操作范围延续；重新确认来源说明不授权重开已经处理的全部对象。

[Archive95 自身的完整性说明](https://archive95.net/about)明确承认部分文件没有原 URL，部分 archive dates 仅精确到估计月/年，还存在重写、损坏和部分下载。因此使用它的原始映射及逐源说明，保留 `warn/error/broken/skip`，不以恢复站规范化后的 URL 或界面时间直接授予资格。[R13]

IRCache 也不是新发现的空白路线：[source_registry](../config/source_registry.json) 已登记 `nlanr-ircache-historical`，但目标时期的确切可用日志/对象仍未绑定。历史文件名和公开论文可用于定位，不能写成已取得缓存集，更不能赋予预期 EED。

## 6. 软件包、历史镜像与静态旧页的来源审核

### 6.1 软件包内原网页

对实际 ZIP/TAR 包，先复用现有成员读取及 HTML/TXT 扫描，按记录角色区分三条路径：

| 角色 | 可以采用的合同 | 必须另行保留的边界 |
|---|---|---|
| 原网站历史快照 | 发布者/保管方记录说明这一版确为某时的网页副本；具体成员与原 URL 绑定，日期覆盖该对象且足以证明目标年网站存在 | 软件包发行年或成员 mtime 只说明包/文件时间时，不能改写为网页抓取时间 |
| 同期权威 WWW 目录条目 | 有来源责任、版次、条目关系和精确 entry scope，条目明确把目标列为网站；按 `reviewed_directory` 等现有合同审核 | 软件清单、作者联系页、FTP 地址和临时工具外链不自动继承目录资格 |
| 普通引用或作者自述 | 保留原文位置、正文 URL、包/版次线索；进入已有发现与补证路径 | 不伪装为原站响应，也不凭 `<base>` 自动证明链接主机的网站年度 |

同一文档可以同时含有这三种信息，不能只按文件扩展名或整包年份选择全文件规则。来源合同必须绑定实际文件/版次与被审核成员；包里的后增说明、第三方依赖和同目录兄弟文件不能继承另一成员的年份。

Simtel、SunSITE/ibiblio、Hobbes、Aminet、Tucows 是待定位的来源家族，名称本身不构成新的可消费范围。先查既有历史资产和成员清单，再指定真实未消费的版本/成员/操作。已检查并全重合的 CRAN/FreeBSD 三个版本、Tucows 根目录等按既有收据关闭相同操作，不外推为整个来源家族无用。

容器能力方面，[source_formats.py](../src/creeperman/source_formats.py) 已登记 TAR/ZIP 等，未登记 LHA 解析；识别 `.lha` 后缀不等于能读正文。libarchive 官方支持 LHA/LZH 及流式读取，可在具体新原件需要时接入；这仍是待实施适配，不是本轮新增能力。[R14]

### 6.2 静态镜像和出版方历史版本

镜像能支持什么，取决于来源合同的主体：

- 原站网页的历史副本需要说明原站 URL 和历史保存/发布关系；镜像今天返回 200 只直接说明镜像今天可读。
- 同期原刊明确列出的 WWW 镜像，可以按该条目的目录证据证明被列主机；不能把同刊所有 FTP、作者和编辑工具链接一并授年。
- 出版方保留的历史版本可以是正面路线。例如 [W3C XML 1.0 1998-02-10 版](https://www.w3.org/TR/1998/REC-xml-19980210)同时给出版本日期、当时版本 URL 与正文；[W3C 持久 URI 政策](https://www.w3.org/policies/uri-persistence/)说明了带四位年份的 `/TR/` 等资源保存承诺。这支持提出一个明确 publisher/version 合同，不等于本轮已经通过竞赛审核或发现净增量。[R15、R16]
- 仅有旧式排版、1998 copyright、当前 Last-Modified 或“从未改版”的自述，仍不足以建立目标年事实。需要可核定版本或独立历史见证；不能把当前连接的 Date 替换成正文年份。

### 6.3 已经完成的同类工作

该方向并非全部未用。下列为仓库既有实测收据的复述，不是本轮重测或新增：

| 既有范围 | 已记录结果 | 本轮处理原则 |
|---|---|---|
| WebKB 原响应 Date 审核 | 6 个合格 1996 host-year，5.8302 EED；注册表标为 residual-only | 复用时间/对象绑定经验，仅重开具体未消费操作 |
| Linux Gazette 1999-10-29 WWW 目录 | 12 个同年差项合格，5.7310 EED | 已结算版本不重复取证/计数 |
| Linux Gazette `lg/mirrors.html` 的 1998-04-30、2000-02-01 版 | 各自 114、176 个 DNS 主机全部命中 B | 仅关闭相应版次 WWW 字段操作 |
| Linux Gazette 第 72 期编辑公告的明确新增 WWW 镜像 | 复用已保留 54,754 字节原文，真实新增 1 host-year / 0.4530 EED；临时工具、FTP 和其他栏目排除 | 证明精确条目合同可工作；不扩大到整刊全部链接 |

依据：[当前决策表](CURRENT_EVIDENCE_AND_DECISIONS.md)、[12 月 8 日策略及生产回执](DISCOVERY_STRATEGY_AND_COMPONENTS_2026-12-08.md)、[探索记录中的 12 月 9 日版次筛查](CRAWL_EXPLORATION_AND_STRATEGY_2026-12-08.md)。这些文档记录的各次累计快照有不同时间，本文不把它们相加或改写成当前累计值。

## 7. 现有组件、缺口及实施顺序

| 组件 | 已有能力 | 新载体的具体缺口 |
|---|---|---|
| `source_media._native_headers` | 保留原生 HTTP/MIME 头、Date/Last-Modified、状态、`body_offset`、未审表示身份与 date claims；坏/冲突头不伪造绑定 | 缓存请求 URL 与索引/正文的关系，格式特有日期及完整性，来源级裁决 |
| `media_mapping.py` | Archive95 raw JSON、PC Press LIS、Teleport `tppabs` 原网址映射及原始定位；保留未经审核日期和异常标志 | 新缓存索引格式；不能将重写后的 `normalizedUrl` 作为原始主机 |
| HTML/TXT 与容器成员分发 | 既有正文规则、共享 URL 扫描及 source observation/source link 投影 | 按实际原件暴露的变体补适配；格式缺失与零提取分别诊断 |
| `source_review.py` | 来源规则绑定；`capture_index`、`native_page`、`reviewed_directory`、`custodian_record` 等资格入口和失败谓词 | `native_page` 目前只接受 `warc`/`arc`/`webkb` 时间 envelope，不接受通用 `media_http`；缓存与 publisher/version 需明确合同 |
| `temporal_index._webkb_rows` | 按成员保留原 URL、原始响应头、位置、Date 与 Last-Modified；tar mtime 不冒充网站年份 | 可复用结构，不伪装新的缓存载体为 WebKB |
| `temporal.py` | 与 RSI 共享、标准库实现的时间解释接口；它解释日期，不独立授予资格 | 本文不扩 kind、不变更共享字段语义；确需变更时另做双仓同步和跨仓行为验收 |
| 原件 inspect、租约、审核/结算、反馈 | 当前任务身份、保留结果重审、B/A 差集、消费后释放 | 新适配器接回这些入口，不另建脱离成本和完成收据的缓存队列 |

建议分三个可审查工作包实施：

1. **内页覆盖与保留证人复用。** 由已有 CDX/annual 组件解决主机、根点、端口、旧参数兼容和未完成范围；用真实保留收据区分旧根页探针与 host-year 查询。公开选取范围的扩大由已有运行配置/工作单决定。
2. **具名新来源的发现接合。** 保存 Backup Disk/Web Archive 的真实元数据和原始链接；将未知容器、缺确切原件或缺 decoder 明确写入现有诊断。用途明确的真实历史原件进入同一有预算 inspect，内部记录回答时期，不因馆目未给逐项日期而永久阻止读取。
3. **一个真实格式变体的证据闭环。** 选已取得的索引与正文配对材料，固定 decoder，输出第 4 节事实；编写源级审核规则与独立 holdout，经采用后重审现有 parser 结果。真实样本尚未取得时，工作包停在合同/发现记录，不提交推测 decoder。

Agent 可以完善来源合同、生成格式/正文规则和反例，但输入、生成物、独立 QA、采用版本必须能回到现有 [Agent 工作单与对接合同](PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)。运行期使用固定解码器、规则和审核谓词；不能让模型根据页面“看起来像 1998 年”补日期。原始字符跨度与来源定位照旧保留，资格规则与提取规则分别验收。

## 8. 失败原因与可恢复动作

下列是建议统一表达的原因，不表示已全部实现为持久化枚举。实现时映射到现有 `evidence_gap`、失败谓词和 `next_actions`，不另造平行状态机。

| 原因 | 意义 | 下一步 |
|---|---|---|
| `artifact_not_bound` | 只有具名来源页，没有确切可读文件/稳定原件身份 | 沿保留的真实原链接定位；保留 finding aid，不伪造下载任务 |
| `decoder_unavailable` | 已知原件格式缺实际 reader | 进入现有能力等待/适配工作单；不记完整零结果 |
| `index_payload_binding_missing` | URL 记录与正文未配对或关联不唯一 | 取同一缓存的索引/对象记录，核对目录、文件键和对象位置 |
| `request_subject_unproven` | 只有 `<base>`、Content-Location 或普通外链 | 补原生请求 URL/可信快照映射；原 URL 引用仍可用于发现 |
| `time_semantics_unreviewed` | 有日期但尚不清楚是访问、修改、备份还是响应事件 | 读对应格式/来源定义并保留原字段；不自动选最早日期 |
| `target_year_unproven` | 当前证据不支持此目标年 | 留作候选及有限补证任务；不将区间或前后年份补满 |
| `date_conflict` | 同一事件有相冲日期或无法解释的时区/时钟 | 保存全部原值及来源，交源级审核；不静默覆盖 |
| `body_missing_or_partial` | 缓存正文缺失、截断、只有范围片段或状态不支持默认规则 | 保留局部事实；只重试实际未完成范围或补同对象原件 |
| `transformation_lineage_missing` | 恢复页来自多个版本/重写但无法定位各字段来源 | 回到原始映射/历史版本，不能用修复后表象补历史事实 |
| `directory_scope_mismatch` | 有版次，但当前条目不是已审网站目录条目 | 明确条目范围或普通引用补证，不扩整包/整站规则 |
| `query_scope_incomplete` | cap、断点、超时或旧窄查询未覆盖要求范围 | 同 provider 账本续取/登记剩余范围；与完成空结果分开 |
| `already_in_baseline_or_accepted` | 证据可能合格，但同年已在 B/A | 保留证据和实际成本，净增为零；不当成解析/证据失败 |

原件读不到、网址漏提取、网站年度不成立三类故障分别归因。格式不支持不能解释成无网址，网址抽取成功不能解释成网站年度已证实，B/A 重合也不是证据质量失败。

## 9. 最小验收矩阵

以下是实现的验收要求，**不是本轮已运行的测试结果**。真实来源样本与构造反例分开存放；引用已存在测试只表示代码已有保护，不表示本次重新执行了它。

| 编号 | 输入/变化 | 应当得到的结果 | 验收位置 |
|---|---|---|---|
| C01 | 根页无捕获，同主机内页有目标年 HTML 200 | 正面见证保留内页 `original`；主机年度可进入现有审核 | CDX 参数、本地解析、年度导出 |
| C02 | 合格 URL 使用 `:8080`/`:8000` | 保留端口于 URL，年度键只有 hostname；不重复计分 | CDX 与 URL 规范化 |
| C03 | 合法单末尾根点与普通拼写 | 按现有主机规范化一致复核；原 URL 保留 | 参数与本地解析一致性 |
| C04 | `www` 另一形态、父/子域、含 userinfo、相似后缀 | 不给目标主机产生资格，不从一个形态生成另一个 | exact-host 反例 |
| C05 | 第一页有见证但还有 resume/page；或 `limit=1` | 见证与查询完整性分开；不报告全量产率/完整负例 | annual/lookup 状态 |
| C06 | 旧窄参数的保留正面证人 | 旧记录仍可重审，扩大范围保持未完成；不重写原收据 | annual 离线兼容 |
| C07 | `selected` 的 exact intent 没命中 | 保留该 exact 操作结果；不隐式切到 host/all | CaptureEvidence 工作单 |
| K01 | IE 索引 URL、目录键、正文文件与已审日期合同齐全 | 可重现同对象证据；通过审核后才产生年度键 | 缓存适配器与 source review |
| K02 | 同名 `index.dat` 来自 History/Cookies，只有 FILETIME | 分类为相应客户端事件，不套 TIF 响应合同 | 版本/类型解码 |
| K03 | 索引存在但正文缺失，或同名文件错配 | 明确 binding/body 缺项，不伪称 HTML 可用 | 对象关联 |
| K04 | 缺 Date，但有 Last-Modified/last-access/备份年 | 原字段各自保留，默认不授予响应目标年 | 时间事实与审核 |
| K05 | 206/稀疏标志/截断正文；或导出器解压 | 默认完整 HTML 路线不误过；编码层和长度关系明确 | 正文完整性 |
| K06 | 新 304 与旧缓存正文，有/无同对象绑定两组 | 无绑定不拼接；有绑定按明确重验证合同另审 | 缓存事件语义 |
| K07 | 索引 URL 与 Content-Location/base 主机不同 | 请求主体与表示/链接解析主体分列，不串年 | 主机绑定 |
| K08 | Squid swap.state/log 存在但响应文件不在 | 保留日志事实，不能声称已恢复完整响应 | Squid 适配器 |
| K09 | 一份真实未知 `fat.db` 变体 | 显式 unsupported/能力等待，不用现代 Mozilla parser 猜读 | 格式准入与恢复 |
| P01 | 1998 软件包，README 有官网链接/base/mtime | 恢复发现线索，不自动认定目标网站 1998 存在 | 软件包成员解析 |
| P02 | 可信发布者将成员绑定为特定年原网页版本 | 原 URL/版本/成员/日期闭合后按源级合同审核 | 原件来源规则 |
| P03 | 权威同期 WWW 目录混有 FTP、编辑工具和普通链接 | 只有明确 `listed_website_entry` 范围可通过 | reviewed_directory |
| P04 | 公开 `.lha` 候选，但运行环境没有 reader | 明确缺能力，不能算完成消费/零线索 | source_formats/worker |
| F01 | 今日 200 + 1998 copyright/Last-Modified | 当前访问与旧声明分开，历史年度保持待核 | 静态页日期判断 |
| F02 | 可信出版方历史版、当时 URL、保存承诺和正文 | 可形成待审核 publisher/version 合同；不自动批准所有外链 | 静态出版物规则 |
| F03 | 恢复站以多个年代副本拼接、部分原 URL 丢失 | 每对象记录谱系与孤立状态；来源日期不广播 | Archive95 映射 |
| X01 | 合格见证已在 B/A，或重复出现于多个载体 | 净增为零，来源关联及成本不丢失，不二次反馈/计费 | 正式结算与回放 |
| X02 | 规则更新后用保留 parser 重审 | 不改原始观察/旧收据；新审核有版本与范围 | retained review |
| X03 | 完成、硬预算暂停、格式失败三种消费终态 | 按现有保管协议释放/保留；部分范围不冒充 EOF | inspect/租约/回收 |

已有相关回归入口包括 [test_source_media.py](../tests/test_source_media.py)、[test_media_mapping.py](../tests/test_media_mapping.py)、[test_source_review.py](../tests/test_source_review.py)、[test_source_capture_exact_intent.py](../tests/test_source_capture_exact_intent.py)、[test_annual_review_export.py](../tests/test_annual_review_export.py)。新增格式应由真实配对原件提供至少一个正面样本；独立 QA 保留另一条记录/状态作 holdout。构造样本只能验证合同分支，不证明历史来源的日期或产率。

## 10. 本轮证据与后续衡量

### 10.1 已完成的仓库修复

1. **CDX 原 URL 过滤与本地主机语义一致。** [cdx.py](../src/creeperman/cdx.py) 允许单个尾随 DNS 根点，仍逐项验证 exact hostname/年份/状态/MIME，保留原 URL。子域、www 变体、恶意后缀、userinfo 和双尾点不被合并。
2. **历史年度证人可继续离线导出。** [annual.py](../src/creeperman/annual.py) 只在导出时识别旧窄过滤模板，保留原 query URL 和账本，输出 `legacy_original_filter=true`、`query_scope_complete=false`。在线查询不把旧范围空结果复用于新范围；旧请求继续累计在同一 frame 预算内。
3. **非 CD 来源详情不再无记录地退出。** [source_archive95.py](../src/creeperman/source_archive95.py) 与 [source_inventory.py](../src/creeperman/source_inventory.py) 新增 `archive95_source_metadata` 观察，保存 Type、Archive Date、Publish Date、Generators、Description、Data Integrity、Remediations、原始 href、解析 URL 与字段/链接 XPath。近似日期保留 `archive_date_approximate`；不认识的日期给出 `archive_date_unparsed`。Backup Disk/Web Archive 为 `source_contract_required`，现有 CD-ROM 的 IA item/唯一 ISO/SHA1/大小及访问约束保持。UTF-8 元数据通过既有解码器读取，`ƒ` 标签与 `%C6%92`、`%231` 原链接均保留。
4. **研究入口复用真正接通。** [source_pages.py](../src/creeperman/source_pages.py) 只对 Archive95 同协议的 `/sources` 与 `/sources/` 合并本地快照候选。跨协议、其他路径和主机不合并。新冲突快照、正文删除会撤回失效复用；原始文档 URL、任务 scope、完成任务与请求收据不改写。原生库存 schema 2→3 定向重投影已有 Archive95 HTML，复用视图只升级一次。

这条 metadata 观察保存在现有 observations/原始文档关系中，其状态可以直接用于后续具名来源研究。它没有把缓存目录链接变成可领取原件，也没有将目录级时期广播给缓存对象。新增格式解码与逐对象年度合同仍按第 4、8 节执行。

### 10.2 实际验收

新增回归共 **46 个场景**：23 个 CDX/历史导出、7 个非 CD 元数据/升级、16 个根入口本地复用。合并运行新测试及既有 annual、online、capture、来源库存、Pages 回归，实测 **173 passed**。`git diff --check` 通过。

- 隔离旧 CDX/annual 源码时，新测试为 14 failed / 9 passed；只修过滤器也会触发历史导出失败，已一并解决。预算测试确认旧查询花费 2 次后保持累计预算 2 不发新请求，显式增至 4 才追加 2 次，原账本行不变。
- 非 CD 元数据的 7 个新场景在修复前全部失败。实际 `bwbackup`、`netcontrol`、`g3buvol1` 三份 HTML 共 12,152 字节，分别得到 2/1/1 条真实 Links，类型、日期、完整性及重建说明均正确。三页各自入临时 Frontier 和模拟升级后只保留一条研究观察，没有新 Catalog 任务或网站年度资格。
- 根入口复用的旧实现为 11 failed / 5 passed；新旧入口双向、两种导入顺序、快照歧义和失效、历史完成回执均有回归。普通 URL 的查询计划仍对 `page_document_versions` 等索引做 `SEARCH`，没有全表 `SCAN`；多候选排序使用临时排序结构。
- 升级新观察可能唤醒对应文档一次；相同 context 随即终止，第三轮无待办。原任务逐字段不变，不发生循环重投影、原件重下载或历史成本清零。

上述真实输入是公开的来源说明页，不是完整缓存、私有原件清单或生产审核库。第 9 节的 26 项跨载体矩阵仍是新增 decoder/来源合同的实施验收要求，不能与本轮 46 个已执行工程回归混为一组。

### 10.3 范围和产出衡量

| 层次 | 本文已完成/可陈述的范围 | 不能据此陈述的结果 |
|---|---|---|
| 正式材料核对 | 两份任务 DOCX 摘要匹配 manifest，读取相关节及更新日志 | 组织者对某个新缓存/软件包已经批准 |
| 源码核对 | 查明现有 CDX、缓存相关头部保留、映射、审核与格式缺口 | 新 decoder 已实现、已部署或已跑生产 |
| 公开来源核对 | 读取三份 Archive95 来源说明及协议/组件原始文档 | 已读完整个人缓存、已验证逐对象时间或取得新 EED |
| 历史实测复用 | 依仓库收据保留 WebKB、Linux Gazette 等具体已完成范围 | 本轮再次采集或重复新增；旧全重合结论扩张为整类来源耗尽 |
| 设计与验收 | 明确字段合同、失败动作、最小矩阵 | 矩阵全部通过、每日 30 万 EED 已具备来源容量 |

后续每个真实工作包分别报告：实际原件读取字节/请求与完成范围、索引—正文成功配对数、有效 exact hosts、可定年且符合来源规则的 host-years、B/A 重合、正式净 host-years/EED、未决原因及已付成本。评估可扩展性时使用实际净 EED/成本和可证未消费范围；不能把缓存条目、HTML 文件、URL 总数或历史日志主机总量替代净贡献。

## 11. 一手参考资料

以下资料用于协议与格式事实，不替代本地竞赛任务书。读取日期为 2026-12-11；接入时固定具体实现版本。

| 编号 | 原始来源 | 支持范围 |
|---|---|---|
| R1 | [Internet Archive Wayback CDX Server API](https://github.com/internetarchive/wayback/blob/master/wayback-cdx-server/README.md) | matchType、日期/字段过滤、续取与分页 |
| R2 | [libmsiecf 作者的 index.dat 格式说明](https://github.com/libyal/libmsiecf/blob/main/documentation/MSIE%20Cache%20File%20(index.dat)%20format.asciidoc) | URL 记录、缓存文件绑定及不同文件类型的 FILETIME 语义 |
| R3 | [libmsiecf README](https://github.com/libyal/libmsiecf/blob/main/README) | 专用解析库及其当前开发状态 |
| R4 | [Web Cache Exporter 作者仓库](https://github.com/joaohenggeler/web-cache-exporter) | IE/Netscape 支持版本、导出字段、解压处理及重写状态 |
| R5 | [Mozilla Classic 源码目录说明](https://www-archive.mozilla.org/docs/source-directories-overview.html) | `dbm` 与 `fat.db` 的关系 |
| R6 | [Flashpoint 缓存恢复工作流](https://flashpointarchive.org/datahub/Recovering_Files_from_Browser_Cache) | 实际采用的 Netscape 缓存恢复工具与操作边界 |
| R7 | [Squid 历史开发指南：Swap Metadata](https://squid.sourceforge.net/eventio/Programming-Guide/prog-guide-24.html)、[Storage Manager](https://wiki.squid-cache.org/ProgrammingGuide/StorageManager) | 磁盘对象元信息、URL、原生类型及 HTTP 数据布局 |
| R8 | [Microsoft INTERNET_CACHE_ENTRY_INFOW](https://learn.microsoft.com/en-us/windows/win32/api/wininet/ns-wininet-internet_cache_entry_infow) | URL/本地文件、时间和缓存类型标志；不代替具体早期版本验证 |
| R9 | [Mozilla/Netscape 缓存 FAQ](https://www-archive.mozilla.org/docs/netlib/cachefaq.html) | 可缓存状态、reload/304 与局部内容 |
| R10 | [Squid 官方日志说明](https://wiki.squid-cache.org/SquidFaq/SquidLogs) | store.log 日期/状态/大小、swap.state 角色 |
| R11 | [RFC 2616](https://www.rfc-editor.org/rfc/rfc2616.html)，§13.8、§14.14、§14.18、§14.25、§14.29；[RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html)，§6.6.1、§8.8.2、§8.7 | 历史及现行 HTTP 的 Date、修改时间、Content-Location 与缓存语义 |
| R12 | [W3C HTML 4.01 §12.4 BASE](https://www.w3.org/TR/html401/struct/links.html#h-12.4) | 基准 URI 的相对链接解析作用 |
| R13 | [Archive95 About / Data Integrity](https://archive95.net/about)及第 5 节三份具名来源页 | 原 URL 缺失、近似日期和逐源变换谱系 |
| R14 | [libarchive 官方仓库](https://github.com/libarchive/libarchive) | LHA/LZH 支持与流式设计；不代表本项目已接入 |
| R15 | [W3C XML 1.0 1998-02-10 版本](https://www.w3.org/TR/1998/REC-xml-19980210) | 版本日期、当时版本 URL 与原始文档内容 |
| R16 | [W3C URI persistence policy](https://www.w3.org/policies/uri-persistence/) | 具名资源范围的持续保存承诺及变更历史政策 |
| R17 | [UrlSurtRangeComputer](https://github.com/iipc/webarchive-commons/blob/master/src/main/java/org/archive/url/UrlSurtRangeComputer.java)、[HandyURL](https://github.com/iipc/webarchive-commons/blob/master/src/main/java/org/archive/url/HandyURL.java) | 上游 host 范围与端口编码；本轮读取 blob SHA 分别为 `2b960e169d50a842ea6f740b016d8c312c8d0c6b`、`0c2c81f7dbd50455187a791f7701f942b0d67f85`，不代表已验证 IA 线上部署版本 |
