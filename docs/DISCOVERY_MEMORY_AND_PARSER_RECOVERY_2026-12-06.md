# 发现记忆与解析恢复（2026-12-06）

## 发现方向：把已经取得的研究结果接回执行

用户 23:35 的报告指出，`8639236` 完成六个新原件后再次没有任务；115 个搜索计划全部处理，14 个文件仍缺时期依据，11 个结果待审。这里最主要的设计缺口是：调度器以“还剩哪些搜索配方”为工作范围，却没有读取此前研究留下的原件身份、处理范围、负结果和待续读库存。扩大题名/年份/载体组合只能暂时补队列，不能代替这些知识。

本轮用代码和保留的真实元数据确认了四条具体断路。

| 原有断路 | 后果 | 现在的行为 |
| --- | --- | --- |
| 搜索补给只读当前种子和题名变体 | 旧研究不参与下一步；配方耗尽被写成 `scope_exhausted` | 加入持久研究资产/操作清单；状态改为 `search_recipes_exhausted`，明确 `all_source_inventory_exhausted=false` |
| 主要按链接标题识别来源 | Dokan、CoolPage 等名称没有“web archive”，条目自身已说明离线网页却被遗漏 | 读取目标条目的主链接和自身内容说明；不继承整页主题或给次要致谢链接相同资格 |
| 系列、版次、原始馆目和实际文件没有接合 | 原生目录的时期信息留在页面中，IA 文件无年份，无法准入 | 以原生表的版次行、Origin 和确切文件名连接 IA 文件描述；仅这一个文件取得获取范围 |
| 已读取 HTML 的版本标记阻止晚到信息生效 | 先读页面、后恢复资产，页面虽然复用成功仍无版次候选 | 资产或对象见证变化仅标记对应已保留文档，按上下文指纹重投影；Catalog 和 Pages 都消费变化队列 |

### 历史研究成为具有范围的输入

[`config/historical_source_assets.json`](../config/historical_source_assets.json) 恢复 **28 个资产、36 项操作**。当前操作为 17 个开放、11 个关闭、7 个需要保留成员库存续读、1 个研究线索。每项包括来源和依据、对象/版次、操作、覆盖范围、已知结果及继续条件；它不是网站候选池，也不是新的 EED 账本。

开放操作分别接入已有三种生产入口：10 个 Pages 库存入口、3 个精确 Catalog detail 和 4 个 optical 根目录。已处理的 Pages/Catalog 状态保留，新增描述不会把它们重置成首次请求。旧部署中拷贝的私有 seeds 如明确服务于 1996–2001 历史来源且没有自定义 `research_assets` 字段，会采用打包清单；显式路径继续使用原配置，`false`/`null` 明确关闭。不同主题的种子不自动附加这些资产。

已配置的 optical producer 现在显式接收节点实际 `--source-db`，已有 runtime 配置没有嵌套 `source_discovery` 时也会同步此路径。producer 与 optical Hub 从同一研究清单合并当前开放根目录，Supervisor 指纹包含这份配置。没有配置 optical 服务的节点不会因清单存在就自动新增一个服务。

6 个历史资产具有 9 个已确认原件绑定，已完成和部分范围会同时约束 intake、直接 enqueue、旧 queued claim 与保留文档获取。匹配使用确切 URL、已知摘要和具体操作；新版本、不同成员不按整个 family 或 IA item 封闭。当前固定控制表最坏未命中检查实测约 0.210 ms/次，不扫描 observations，也不读原件。

PCPress、PCUser、APC 等旧探索仍有价值，但当前未取得执行区完整成员清单。通用 SourceQueue 不会因为任务加了 `scope="unread"` 就突然支持选择性续读。对已明确部分消费的整容器，返回 `historical_member_inventory_required`，保留未完成范围，避免重下整盘假装恢复进展。仅有 IA item 名称而无原件身份的条目，也不据此阻止该馆藏所有文件。

Luckman 的最新结果以用户 23:35 报告为准：v1.2 的 PUBFILES PDF 评测首页按已采用 1996 规则形成的 5,480 个年度键全部在基线，本批 0 EED。关闭范围只到这项操作，其他成员、此前单独恢复的拒绝行及其他年份不被自动算作已结算。历史累计 **490 个 hostname-year / 317.1713 EED** 保持不变。[资产审计](../audit/engineering/history_route_recovery_20261206.json)

### 从原生库存走到一个可消费文件

[Archive95 的来源清单](https://archive95.net/sources/) 本身已列出多种光盘中保存的离线网站内容及待处理范围。实现以其每条来源描述确认“这个对象值得继续查”，随后读取实际原生库存，不沿普通网页外链任意扩展。表格解析使用 `lxml` 的 HTML 恢复能力，识别 Discmaster 实际 6/7 列表头、版次页面的独立标题和 Origin；上传日期和文件 Date 列不代替版次。

实际保存的 Dokan/CoolPage 系列表共给出 67 个版次，47 个与目标期相交，20 个在目标期外。它们只是进一步查文件的目录对象。真实版次页面与随后取得的 IA 文件元数据成功连接了以下三个文件：

| 实际文件 | 独立版次范围 | 本轮隔离链路 |
| --- | ---: | --- |
| Dokan 01.iso | 1998 | 原生版次 → 精确 IA 文件 → intake → claim |
| CoolPage_14.iso | 1997 | 原生版次 → 精确 IA 文件 → intake → claim |
| Komputer Internet CD.iso | 1997 | 原生版次 → 精确 IA 文件 → intake → claim |

此验收使用实际公开 metadata，未下载 ISO，未在生产 Hub 领取。三项均有 `historical_year_verified=false`：文件值得获取的时期依据，不等于其中每条网址的年度资格。CoolPage 15/16 和 Komputer 同馆藏的其他 ISO 没有借到这三份文件的年份。再次投影和 intake 均为 0 新增。[真实链路收据](../audit/engineering/researched_inventory_chain_20261206.json)

晚到信息也已实际复现和修复：同一份 Dokan HTML 在没有来源依据时先导入，版次为 0；恢复资产后，正常 refresh 仅重投影这一份保留文档，恢复 64 个版次和 128 条原生关系，HTTP 为 0；再次处理不新增观察。精确版次文件描述和年份无论谁先到均能连接；若后续见证与原有时期冲突，保留各自断言并由现有准入规则阻止旧 queued 任务领取，旧观察和完成收据不改写。

这里区分系列、版次和分发文件，与 [W3C DCAT 3 的 catalog/dataset series/distribution 模型](https://www.w3.org/TR/vocab-dcat-3/)一致；发现阶段独立判断对象与链接相关性，也可对照 [ACHE 的 focused crawling 实现](https://ache.readthedocs.io/en/latest/)。本项目没有声称移植了 ACHE 或增加了一个未经验证的学习模型。实际改动复用既有 Catalog、Pages、extruct/DCAT 投影与 SQLite 变化队列，仅补足原生对象关系和历史操作输入。

### 本轮部署应带来的供给变化

升级并安装项目 `source`/`media`/其他既有 extras 后，保留当前源库、Hub 和 worker journal，由原服务重启读取新配置。禁止为这次修复重新初始化数据库。应该看到开放研究操作进入相应元数据队列、精确文件候选进入 intake、旧的已消费范围被保留；搜索配方为空不再等价于全部来源穷尽。Catalog 不等待 Pages 全部结束才继续独立工作，避免引入新的相互等待。

新增引用内容复用通过现有 parser 流内签名和精确视图关系工作，见[不同容器的引用内容复用](SOURCE_REFERENCE_REUSE_2026-12-06.md)。已报告的两对重复不会改写为之前“省下了下载”，新适配器支持的范围也不会被旧的不完整相同引用列表挡住。

修复消除了本轮已复现的供给断点，但不保证这些资料在基线外一定有收益。当前生产 B/最新 A、11 份完整 parser 和私有成员清单未在本轮挂载。部署后的实际消费、完整审核和净差集必须由其真实收据报告；仓库测试、版次对象数量和解析 hostname 数不能充当生产新增 EED。

## 目录解析、版次审核和已有结果恢复

本节记录已经完成的本地原件核对、代码行为和测试，以及部署后的验收条件。它不表示 Azure、AWS 或生产 Hub 已经运行本次修改。此次没有取得最新 11 份完整解析结果包或当前生产 B/A 资产；下述观察数、主机数均不能直接申报为新增净 EED。原件身份、成员位置、哈希、取样和释放收据保存在[解析与版次审计](../audit/engineering/directory_parser_adjudication_20261206.json)。

### 两份目录需要不同的恢复动作

| 材料 | 本地核对结果 | 本次恢复方式 |
| --- | --- | --- |
| [New Riders Summer/Fall 1996](https://archive.org/details/New_Riders_Official_World_Wide_Web_Yellow_Pages_Summer-Fall_1996_Edition_1996) | 39 个目录章节／附录含 9,108 个网站链接；欢迎页、目录页和索引页合计另含 6 个出版商推广链接。两者之和与用户报告的 9,114 条引用一致。 | 已有解析包含链接及成员位置，使用已采用的精确版次规则重审保留结果，无须重新下载 ISO。 |
| [Harley Hahn Internet & Web Yellow Pages 1997](https://archive.org/details/yellow-pages-1997) | 真正的目录正文位于 `/DATA.Z;1` 内的 `DOCUMENT/HARLNET.MVB`。完整解析该成员得到 4,267 条观察，其中 4,266 条来自网站条目控件，另 1 条来自说明性正文。 | 补齐 InstallShield 3 → MediaView 解析链，并仅为此精确来源的旧零观察结果生成一个独立的解析升级操作。 |

Harley 的 `YellowPages1997.iso` 与两份已知引用内容相同的 New Riders／`WWWYP` 镜像是不同来源，不应合并其解析修复或版次证据。

### New Riders：从版次和章节范围审核已有引用

这次通过区间读取核对了 README、欢迎页和全部 39 个选定 HTML 章节／附录。README 将光盘内容说明为该书的在线部分，并指向 `/WWWYP/WELCOME.HTM;1`；欢迎页继续指向分类目录和字母索引。39 个选定章节的 HTML TITLE 均明确标注 **Summer/Fall 1996**，正文包含网站名称、描述、印刷地址或对应链接。因此规则依据是“明确版次 → 目录章节 → 网站条目”的关系，不是将馆目标题或光盘记录时间赋给所有链接。

已采用规则为 [`new_riders_summer_fall_1996.json`](../src/creeperman/source_review_specs/new_riders_summer_fall_1996.json)，规则 ID 为 `new-riders-summer-fall-1996-html-directory-entries`，使用 `dated_media_directory` 和 `html_navigation`。它限定明确列出的 39 个 `member_paths`，排除欢迎页、目录页、索引页上的 6 个推广链接。此排除按成员位置执行；其他目录章节中对出版商网站的真实评测条目仍可按条目规则审核。

规则同时绑定以下原件身份：

| 字段 | 值 |
| --- | --- |
| 原件 URL | `https://archive.org/download/New_Riders_Official_World_Wide_Web_Yellow_Pages_Summer-Fall_1996_Edition_1996/New%20Rider%27s%20Official%20World%20Wide%20Web%20Yellow%20Pages%20-%20Summer-Fall%201996%20Edition%201996.ISO` |
| 原件大小 | 11,685,888 字节 |
| IA 声明 SHA1 | `c30f33d1481b0e2a5160c4aafbb30b8c45c074f6` |
| 版次语义 | 1996 年目录版次内的网站条目 |

9,108 条选定引用包含 6,452 个原始解析 hostname 值。这个数尚未经过完整的地址质量处理及 B/A 核验，不能写成新增网站数或净 EED。这里也不声称已在本地对生产的 9,114 条结果执行重审：本次直接读取的是上述原件章节，生产已有结果应由部署后的保留结果重审流程处理。

### Harley：恢复真正正文，不追错支持帮助文件

根目录 `/SETUP.INI;1` 将 `HARLNET.MVB` 明确映射到 Harley Hahn 的目录书，将 `WBMP1.MVB` 映射到另一部书 *The Internet Complete Reference*。实际数据关系为：

| 层次 | 实际位置与用途 |
| --- | --- |
| ISO | `/DATA.Z;1`，从镜像偏移 51,200 开始，长 4,109,881 字节 |
| InstallShield 3 | `DOCUMENT/HARLNET.MVB`，在 DATA.Z 内压缩偏移 255，压缩长 3,171,243 字节 |
| 展开后的 MediaView | 5,619,640 字节，SHA256 为 `7d6f034339b069f388e0219dc433f262701ab42492fa6e91b34d35b75cfac2bb` |
| 网站条目 | MediaView 的具名 `VRX1, URL` 嵌入控件，包含条目标识和原始 URL |

此次实现覆盖了三个实际缺口。

1. **ISO 没有展开 InstallShield 3 正文载体。** 新增 [`source_installshield.py`](../src/creeperman/source_installshield.py)，将受支持的文档成员交给现有解析器，ISO、独立来源和 TAR／ZIP 中的成员均接入相同能力。
2. **MediaView 地址空间不能按连续有效载荷处理。** HARLNET 的未压缩 topic 物理块为 4 KiB，而 TOPICPOS 链使用 16 KiB 地址步长。现按实际 `|MVINDEX` 及块头识别此布局，避免旧实现将合法记录位置判为越界。
3. **网站地址没有出现在普通展示文字中。** 解析器读取具名 `VRX1, URL` 控件的字段，并保留其语句、控制标识和位置。安装器、DLL、宏及控件程序均不执行。

完整 HARLNET 成员实测有 18,961 个链接记录、36 个 topic header 和 7,208 个 URL 控件。其中 4,266 个为有效网站控件，2,925 个为邮件／新闻／telnet 等非网站控件，17 个 HTTP 控件因地址无效被明确拒绝。另有 1 个普通说明文字 URL `http://canada.gc.ca/`，故解析观察合计为 4,267 条。目录版次规则只覆盖 4,266 个具名网站条目控件；说明性文字不会因为出现在同一本书里而取得目录条目的年份资格。原始观察涉及 3,048 个不同 hostname 值，仍须接受后续质量、主机去重和 B/A 核验。

原先报错的 `/DISK3/WNSYSRPT.HLP;1` 是 **System Reporter Help**。其 B-tree 固定字段内以首个 NUL 结束，后面存在非零填充，旧实现错误地把填充也当成键描述；修复后该文件可读出 9 个 topic、30 个记录、0 个 URL。它是支持帮助文件，修复这一处本身不会恢复目录正文。另一本 `WBMP1.MVB` 本次提取为 0 条观察，也不继承 HARLNET 的版次。`SHARED/VERMONT1.HLP` 仍保留局部 `invalid WinHelp topic record lengths` 拒绝；此支持文件的失败不再中止已经可解析的目录成员。

### 1997 版次与证据字段

HARLNET 内嵌的 `cover.bmp` 明确写有 **1997 Edition**。其 `cpyrt.bmp` 同时记有 1996 年电子版版权和 1997 年纸本版权。规则采用封面明确的 1997 版次；电子版权、纸本版权和 ISO 成员记录时间各保留自己的语义，不互相替代。

封面位于展开后 HARLNET 偏移 1,906，长 308,278 字节，SHA256 为 `e8da0f7cce8b4e3360b8708128ca0a12f69f4eaa035a8efbf6b0f68370142061`。版权页位于偏移 310,193，长 308,280 字节，SHA256 为 `eb07609bb42fc096068e335d5d9c529d66eb609622d2c3dd2e7c1fec8f165349`。两页已实际查看；完成核对后原图及其预览已释放，审计保留定位、哈希和必要版次文字。

已采用规则为 [`harley_hahn_1997_harlnet.json`](../src/creeperman/source_review_specs/harley_hahn_1997_harlnet.json)，规则 ID 为 `harley-hahn-1997-harlnet-typed-web-entries`，`entry_format` 为 `winhelp_url_control`。它绑定下列原件，并进一步限定 `/DATA.Z;1` 内精确的 `DOCUMENT/HARLNET.MVB` 展开大小和哈希：

| 字段 | 值 |
| --- | --- |
| 原件 URL | `https://archive.org/download/yellow-pages-1997/YellowPages1997.iso` |
| 原件大小 | 41,598,976 字节 |
| IA 声明 SHA1 | `e4daaf4efe1812ca66dc3dcdfc68da8ef692984f` |
| 版次语义 | HARLNET 1997 版目录中的具名网站条目控件 |

解析、审核 sidecar 和审核再验证保留以下关系：

| 字段组 | 能够复核的关系 |
| --- | --- |
| `media_member` | ISO 名称空间、成员路径、成员字节数和原件字节范围 |
| `installshield_member` | 内层成员名、压缩偏移和大小、展开大小、压缩与展开内容哈希、外层定位；可映射时给出镜像内压缩范围 |
| `winhelp_topic` | 内部流、TOPICPOS、块号、记录及成员位置、topic 标题或编号 |
| `winhelp_control` | 控件头位置、具名库／类型、条目标识、原始语句、原始引用和 URL |

此次只读取原件区间，没有在本地验证整个 ISO 的 SHA256。规则以精确 URL、IA 声明 SHA1 和原件大小，与消费者此前完整获取后形成的已验证输入 receipt 对接；不为区间读取虚构整盘 SHA256。

### 部署后如何处理已完成任务

**New Riders 走保留结果重审。** [`source_review.py`](../src/creeperman/source_review.py) 将两份新规则加入已采用版次集合。配置了 review 的消费者启动时，[`source_worker.py`](../src/creeperman/source_worker.py) 按已完成 journal 元数据选择绑定来源，调用既有版本化重审与更新回传协议。只读取匹配的保留解析结果，旧任务和完成 receipt 保持不变；已经使用相同有效审核能力处理过的结果会跳过。`source_review.adopted_editions: false` 为显式关闭，合成数据也不加载生产来源规则。应在实际持有该结果和 journal 的节点验证重审与更新回传，不能把 Hub 中存在一个结果计数等同于本机具备可重审正文。

**Harley 走精确解析升级。** 加入新解析器或提升 `PARSER_BINDING_REVISION`，不会使已有 `parsed` 任务自动重新读取正文。[`source_parser_upgrades.py`](../src/creeperman/source_parser_upgrades.py) 因而生成单独的操作 `harley-hahn-1997-installshield-v1`，由 [`source_queue.py`](../src/creeperman/source_queue.py) 的正常 intake 入队，不重置旧任务。

升级选择只查询上述精确 URL 的历史记录，并要求 ISO 格式、SHA1 和大小一致、旧完成结果的 `observations` 为整数 0、存在完整输入 SHA256 引用，以及尚未读取 InstallShield 正文的证据。后一个条件可以由已完成成员格式列表、保留解析结果中 `/DATA.Z;1` 的不支持记录，或此精确历史来源的 112 条全拒绝 receipt 提供。已读过 InstallShield 正文或已经产生观察的任务不匹配。

新任务保留 `previous_job_id`、原先已验证的 `input` 和 `parser_upgrade` 依据，要求消费者具备 `installshield-v3` 与 `winhelp` 两项能力。队列将 `operation_id` 纳入独立身份；该 URL 一旦已存在此操作，无论其处于排队、领取还是完成状态，后续 intake 都不再派生同一操作，也不反复打开旧解析结果。已有原件缓存可复用；缓存已经释放时，仅此精确来源需要重新获取，完成后仍按原件释放流程处理。

升级仍经过当前来源准入。`intake.parser_upgrades` 会返回 `enqueued`、`blocked` 和 `blocked_operations`；不能以升级为由放宽无关来源的时期条件，也不能将一次阻塞误报为已经重处理。

### 依赖、资源占用和部署验收

InstallShield 3 布局参考成熟实现 [wfr/unshieldv3](https://github.com/wfr/unshieldv3)（Apache-2.0），本项目使用独立 Python 读取器；DCL 解压使用 [dclimplode 0.0.1.0](https://github.com/cielavenir/python-dclimplode)（MIT，绑定 Mark Adler 的 blast）。WinHelp／MediaView 记录语法参考 [HelpDeco 格式文档](https://github.com/pmachapman/helpdeco/blob/master/helpfile.txt)，没有复制或运行 HelpDeco 程序。许可、版本及检查文件的哈希均在审计内。

`pyproject.toml` 的 `source`、`parsers` extras 已声明 `dclimplode==0.0.1.0`。本地 CPython 3.12 Linux x86_64 经 GCC/G++ 编译后实际运行通过；另核实了官方发行中存在 CPython 3.11 manylinux x86_64 和 Windows amd64 wheel。后者是发行文件／ABI 检查，不代表执行过 Windows 测试。依赖不可用会被能力检查暴露，不能默默跳过正文并提交零提取成功。

解压按 8 KiB 压缩块进行，一次只为一个待解析文档建立受 `workspace_reserve` 约束的临时可定位文件，边写边计算哈希。解析完成或失败后立即关闭文件并释放预留，再处理后续成员；不把安装包展开成永久目录。ISO、TAR／ZIP 和独立 .Z 的调度传递相同资源约束。

部署后验收应检查实际状态变化：

1. New Riders 的已完成任务保持原身份，消费者生成新版审核更新并成功回传；此过程没有新的 ISO 下载或原件任务。
2. Harley 仅新增一个 `harley-hahn-1997-installshield-v1` 操作，旧零观察完成记录仍在；缺少新适配器的消费者不能领取它。
3. 新操作的结果可沿 ISO → DATA.Z → HARLNET → 具名条目控件定位。实际观察数和拒绝原因以新 receipt 为准，不以这里的研究计数替代生产结果。
4. 1997 年份资格只赋给规则范围内的具名网站条目；说明文字、WBMP1、System Reporter Help 不继承该资格。
5. 完成提交后，下载原件及展开临时成员按既有流程释放，保留解析、审核和来源 receipt。主机去重及 B/A 核验后的实际结算才可报告净 EED。

以上为部署验收条件，尚不是云端执行报告。

### 已完成的本地验证和原件释放

解析、介质调度、版次规则、重审和包处理的针对性回归共 **133 项通过、0 项失败**；精确解析升级选择另有 **13 项通过、0 项失败**。前者包括临时文件／预留在成功和解析失败时均释放、TAR／ZIP 顺序流暂存、具名控件与普通宏／非网站控件区分、MediaView 地址布局、B-tree 填充、精确原件／成员绑定和 sidecar 再验证。后者覆盖精确身份、仅零观察、已支持新格式或非零结果的排除、112 条历史 receipt 兼容，以及已存在操作的幂等短路。完整命令和结果见审计；这些结果不替代发布前整个仓库的 CI 门槛。

| 原件区间核对 | 请求计数 | 响应原件字节 |
| --- | ---: | ---: |
| New Riders 1996 | 12 | 4,063,232 |
| Harley 1997 | 15 | 3,899,392 |
| 合计 | 27 | 7,962,624（约 7.594 MiB） |

这些是 RangeReader 累计计数，包含重定向；馆目、robots 和格式参考文档请求另计。两张完整 ISO 均未重新下载。

核对完成后已删除 **52 个原件／派生原件文件**：2 个区间缓存、1 个展开的 HARLNET.MVB、49 个 HTML／README／成员前缀／封面及预览文件。释放逻辑大小 **17,583,701 字节**，对应本地磁盘分配 **17,690,624 字节**。两份探查 JSON 也去除了原始正文预览，分别减少 30,182 和 61,922 字节。保留的是解析与证据收据、成员位置、哈希、必要版次文字和审核规则；没有为以后检查而保留原始 HTML、MVB、位图或包含原件响应体的区间数据库。

这部分释放是本地研究过程已实测的事实，不是 Azure 或 AWS 的新增释放计数。

## 发布前集成门槛

本地 CPython 3.12 / Linux 全量离线测试为 **2,342 passed / 17 skipped**，174.69 秒；跳过 Temporal 服务测试及各测试自行声明的可选环境项。晚到上下文、原生库存、既有 Pages 路由的 67 项，以及独立历史/冲突回归的 22 项也通过，彼此存在重叠，不累计成新的测试总数。真实三文件 metadata→intake→claim 回放仍为 3 个任务、重放 0 新增；没有生产服务运行或原件整盘请求。最终 GitHub Linux/Windows/Temporal CI 以对应发布 commit 的实际运行记录为准。
