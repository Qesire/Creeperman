# 来源归档、结构化解析与磁盘准入

**后续版本已接通空间回收与原件交接。** 本页第 5 节保留的是 `37af02e`／`d588163` 的实现边界；新增的租约移交、Hub 原件直流、接收确认后副本回收和本地校验证明复用，见[空间与交接续修](SOURCE_SPACE_AND_HANDOFF_2026-12-03.md)。压缩 TAR 的单 Parquet 成员暂存仍存在，不能将后续的未压缩 TAR 零复制套到 `.tar.gz`。

本页说明本轮仓库改动及部署后的核对方法。代码把更多具体原件接入各节点的下载、解析和本地审核链；本轮没有部署到生产节点，也没有据此新增合格 host-year 或 EED。生产资格和累计净贡献仍以现行审核规则、冻结基线和权威结算收据为准。

## 1. 60 个阻塞项现在有了实际格式分类

用户将 Hub 中保留的 60 条阻塞记录，与来源候选及其真实元数据观察逐项关联后，得到以下分布。此前仅按下载 URL 尾段判断格式的信息不足；例如下载端点尾段可能不是文件名，应优先读取原观察中的 `file_name`、声明格式、大小和校验摘要。

| 原件描述 | 候选数 | 元数据声明体积 | 本轮对应处理 |
|---|---:|---:|---|
| `*-parquet.tar.gz` | 25 | 124.71 GiB | TAR 成员分发、Parquet schema 识别及批读 |
| `*-auk.tar.gz` | 22 | 58.20 GiB | TAR 成员分发、可识别的 AUK fulltext 和 AUT 表 |
| ISO | 6 | 这份分类汇总未给出 | 镜像目录及成员物理区段读取 |
| ARC | 3 | 这份分类汇总未给出 | 复用原生 ARC 解析与来源审核接口 |
| JSON | 2 | 这份分类汇总未给出 | 流式元数据链接提取 |
| CDX.gz | 1 | 这份分类汇总未给出 | 复用标准 CDX 列布局、原始 URL 和完整捕获时间 |
| `archive95.net` 尾段为 `urls` 的对象 | 1 | 这份分类汇总未给出 | URL 清单绑定 |
| 合计 | **60** | — | — |

47 个 TAR.GZ 的分类声明体积合计约 **182.9 GiB**。这是发布者元数据中的文件大小汇总，不是已经下载的字节、解压大小、可用磁盘、真实网络流量或有效证据量。包内是否包含支持的表结构、是否有 1996—2001 年记录、能否通过来源审核，以及最终是否在 B∪A 之外，都需要相应原件和结果才能确定。

60 个候选的精确身份还用于核对已消费或已关闭的来源范围。格式能力增加不覆盖已有 `deferred`、`dismissed`、`checked` 等明确决定，也不自动推翻文档中按具体原件、版本和操作关闭的范围。

## 2. 原件如何绑定到解析器

[`source_formats.py`](../src/creeperman/source_formats.py) 统一格式名和声明别名；[`source_intake.py`](../src/creeperman/source_intake.py) 优先采用可识别的明确声明，再检查元数据文件名或 URL 尾段。容器后缀只决定打开方式，不能决定包内 schema、记录年份或网站资格。

| 输入线索 | 绑定格式 | 解析边界 |
|---|---|---|
| `.tar`、`.tar.gz`、`.tgz` | `archive-tar` | 按实际成员及 schema 分发；不假定整个包都是同一表 |
| `.parquet`；声明 `Parquet`、`Apache Parquet`、`application/vnd.apache.parquet` | `archive-parquet` | 原生、可寻址的 Parquet 文件；不自动拼接分卷 |
| 明确声明 `archive-auk` | `archive-auk` | 单独的标准 AUK fulltext，或有可识别 AUT 列名的 CSV，可带 gzip |
| `.iso`；声明 `ISO image` | `iso9660` | 未外层压缩的镜像；压缩 ISO 需要另行绑定解压流程 |
| `.json`、`.json.gz`；声明 `JSON`、`application/json` | `json-metadata` | 完整 JSON 文档的链接线索，不把任意日期字段当网站捕获时间 |
| `.cdx`、`.cdx.gz`；声明 `Item CDX Index` | `cdx` | 标准 CDX 及明确列头；未知布局保留拒绝原因 |
| `.arc`、`.arc.gz` | `arc` | 原生 ARC uri、archive-date、响应元数据及定位 |
| 文件名为 `urls` 或以 `.urls` 结尾，可带 `.gz` | `urls` | URL 记录；清单名不提供年度证据 |
| `.txt`、`.csv`、`.tsv`、`.rdf`、`.rdf.u8`，可带 `.gz` | `text` 回退 | 提取真实链接；不声称已经解释该表字段或 RDF 词汇 |

已有 CDXJ、WARC、MBOX、HTML、TEI 等绑定继续保留。单独的 `.txt` 或 `.csv` 不会仅因标题提到 AUK 就取得结构化捕获语义；需要明确绑定 `archive-auk`，或由 TAR 成员路径及真实结构识别标准 AUK fulltext。RDF 也不会仅因扩展名自动按 DMOZ 解析。

绑定版本升级后，Hub 按既有文件变更 feed 分批重评旧阻塞项。同一来源版本和格式按原任务身份去重，已有完成结果和人工候选决定保留；它不是重新下载所有发现过的文件。更换具体格式产生的任务不能仅凭旧解析完成状态就视为新格式已经消费。节点在领取前公布本机实际可用的 parser，缺少依赖的节点不会领取对应新格式。

## 3. TAR、Parquet 和 AUK 的实际处理

### 3.1 成员与内存

[`source_packages.py`](../src/creeperman/source_packages.py) 顺序读取 TAR/TAR.GZ，只处理普通成员。符号链接、硬链接、稀疏成员和不安全路径给出明确诊断；不会按成员提供的路径写入文件系统。目录、Spark 成功标记和校验 sidecar 不作为证据记录。

Parquet 需要 seek。压缩 TAR 中只暂存当前一个 Parquet 成员，解析完成立即删除，再处理下一成员；不生成整个归档的解压副本。保留包原件的 SHA/字节绑定、成员名称与序号、成员摘要、行组和行内位置。同名重复成员通过序号区分，TAR 偏移明确属于解压后的容器坐标。

Parquet 采用 Arrow 的 `ParquetFile.iter_batches`，只读取日期、URL、响应状态、MIME 和来源定位列，不把 `content`、`raw_content`、`bytes` 读入结果批。4096 行是内存批次大小，不是来源或记录总数上限。`use_threads=False` 避免每个解析进程各自启动一个全核 Arrow 池，节点并行由已有解析槽控制。[Arrow API](https://arrow.apache.org/docs/python/generated/pyarrow.parquet.ParquetFile.html)

AUK CSV 以小块扫描引号、换行和分隔符，保留投影元数据，跳过全文字段。标准 fulltext 的首行也不缓存第四列正文；已识别的 URL 等元数据字段完整保留，不施加固定长度截断。内存需求仍包含当前 batch、选中元数据字段及解析器所需结构，不能把“流式”解释为任意单个字段都不占内存。

未知成员和未知 schema 产生带成员定位的 rejection。domain 聚合表、GraphML/GEXF、嵌套归档、split parts、外层压缩的单 Parquet 等不能据此宣称已取得捕获证据。包结构损坏、gzip CRC/trailer 错误、读取失败等会中止本次原子结果发布；不能把可读前缀报告成完整成功。

### 3.2 字段和证据角色

识别依据来自 [AUT DataFrame schemas](https://aut.docs.archivesunleashed.org/docs/1.1.1/dataframe-schemas)、[旧版 AUK 衍生脚本](https://aut.docs.archivesunleashed.org/docs/0.90.3/auk-derivatives)，以及[实际发布者的 Parquet/AUK 数据集说明](https://zenodo.org/records/3633290)。后续逐文件清单已确认该 record 在用户的 47 个包中；页面结构核对仍不等于消费了这两个原件。[文件与 record 续查](SOURCE_RECORD_SCHEDULING_2026-12-03.md)。字段组合对应以下本地 schema profile：

| Profile | 主要输入 | 输出含义 |
|---|---|---|
| `auk-fulltext-v1` | `crawl_date, domain, url, content` | 从原始 `url` 取 exact hostname，从实际 `crawl_date` 保留捕获日期线索 |
| `aut-webpages-v1` | `crawl_date, url` 与正文或 MIME 字段 | 页面捕获元数据；不读取正文列 |
| `aut-capture-v1` | 页面字段加 raw content，或状态与原归档文件字段 | 捕获元数据，保留实际存在的状态及来源字段 |
| `aut-resource-v1` | `crawl_date, url, filename, extension` 等资源字段 | 保留资源捕获线索；PDF、图像等不会因此自动变成合格网页 |
| `aut-webgraph-v1` | `crawl_date, src, dest` | 源页面捕获线索与目标引用分开 |

捕获行使用 `archive_derivative_capture_hint`，保留原始 `crawl_date`、`date_precision`、`schema_profile`、字段来源映射和具体行定位。实际存在的服务器 MIME、检测 MIME、HTTP 状态分别保存，不把检测 MIME 充作服务器声明，不补状态 200，也不把缺失字段写成已知值。

Webgraph 的 `src` 是该记录的来源 URL；对应原生抓取日期可作为来源捕获 hint。`dest` 使用 `archive_derivative_reference_hint`，始终 `year_evidence_for_target=false`、`observed_year=null`；来源年份另存为 `source_observed_year`。一条链接不会把源页面的年份授予目标站点。

AUK 的 domain 及 domain graph 可能已执行 `removePrefixWWW`。因此 exact hostname 始终从实际 URL 取得并保留 `www`；`domain,count` 等聚合表和仅含 `src_domain/dest_domain` 的图不能据此生成 exact hostname-year。

日期规则保持可复核：八位 `YYYYMMDD` 是日精度，不补零伪装成十四位捕获时间；明确带时区的 ISO 瞬时先换算到 UTC 再取年，原字符串保留。例如 `2000-01-01T00:30:00+01:00` 对应 UTC 1999 年，而 `1999-12-31T23:30:00-01:00` 对应 UTC 2000 年。没有时区的值保留记录自身的日历解释，不添加虚构时区；单年份、文件名和集合名不提供逐行日期。

Common Crawl 来源检查继续在准入、解析及可识别的行级来源字段执行；新增容器能力不为其开放候选通道。

## 4. ISO 与 JSON 不必整件解包或加载

### ISO

[`source_media.py`](../src/creeperman/source_media.py) 使用 PyCdlib 读取镜像目录，优先选 Rock Ridge，其次 Joliet，最后 ISO9660。三种命名空间是同一镜像的不同视图，不重复计算三份来源。

HTML、文本、TEI 和 JSON 成员通过原镜像的物理 byte extents 读取，不先复制成目录。多 extent 文件逐段连接，核对累计长度和容器边界，不仅仅读取第一段。镜像目录元数据仍由 PyCdlib 建立索引；没有宣称整个 ISO 解析使用常数内存。循环或不支持的物理布局报错，普通不支持成员和符号链接保留拒绝原因。[PyCdlib API](https://clalancette.github.io/pycdlib/api/pycdlib.html)

记录保留命名空间、精确成员路径、原件绑定和 byte ranges。镜像 recording date 仅作原始元数据保存，不成为网站年份。成员中实际存在的 HTTP/MIME 头、`Content-Location` 或 `X-Original-URL` 保留为可复核材料；未裁决的 Date/Last-Modified 也不会自动给引用目标赋年。没有原始 URL 时，不拿 ISO 下载地址或镜像目录名拼造原站 URL。

本轮 ISO 入口提供原件消费和线索粗筛，未新增把这些成员默认批准为网站年度证据的政策。已有具体原件映射和同期证据仍需按对应来源规则审核。

### JSON

`json-metadata` 使用 `ijson.basic_parse` 迭代事件，从实际字符串和对象键提取 URL/DOI；保存 JSON Pointer、键／值角色、事件序号和字符串内位置。重复键通过事件序号区分，JSON 转义由解析器还原，校验会覆盖文档结尾；尾部损坏不能只提交前面的链接。[ijson 官方实现](https://github.com/ICRAR/ijson)

该入口不整体 `json.loads` 一份大文档，但当前字符串标量及嵌套路径仍占内存。元数据中的 `date`、`year`、publication date 和文件名不授予网站年份，输出为 reference-only 来源线索。普通相对路径不会自动拼到元数据下载主机上。

## 5. 磁盘准入、暂存与等待

### 领取时先报告本节点可用量

worker 用真实磁盘空闲量扣除各线程、解析子进程尚未落盘的预留，以及已经领取但尚未开始下载的原件承诺，再把可用容量送给 Hub。Hub 根据已知的 `input.bytes` 或 `expected_bytes` 逐项扣减；遇到本机放不下的大件会继续寻找小件，不给大件制造失败收据或空转租约。

未知大小单独计量，领取时保留一个明确标注的初始预算，写入前动态扩展；Content-Length 仅在实际响应出现后使用。没有按 `.tar.gz` 名称估算固定解压倍数，也没有用节点 CPU 槽数代替磁盘容量。

[`source_storage_space.py`](../src/creeperman/source_storage_space.py) 的本地 SQLite 预留账在下载线程与解析进程之间共享。已落盘字节由真实 disk free 体现，`remaining` 只保存尚未落盘承诺。写出并 flush 后按约 8 MiB 及阶段结束更新 consume；动态扩容前同步尚未记入的实际写入，避免临近满盘时重复扣算自己的已写字节。重定向各响应使用一致的累计计量，不因下一跳正文计数归零而倒退 reservation。

Parquet 成员按 TAR header 的真实 `size` 一次预留，删除临时成员后释放。解析 JSONL 输出另有动态预留；等待阈值按本任务同组的实际资源需求计算，不把其他 parser 的临时占用固化成无法恢复的历史高水位。

切换到下一个已知大小的成员时，先 flush 并核销已写输出，再退还输出尚未使用的增长量子，后续写入重新按需申请。否则 16 MiB 可用量会被 8 MiB 输出预留和 9 MiB 成员要求判为不足，即使真正输出只有约 1 KiB；失败后等待 17 MiB 会让该任务永久停住。本轮同时覆盖这个成员切换机制。

### `storage_wait` 的含义和当前边界

空间不足进入 `storage_wait`，保留任务日志、已完成原件和取得原件的回执。空间达到该任务所需条件后，继续使用本机缓存；不会仅因 parser 临时空间不足删除唯一 original 或把它当上游来源失败。过期任务、只待收据和已有 outbox 的返回路径不受重新解析的空间门槛阻挡。心跳显示 `storage_capacity`、`storage_blocked_jobs` 和 `last_claim_storage`，应与 `queue_empty` 分开看待。

SQLite 的 `SQLITE_FULL` 与操作系统的磁盘满都属于本地容量阻塞。HTTP 请求期间发生的容量异常另以本地结构化 `local_failure` 保存；ACK 丢失或重启重放不能仅剩普通错误字符串，进而误记为来源失败。原有发给 Hub 的 HTTP 请求收据不被改写。

**落盘方案是按节点容量领取、保留原件、单成员暂存，尚没有归档后自动删除原件的闭环。** 182.9 GiB 声明库存无法全部长期保存在 40.8 GB 空闲盘上；Hub 接收解析结果的 ACK 不证明另一处已保存可验证的原件副本。原件转存、摘要确认和删除本地独有副本需要相应归档位置与流程。本版磁盘耗尽时明确等待，不能把空间预约说成已经解决全部库存的长期存储。

**尚未实现自动跨节点移交。** 常驻 worker 会继续续租本机等待空间的任务；如果任务在此机长期放不下，另一台有空间的机器不会自动接手已有本机原件。`--drain` 可在只剩这类等待项时返回 `storage_wait` 并保留状态，但这不构成原件迁移协议。不能用这个版本承诺“任何节点放不下时，系统必定自动分配给另一节点”。

**强制终止后的临时文件还需要核对。** 正常异常和 generator 关闭会删除工作临时文件；SIGKILL 或强制终止可能绕过 `finally`。重启可回收已确认死亡进程留下的未落盘承诺，已落盘的孤儿 Parquet/result 临时文件仍占真实空间，不会自动消失。维护时应区分工作临时文件、已确认原件、parser 缓存和收据，不能通过删除全部 worker state 来“释放空间”。未知进程身份的承诺保守保留。

此外，本地审核、索引和控制账本本身仍有磁盘开销；已知原件能放下不代表整个来源一定能完成解析与审核。状态和实际空间不足必须保留，不能把入口准入解释为全流程空间保证。

## 6. 新格式不安装默认批准规则

新审核 profile 为 `archive_derivative`，适用于 `archive-tar`、`archive-parquet`、`archive-auk` 的捕获 hint。它仍先经过已有来源绑定：精确 `input_sha256`，或带 `origin_family` 的明确可信 origin/path 范围；同时保留 rule id、reviewer、reason 和现行规则版本。

规则还必须明确列出 `schema_profiles`、`year_semantics`、`date_locator`，并采用 `date_semantics="archive_derivative_crawl_date"`。审核再次核对原日期、精度、年份和原始 URL 的 hostname。缺 HTTP 状态或 MIME 时，分别需要该具体规则明确允许 `allow_missing_status`、`allow_missing_mimetype`；代码不会把这些选项设为默认允许。存在的状态和 MIME 仍须满足允许列表。

reference-only 目标、ISO/JSON 普通线索和未知 schema 不会借此通过。节点具备审核资产时继续就地粗筛或裁决，缺规则保留待审；中央仍以现行 B、累计 A 和权威账本确认净增。详情见[节点审核和共享结算](SOURCE_LOCAL_REVIEW_2026-12-03.md)。

本轮没有生成或安装任何真实来源批准规则，也没有重开已明确关闭的原件范围。47 个包有了可用适配器，不等于 47 个包都有合格年度记录，更不等于已经达到 300,000 EED／日。

## 7. 部署和单次只读验收

### 安装到实际运行服务使用的解释器

在已有仓库检出已确认版本后，在各消费节点的现有虚拟环境中安装依赖。保留 source DB、Hub state、worker 原件/cache、令牌、审核资产及本地未提交文件；沿用已验证的节点配置和服务拓扑。

```sh
python -m pip install -e ".[source,archive,parquet,media,local,transfer]"
```

`source` 包含 ijson；`archive` 提供 warcio；`parquet` 提供 PyArrow；`media` 提供 PyCdlib。检查实际 parser 能力：

```sh
python -c 'import json; from creeperman.source_execution import parser_capabilities; print(json.dumps(parser_capabilities(), ensure_ascii=False, indent=2))'
```

需要消费这些类型的节点应显示相应格式可用；缺依赖应出现在 `unavailable_formats`。仅在交互终端安装成功，不能证明 systemd 或 Windows 后台进程使用的是同一个环境。按现有部署入口更新 Hub 和 consumers；本页没有执行服务重启，也不更改光盘预算所有者、Windows 的 optical 0 预算或 Azure 已拆分的 pages 单元。

### 对同一来源库和 Hub state 做只读对照

将下列大写占位符替换为现有文件和目录。命令读取已有账本，不创建不存在的来源库，不发起网络请求，不重排任务，也不更新候选状态：

```sh
python -m creeperman.source_performance --source-db "EXISTING_SOURCE_FRONTIER_SQLITE" --queue-state "EXISTING_SOURCE_HUB_STATE" --target-eed-per-day 300000 --window 3600 --sample-limit 60
```

重点核对以下部分：

| 报告位置或状态 | 应确认的内容 |
|---|---|
| `supply.persisted_blocker_inventory` | 真实 Hub blocker 与 candidate/witness 关联；实际文件名、声明格式、大小冲突、校验摘要、具体候选身份 |
| `by_observed_descriptor` | 按后缀、内层格式提示、候选类型、主机和声明格式分组；体积仍标为 declared bytes |
| `current_parser_bindings` | 当前代码是否有解析能力；该字段本身不是 enqueue、来源重开或资格批准收据 |
| `supply.intake.file_feed` | 是否需要 binding replay、实际游标和待处理变更量 |
| `supply.consumption` | 真实原件任务的 queued、lease、parsed；时间可领不代表某台机器格式和磁盘均适合 |
| 各 worker 心跳 | 可用格式、正在进行的阶段、空间等待与真实容量，不只看 fresh/ready |
| 审核与权威结算指标 | 核心年度键、reference-only、待审原因，以及实际全局净 EED |

`--sample-limit 60` 只扩大示例明细，完整计数不被限制为 60。一候选可能有多个不同声明签名，分组不能直接相加冒充唯一候选数；大小冲突保持冲突，不任选一个大小计入已知总量。数据库各自有读事务，跨库读取期间若生产仍在推进，两库快照可能存在时间差。

部署前的 blocker 缓存与新代码推导的 binding 应分开看：旧缓存说明此前为何被挡住，新 binding 说明当前具备什么能力；实际 feed 重放和 queue receipts 才说明是否入队。已解析来源的成功或拒绝统计，则说明包内结构实际是否被消费。

性能报告继续使用已记录的窗口和实际活跃时间。未记录活跃时间的阶段保持 null；原件 accepted bytes、HTTP 响应体字节与传输线上总字节分开，不能以文件声明体积填充下载速度。净 EED 仅取权威 settlement 分子，当前窗口的日速率只是等速换算。目标模型和已有生产观测见[来源供给、消费速度与 30 万 EED／日](SOURCE_THROUGHPUT_AND_TARGET_2026-12-03.md)。

本轮验收应看到具体文件从阻塞转为绑定、领取、取得原件、解析、审核的可追溯转换；来源年份或证据角色不合格时，真实拒绝或待审同样是需要保留的结果。实际测试与 CI 数字以对应提交的工程审计记录为准，格式 fixture 的记录数和耗时不进入生产统计。
