# Luckman 评测 PDF、容器解析补齐与读取开销

## 1. 本轮采用的具体证据

用户在原始馆藏 [LOIWWWYP](https://archive.org/details/LOIWWWYP) 的镜像中区间读取约 2 MiB，查明 README 为 **v1.2、1996-09-23 更新**，纠正此前 v1.1 的参照。盘内 8,203 个 PDF，其中 7,975 个位于 `CATALOG/PUBFILES/`。抽查的四份评测首页均有印刷网址和匹配 `/URI`；分类菜单指向盘内 PDF。原始口径见[用户检查报告](../audit/luckman_pdf_inventory_reported_20261205.json)。本轮没有重复下载该镜像，也没有独立读取用户的四份生产样本。

源码确认此前 ISO 仅分发 HTML、TEI、JSON 和文本；PDF 成员被直接记为不支持。因此先前 37 条线索没有覆盖这批评测 PDF。7,975 是成员数；同一网站可能有多个页面、多个目录条目或重复链接。228 个子树外 PDF 保持未选范围，不根据分类菜单样本推断其全部内容。

## 2. ISO 中直接读取 PDF

`source_media.iso_records` 复用公共格式分发，把成员的可寻址 extent 流交给 `source_pdf.pdf_records`。无需为每个成员写临时 PDF，不另算整成员摘要，不解包整盘。镜像原件身份由既有下载/解析边界绑定；每条结果保留镜像出处、ISO namespace、精确成员名、物理字节范围、页号/页面对象、条目定位和引用上下文。

对于明确的 LOIWWWYP 馆藏路径，或显式 `media_profile=luckman_review_first_pages`，PDF 处理范围为 `/CATALOG/PUBFILES/`，只提取首页。其他 ISO 的 PDF 默认读取全部页面；该版次布局选择不自动给记录填入 1996。

同页同一目标的印刷网址和 URI 合并为一条观察，全部文字/注释出处保留在 `pdf_references`；不同成员、不同页面的证据仍分别保留。裸 `www` 仅在唯一的实际 URI 匹配时取得该原始 URL，不生成缺失的主机变体。相对文件路径不拼接为镜像下载站上的网站。

坏 PDF 或损坏注释只记录当前成员的明确错误，其他评测继续解析。范围缺失、原件变化、传输错误及内存失败仍作为不能完成本次输入的错误处理。ISO 和包 manifest 汇总已完成 PDF 的提取页数及合并前后引用数；ISO 另汇总失败成员数，归档失败保留逐成员拒绝记录。这些汇总不被最后一个成员的文档元数据覆盖。

## 3. 已释放镜像的遗漏内容按范围恢复

新入口 `python -m creeperman.media_pdf` 复用现有 `RangeReader` 和延迟目录读取的 `ISOReader`。它只列目标子树及其祖先，按物理位置读取 PDF 首页所需范围，不为查结构重新下载整盘。已有范围缓存可离线复用；缺失范围只有在明确 `--allow-network` 时获取。

输出包括：

- `references.jsonl`：逐条未定年引用、合并前的实际出处、镜像和成员位置。
- `members.jsonl`：各选中 PDF 的解析统计与失败原因。
- `unique-hosts.txt`：保留裸域、`www` 和子域区别的唯一主机。
- `outside-baseline-hosts.txt`：提供年度基线时的精确主机差集。
- `range-receipt.json`（远程范围模式）：实际区间获取收据及字节摘要。
- `extraction.json`：完整性、开销、数量和缓存回收状态。

范围结果明确标为 `partial-container`、`full_container_hash_verified=false`；没有把少量区间的摘要冒充整盘 SHA。新建范围缓存在提取任务正常结束、结果持久化后释放；任务因范围获取错误或中断而未完成时保留以续传。坏 PDF 已形成成员拒绝记录并正常结束时，同样按完成路径释放新缓存。用户已有缓存保持原持有关系，不擅自清除。没有逐个 PDF 原件副本。本地模式不复制调用者已有 ISO；其删除仍由现有消费者完成回收流程负责，本入口不改变该文件的持有关系。

### 云节点操作

本轮仍仅修改仓库，由用户部署；本机生产节点保持关闭。使用已有状态与基线，不创建新的空消费队列。全部已登记解析器依赖可一次安装：

```sh
python -m pip install -e '.[source,parsers,transfer,local]'
```

已有 ISO 尚在当前节点时，直接读现有文件，不另复制：

```sh
python -m creeperman.media_pdf --local EXISTING_ISO --source-url EXACT_ISO_DOWNLOAD_URL \
  --source-id LOIWWWYP --directory /CATALOG/PUBFILES \
  --baseline EXISTING_BASELINE_1996_TXT --baseline-year 1996 \
  --out NEW_PRIVATE_OUTPUT
```

沿用已经取得约 2 MiB 的范围缓存，并只补取未消费的评测范围：

```sh
python -m creeperman.media_pdf --url EXACT_ISO_DOWNLOAD_URL \
  --size EXACT_FULL_ISO_BYTES --source-id LOIWWWYP \
  --cache EXISTING_RANGE_CACHE --allow-network \
  --block-size EXISTING_BLOCK_SIZE_BYTES \
  --allowed-host archive.org --allowed-host '*.archive.org' \
  --directory /CATALOG/PUBFILES \
  --baseline EXISTING_BASELINE_1996_TXT --baseline-year 1996 \
  --out NEW_PRIVATE_OUTPUT
```

不加 `--allow-network` 时，缺范围会明确停止，不隐式下载整盘。缓存复用针对既有 Creeperman `media_reader` 缓存格式；URL、完整字节数与 block-size 沿用原获取记录，其他工具的任意缓存不能直接当成这个 SQLite 格式。没有兼容缓存时可省略 `--cache`，本次新建缓存完成后自动释放。上述参数允许重定向到 `archive.org` 及其子域存储节点。上游实际限速和失败冷却仍生效；新入口默认不继承旧探查命令的 32 请求 / 8 MiB 总量限额，只有显式指定 `--max-requests` / `--max-bytes` 才加入用户额度。

范围恢复产生的是遗漏引用库存，可先完成本地基线筛选；它不伪造既有 `source_jobs` 的全镜像输入收据，也不改写此前已经完成的 37 条结果。

## 4. 年份、主机差集与 IA 覆盖分别判断

IA 保存镜像只证明该载体可从 IA 取得。Wayback 的网站捕获按具体 URL 与捕获时间查询；镜像中出现的外链是否有 1996 年捕获，不能由镜像馆藏页推出。IA 官方说明也区分具体 URL、时间范围及不同抓取来源：[Wayback 使用说明](https://archivesupport.zendesk.com/hc/en-us/articles/360004651732-Using-The-Wayback-Machine)、[捕获来源说明](https://archivesupport.zendesk.com/hc/en-us/articles/360004716091-Wayback-Machine-General-Information)。这一步是对不同证据对象的区分，不是对这批网站覆盖率的测量。

先把实际提取主机集合 `H` 与本地 `B_1996`、已审核 `A_1996` 比较，重合项不再逐站请求 IA。只有按具体版次、成员和条目建立年度资格的集合 `Q_1996` 才计算 `Q_1996 \ (B_1996 ∪ A_1996)`。`media_pdf --baseline` 只提供 `H \ B_1996`，不会声称已经扣除了未提供的 A。

正式任务书 §IV 与 09-23 更新允许有日期、可追溯的权威目录逐项证据，并不要求每条此类证据统一追加网页回放。既有 `dated_media_directory` 现在接受 `entry_format=pdf_review_first_page`：绑定具体镜像 SHA、核定版次日期、namespace 和确切成员范围，读取首页真实文字或 URI。两种渠道都有时合并保存，不把同时具备两种渠道作为额外资格门槛。

规则中的整份成员列表在每个审核边界编译为集合一次，不再为每条记录重复检查和线性遍历 7,975 个成员。解析端仍保留未知年份；审核规则把已核定的目录版次关系应用于具体条目。不同版本、未选成员、文件系统时间和上传时间不会混为同一关系。

当前会话未持有这批实际提取主机及生产年度基线，因此没有报告其 IA 覆盖率、唯一新主机数或新增 EED。上述入口部署后会输出可直接核对的分母和差集。

## 5. 配齐当前登记格式及容器内分发

当前登记 24 个解析格式，全部有实现入口。`parsers` extra 配齐 warcio、ijson、pypdf、pyarrow、pycdlib；Worker 在领取前一次报告实际可用格式与缺失依赖。容器能力包含它需要的成员解析器，不再把缺 PDF 的 ISO 消费能力报成完整。

| 格式族 | 实现与容器处理 |
|---|---|
| hosts、urls、observations、CDX、CDXJ | 复用原有逐行适配器；CDX/CDXJ 可在 ISO/TAR/ZIP 成员中读取 |
| WARC、ARC、mbox | 复用 warcio / 原有消息解析器；支持普通输入及容器内成员 |
| usenet-zip、webkb-tar | 保留现有来源专用容器语义 |
| JISC、DMOZ RDF、pages-jsonl、text-jsonl | 保留来源专用 schema 适配；不从任意同后缀文件猜测语义 |
| HTML、TEI、text、JSON metadata、PDF | 普通输入及 ISO/TAR/ZIP 共享分发；文字引用不继承载体年份 |
| ISO9660 | 一个实际 namespace 的成员只读取一次；PDF 现已接通 |
| archive-tar、archive-zip | 通用成员分发；ZIP 增加实际准入入口；逐成员保留位置 |
| archive-parquet、archive-auk | 按实际发布 schema 读取日期、主机及 URL；Parquet 只投影需要的列 |

顺序格式的 gzip 成员边解压边解析。普通 TAR、stored ZIP 和 ISO 的 PDF/Parquet 直接使用原件字节视图；压缩容器中需要随机访问的成员仅暂存当前一个，使用后删除。普通 CSV/RDF/guide 文本可产生引用，只有实际字段匹配时才使用 AUK 日期语义。

7z/RAR、HLP/CHM、旧 DOC、图像 OCR 和未声明 schema 的任意 JSONL 不在这 24 个格式的已实现范围，仍明确报告缺口。本轮没有获得 Bookshelf 拒绝成员的实际格式，不能据零观察断言其格式已经补齐；也不把二进制字符串扫描冒充这些格式的正确解析。

## 6. 已删除的重复开销

| 原有工作 | 当前路径 |
|---|---|
| PDF 交给成熟解析器前再读 1 KiB 检查文件头 | 直接使用 pypdf 的实际结构读取 |
| 每页全文另算 SHA | 使用已绑定载体和页面位置，不再额外遍历页文本 |
| 同页印刷网址和 URI 各输出一条 | 合为一条观察，保留两个原始出处 |
| 明文 TAR Parquet 先完整读取并计算成员 SHA，再按列读取 | 复用外层原件身份及成员 offset/size，直接投影所需列 |
| 重审 parser JSONL 先全读校验，再全读审核 | 将摘要计算合并进审核的同一次读取 |
| 每条合格记录重复计算静态 task 摘要 | 每次审核边界计算一次并复用 |
| 每条目录记录遍历完整成员准入列表 | 每个边界编译一次集合，逐项常数时间判断 |
| 不会写入文件系统的归档成员名也按目标文件路径拦截 | 成员名作为原始定位保留；不将它用作落盘路径 |
| 单个坏 PDF 中断整个容器 | 当前成员报告错误，继续其他成员 |

传输范围一致性、明确年份/精确主机、基线差集以及完成回执后释放原件，直接影响错误内容混入、重复计分或未完成输入丢失，保留在相应边界。没有为同一不可变内容增加新的重复全读。

## 7. 验证口径

测试使用合成 ISO/PDF/TAR/ZIP、本地临时基线和模拟 HTTP；没有下载生产镜像、领取云端任务或结算新增 EED。四份生产样本的文字与 URI 关系沿用用户报告，工程 fixture 验证对应的解析机制。

本地完整回归为 **2,032 passed、19 skipped**（17 项原生 Windows 用例、2 项 Temporal 服务用例），耗时 186.50 秒；测试期间运行代码身份未改变。既有 anyio pytest 插件产生 1 项弃用提示。新增容器格式统计曾抑制下载未结束时的业务进度，已修正为内部计数；原四个门控流式测试及其超时、断言均保持不变并通过。无扩展名 AUK 成员也继续按实际 schema 解析。

最终测试、运行代码身份和量化读取结果见[验证收据](../audit/engineering/luckman_parser_validation_20261205.json)。

### 已发布版本与 CI

运行代码提交为 [`ffee3b9`](https://github.com/Qesire/Creeperman/commit/ffee3b9d7c7f97c9cb0c473011be4013585b20de)。[CI 第 81 次运行](https://github.com/Qesire/Creeperman/actions/runs/47471919828) 三项作业均成功：

| 环境 | 实际结果 |
|---|---|
| Linux / Python 3.11 | 2,023 passed、20 skipped；离线命令串联样例也通过 |
| 原生 Windows / Python 3.11 | 2,031 passed、12 skipped；另一个光盘消费者挂载步骤为 18 passed |
| Temporal 服务与分发 | 5 passed |

CI Linux 安装的五项解析器依赖为 warcio 1.8.2、ijson 3.6.0、pypdf 7.2.0、pyarrow 26.0.1、pycdlib 1.22.0。本地完整回归使用 pypdf 6.21.4，其余四项同版。各环境按平台、可选依赖及工作流入口决定实际收集和跳过范围，不把这些计数简单相加为不同测试总数。CI 完成后的收据补记仅修改文档和审计 JSON，运行代码身份保持一致。
