# 来源发现提议审计与分布式 Worker 基线预检

2026-12-02。当前部署按一个中心、一个 Worker 估算。优先增加可核验的原件供应，优化目标用下一片的净 EED、请求数、应用层字节和审核成本共同衡量。

服务器各盘可保存完整冻结基线时，优先在 CDXJ 原件所在盘做精确差集，把剩余原行交给中心按最新已审台账复核。下文的 Bloom 粗查供无法放置完整基线的节点估算成本。[每盘精确副本与实测](DISK_LOCAL_BASELINE.md)

## 四条发现路线

| 路线 | 可用部分与接口边界 | 在 Creeperman 中怎样执行 |
|---|---|---|
| Zenodo、DataCite、OpenAlex | Zenodo 搜索为 30 请求/分，匿名每页至多 25 条、认证 100 条；100/分与 5,000/时是另一级限额。搜索窗口实测止于 10,000。馆方为批量采集提供 OAI-PMH 和元数据包。DataCite 每页最多 1,000 条，用 `page[cursor]=1` 启动，按响应的 `links.next` 继续，顺序为 DOI 创建时间。OpenAlex 的作品发表年和档案所覆盖的年代是两个字段。 | 保留现有 DataCite、Zenodo 正常入口与来源队列。少量定向搜索使用标题、主题、版次、文件描述。全量需求出现时再为选定馆藏接增量接口，响应入库和下一游标同事务提交。大页先核对字节预算。压缩包、光盘、PDF 或缺少 `files[]` 的明确馆藏均可能引出原件。OpenAlex 可先跟进原始引文字符串中的 URL 或 DOI；无匹配或无全文的条目留存出处。 |
| IA 物件目录、静态 HTTP/FTP 镜像 | IA Advanced Search 的有序分页到 10,000 条。Scrape 用服务端游标继续，结果随馆藏变化；`count=1000` 是一个可选请求量。MDAPI 返回物件级文件清单，ISO/BIN 内部成员另需解析目录。FTP MDTM/MLSD 的日期描述服务器文件的修改时间。 | 对具名、尚未消费的光盘系列或版次用 Scrape，先识别物件元数据、镜像和内部成员。复用本地清单、摘要和 Range 缓存。镜像的 `ls-lR`、目录文件可作发现入口，较晚迁移的旧介质仍保留。每次请求计入提供方预算，429/503 按已登记状态和冷却处理。 |
| LoC、Arquivo.pt、MemGator | LoC JSON/YAML 当前为 20 次/分，支持 `pagination.next`；馆藏日期只能缩小检查范围。Arquivo.pt 按同 IP 对搜索和 CDX 分别限 250 次/60 秒、Memento 400 次/60 秒。LANL 原聚合服务在 2025 年 9 月停止。MemGator 可配置上游；一个 TimeMap 是指定原 URL 的历史版本列表。 | 优先遍历明确未处理的新馆藏、可公开读取的早期 CDXJ 分片。批量资料先在本地筛年度和原 URL。独立馆补证按年份、地域、上游实际覆盖和访问条件选 Top-K，并记录每一项真实上游成本。TimeMap 线索回到原馆索引、回放或适用馆藏记录。按来源合同审核，复用已有原件。 |
| 已验原件滚雪球 | 源页日期与锚文本描述的是一次出链观察。源网站已在基线，仍可能指向新的目录或原件。入度同时受镜像、模板导航和抓取深度影响。 | 每个源原件只解析一次，按原件 SHA + 解析版本 + 成员或物理位置登记。类型一为馆藏、目录页、清单、具体原件，进入来源待查队列；类型二为历史目标 URL 与候选年份，进入待补证队列。对第二类做主机年度差集。保留原 URL、锚文本、源日期及观察位置；按独立出版者或采集祖源聚合支持，探索少见语种、低入度目录。 |

接口与标准依据见 [Zenodo 搜索与批量采集](https://blog.zenodo.org/2025/11/25/2025-11-14-search-api-updates/)、[Zenodo 开发文档](https://developers.zenodo.org/)、[DataCite 分页](https://support.datacite.org/docs/pagination)、[OpenAlex 原始引文](https://help.openalex.org/data/works/references/)、[OpenAlex 认证](https://help.openalex.org/api/authentication/)、[IA 物件搜索](https://doc-tools.readthedocs.io/en/ia-test-gsod/item-search-apis.html)、[IA 文件元数据](https://archive.org/developers/md-read.html)、[FTP 文件时间](https://www.rfc-editor.org/rfc/rfc3659.html)、[LoC 限额](https://www.loc.gov/apis/json-and-yaml/working-within-limits/)、[LoC 分页](https://www.loc.gov/apis/json-and-yaml/responses/search-results/)、[Arquivo.pt 限额](https://github.com/arquivo/pwa-technologies/wiki/APIs)、[TimeTravel 停服记录](https://phabricator.wikimedia.org/T407694)、[MemGator](https://github.com/oduwsdl/MemGator) 和 [Memento 协议](https://www.rfc-editor.org/rfc/rfc7089.html)。

现有 `source_watch` 对已配置的公开元数据提供者轮询，`source_frontier` 接收元数据和本地原件观察，`source_pages` 处理有界页面范围。本轮实跑两个 DataCite 查询和两份公开 HTML，最终得到 13 个待查定位与 7 个延期定位，包含同一馆藏的不同记录。英国图书馆的出版方页已定位到具体 TSV，列为分类、标题和 URL；每个网站的年份仍要单独核实。同日补充的衍生包与历史引用试采见[国际项目审计](INTERNATIONAL_WEB_ARCHAEOLOGY_2026-12-02.md)。跨机长驻服务仍需实际节点接合。[实跑汇总](../audit/engineering/recorded_workload_performance_20261201.json) · [工作流](SOURCE_DISCOVERY_CRAWLER_WORKFLOW.md) · [出版方字段说明](https://britishlibrary.github.io/data.bl.uk/ukwa.ds.1/classification/)

## 哪些条件可以关闭来源

当前本地累计为 490 个主机年度、317.1713 EED。提议里的 452 是旧累计，508 是托管平台分片去重后的候选主机年度。它们和可解析的 HTML 原件数没有一一对应关系。PC Press 的前 1,960 页没有新增，随后 8,548 个尚未消费的页面产生 6 项。旧版目录的首 27 页、1,274 个外链主机年度全部在基线内；第二组 18 页的 445 项里仍有一项可提交本地结算。Hiberlink 有 186/8,783 个基线外键，实际复核的 25 项均缺同年证据。[决策总表](CURRENT_EVIDENCE_AND_DECISIONS.md) · [目录回放收据](../audit/directory_replay_20261201.json) · [学术资料筛查](../audit/academic_source_screen_20261201.json)

托管批次的 52,733 个不同主机年度中有 508 个残差，约 **0.963%**。已留存的 11 份响应支持首次通过 151 项，贡献 **95.4471 EED**；另 357 项当时缺证。151 项中 12 项有原始四字段索引与可靠行定位。实施“低于 1% 永久停采”或“每项必须新取回放 digest”都会干扰这个已经取得收益的流程。[托管审核收据](../audit/hosting_review_20261201.json)

按年份、版次、成员目录或独立采集簇分层，分别记录观察数、去重键数、基线外数、已核查数、合格数、待补证数、请求/字节/时间和未读范围。独立随机抽样时，零命中的单侧 95% 比例上界为 (1-0.05^{1/n})，50、200、500 个唯一键分别给出 5.82%、1.49%、0.597%。真率为 0.1% 时，500 次全部落空的概率仍为 60.64%。顺序读取目录前部或观察同一个模板页簇不具备这个抽样保证。

`Q_probe` 和 `Q_harvest` 可作为现有计划器中的两种工作目的。第一次探针负责估计，后续按未消费小片逐次扩展。下一片的预期净 EED 约为剩余不同主机年度数 × 残差率 × 残差中可提供适格证据的比例 × 合格项平均 EED 权重。三者应按层估计，成本分请求、字节和人工复核时间，另为新资料类型留探索预算。目录带来的子来源可计后续实际收益；最终键全局只计一次。

复用 `source_candidates` 的多出处、版本和处置历史，`source_registry.json` 的来源合同，以及 `discovery_epoch` 已有的操作、版次、原件、记录位置和结算收据。已消费范围以原件摘要、成员或范围、提取方法版本绑定；权威基线及既审快照另记。Common Crawl 等规则排除按可识别的来源祖源判定，提到 Common Crawl 的独立对象仍可判断其自身来源。已完成的某次 WebBase/LoC/PC Press 操作只关闭其已覆盖范围；503 只改变冷却和恢复状态。合格、低产、临时受阻及完整消费留下不同的原因。[来源合同](../config/source_registry.json) · [操作账本](../src/creeperman/discovery_epoch.py)

## 分布式 Worker 先查什么

记年度权威基线为 B，当期已审合格键集合为 A，每批候选去重键集合为 Q。要保留的候选为 `Q − (B ∪ A)`。证据层还必须能把每个残差键对应的全部原行找回来。用于查找的键是冻结规范化规则下的 `(year, exact_hostname)`，保留完整主机，包括 www 差异。

1. **同机或有充足本地盘的 Worker。** 直接复用中心年度 TXT 和精确索引，或只同步高频年份的权威原文并在本机重建索引。现有 `.v2.fences` 依赖原文和本地文件身份，单独复制无法回答成员资格。六年原文共 2,903,845,587 B。
2. **低配远端 Worker。** 默认本地去重并保留原件、行号，送中心一批压缩键。中心精确求差，回传所需键，Worker 再交原行。对重复高的流量，可先在 Worker 缓存中心已精确确认的 B 命中；新批次命中这些完整键可直接省去往返。中心仅给出 B∪A 的综合答复时，缓存必须同时绑定 B/A，两者任一变更就失效。B、A 分开答复后可单独更新小型精确 A 快照，支持撤销。
3. **断网筛选或多个 Worker 对来源探针排序。** 为任务涉及的年份下发可选 Bloom。先剔除当前精确 A，Bloom 阴性表示该年 B 确定没有这个键，可优先备料；阳性装入持久的待精查批次，收到中心精确回执后再释放原件。中心按最新权威和既审状态裁决；失配或过滤器缺失时沿用全量压缩键。协议需要绑定年度、权威与规范化版本、哈希与探针参数、位图长度与摘要、输入/回执 SHA、按年键数和原件行定位。新版制品先验完整性再原子切换，离线期保留两个分支。

三份留存的真实 CDXJ 分片已经验证第二种无损传输语义。直接发送为 732,076 B，发送去重键、回执和所需原行为 129,662 B，应用层负载减少 82.29%。2,350 条所需原行逐一核验；这是本地传输重放，未计 WAN 往返、传输帧或存储服务开销。现有 Temporal 流程使用共享存储，此次审计未部署远端协议。[三分片收据](../audit/edge_transfer_pilot_20261201.json) · [原行与选键实现](../src/creeperman/edge_transfer.py) · [Temporal 入口](../src/creeperman/edge_workflow.py)

## Bloom 的成本与回收条件

标准位数组 Bloom 的近似最优位数为 `m = −n ln(p)/(ln 2)²`，探针数 `k ≈ (m/n) ln 2`。六年分别建表，以审计的 140,073,629 个主机年度计，目标假阳性率 1%、0.1%、0.01% 分别约需 160.1、240.1、320.1 MiB 和 7、10、13 次探针。取 0.1% 时，1996 至 2001 各年约为 3.73、7.43、11.87、33.93、51.68、131.44 MiB。它们是经典布局的估算；内存对齐、块式 Bloom 和序列化格式会改变大小。[年度键数](../audit/baseline_summary.json) · [Bloom 分析](https://www.internetmathematicsjournal.com/article/1393-network-applications-of-bloom-filters-a-survey)

若真实基线外比例为 q，期望 Bloom 阴性率为 q(1−p)。当输入约 98% 已有时，保召回的 Bloom 方案仍要精查几乎全部键。如果只发阴性并丢掉阳性，每个真正基线外键都承担假阳性损失。Bloom 适合估计探针密度和离线排序。用 `q̂ = 阴性数 / [抽样键数 × (1−p)]` 可在代表性样本和可靠假阳性率下估计基线外比例；抽样不确定性及证据合格率都要另算。

对照实验取一个 100 万键的合成年度 B，按真实托管分片的规模提交 12,601 个不同键，其中在合成 A 命中 31 个，最终有 305 个残差。Bloom 目标假阳性率 0.1%，位图 1,797,199 B。本轮 12,265 个阳性全部留给精查，305 个阴性优先备料。另取 50,000 个确定缺席键观察到 49 个假阳性，全部通过精查找回。两个路径按残差集合及其 SHA 核对。

| 预检场景 | 精确 A 扣除后的上行键表 | 粗检后的上行键表 | 解释 |
|---|---:|---:|---|
| 高基线重合，首批 Bloom 阳性送中心 | 42,828 B | 41,527 B | 节约 1,301 B、3.04%。按该批推算，单计这项流量约 1,382 个同形批次才摊平位图分发。 |
| 第二批精确缓存，已知基线键零重复 | 42,846 B | 42,846 B | 无缓存命中，新残差 305 个。 |
| 第二批精确缓存，设定 80% 的基线键重复 | 42,920 B | 10,776 B | 精确命中 9,812 个键，上行减少 74.9%，同样完整保留 305 个新残差。 |

表中只对照去重键表的 gzip 字节。原行、中心回执、传输帧、缓存下发和维护都应单独计费。80% 是用于区分架构的设定，实际跨批复用率仍待节点测量。本机单轮中，直接精查约 87 ms，Bloom 预检约 54 ms，加阳性精查约 89 ms。后者使用已运行过精查的本机索引，单轮时长仅反映工作量级。最先上线的指标应是每节点每年度的跨批精确命中复用率、每批 gzip 字节、真实上行吞吐、中心队列等待和探针到达首个合格原件的时间。只有离线排序或节省的真实成本足以抵消制品分发时，才把年度 Bloom 放入 Worker 的默认配置。

复现命令为 `python scripts/benchmark_worker_precheck.py --annual-hosts 1000000`。只产生临时合成主机年度，由真实精确索引作对照。审计和基准没有启用新的在线采集器或切换 Worker 协议。[机器记录](../audit/engineering/worker_precheck_benchmark_20261202.json) · [可执行实验](../scripts/benchmark_worker_precheck.py)
