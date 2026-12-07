# 来源供给、消费速度与 30 万 EED／日

2026-12-08 补充：[30 万净 EED／天的实施计划与目标架构](EED_300K_PER_DAY_PLAN_2026-12-08.md)给出同一来源范围的收益模型、Agent 证据工作单、来源库存门槛、分阶段改动及可复算附件。它是条件规划，不更新本页的历史生产观测，也不声明目标已经达成。

## 1. 判断依据

本页承接 `541301e` 的三机部署结果。生产数字由用户从 Azure `/v1/status`、分钟指标桶和 attempts 交叉核对后提供；本轮仅修改仓库，没有访问生产节点。完整脱敏汇总见[生产观测记录](../audit/source_supply_reported_20261203.json)。时间窗使用完成收据的实际覆盖时间，保留累计账本 490 host-year / 317.1713 EED。

最近一小时 catalog 发出 1,650 次请求，1,648 次成功解析，产生 47,183 条观察，但 `sources_discovered=0`。Hub 已解析 153 个来源，当前无 queued 或 active lease，来源变更 feed 的 after、through、high_watermark 均为 264，已经读尽。60 个 `parser_required` 位于任务准入之前。它们的格式分布仍须逐类核对，不能把新增两种适配器说成已经释放全部 60 项。

这里有三个不同的工作量：

| 队列或结果 | 真实对象 | 当前含义 |
|---|---|---|
| catalog eligible 10,881 | provider 搜索、详情、注册方查询等 HTTP 任务 | 发现待办很多，未证明会产出原件 |
| source_jobs | 绑定具体原件及 parser 的消费任务 | 已排空，AWS/Windows 无新任务可领 |
| review_pending 153 | 已完成解析、保留审核结果的来源 | 全部缺 core host-year keys，同时有空规则阻塞 |

发现页的普通链接、论文 DOI、下载文件、可审核年度网站事实和基线外净贡献是不同产物。回流把待办从 475 推到 10,881，证明来源链接能继续推进；最近一小时零新来源，证明这批请求尚未转化为可消费供给。

### 日期问题的修正

新增 profile 覆盖 2 个来源：8,148 条记录全部带 `observed_year`，全部位于 1996—2001 之外，其中 7,950 条（约 97.57%）明确为 reference-only。此处没有证据表明 parser 漏掉了日期。旧 151 个来源缺少 profile，是 unknown；保留审核结果没有可用年度键，不能据此把其原件或 parser 全部写成 undated。

空审核规则和无年度键是可以重叠的两个条件。补齐规则不会改变原件年份、普通引用角色或基线重合率；得到可信版次或修复具体字段后，才对相应来源版本重审。

## 2. 性能瓶颈和产出瓶颈分别是什么

| 环节 | 已测数量与时间 | 判断 |
|---|---|---|
| catalog | 1,650 / 3,600 s = 0.4583 请求/s；活跃 1,634.7 s，忙时约 1.0094 请求/s | 单同步请求与调度等待有优化空间；主要产物仍为元数据 |
| catalog→来源 | 1,650 请求，零新来源 | 当前明确的供给断点 |
| parse | 8,798,817,400 B / 134.5 活跃秒，约 65.4 MB/s；窗口 3,588.3 s 内仅 2 来源 | 测到的解析能力闲置，不能以加槽解释供给不足 |
| review | 8,148 条审核记录，零可审核 core keys | 新材料年份与证据角色不符合当前核心目标 |
| settle | pending 为 0，权威累计未变 | 未收到可结算的新资格结果 |

catalog attempts 的独立窗口给出 1,668 / 3,594.1 s ≈ 0.4638 请求/s，中位相邻间隔 2.016 s。这个间隔不能独自证明上游强制限速：还需查看部署的 `source_discovery.interval`、provider clocks、动态响应限速及 cooldown。仓库 watch 默认 interval 为 0；保留 provider 的真实限速及 Retry-After。

Crossref 当前官方访问说明区分请求类型和并发：public pool 的 DOI 详情为 5 请求/s、搜索为 1 请求/s，最大并发为 1；polite pool 对应 10、3 请求/s，并发 3。实际采用响应头与当前访问身份，不从“没有 429”推断无限容量，也不把 Crossref 限速施加到其他 provider。[官方访问与限速说明](https://www.crossref.org/documentation/retrieve-metadata/rest-api/access-and-authentication)

六个活跃 family 恰好对应配置中的六组 Crossref 查询种子，这是当前工作可能集中在同一 provider 的证据，仍应以实际 provider 分布确认。family 轮转均匀不等于六路独立数据供给。若请求实际都属于同一 provider，仅增加跨 provider 并发不会提速。

download 没有 measured active timing；只能报告窗口完成字节率，不能报告真实忙时下载速度。Hub 的 process uptime 是 4,008.9 秒，指标累计跨度为 17,572.7 秒，不能用累计记录除以本次进程时长。committed payload bytes 也不是接口流量或实际磁盘占用。

## 3. 30 万 EED／日的必要条件

目标等于每小时 12,500 EED、每秒约 3.4722 个净 EED。官方模型每个合格 exact hostname-year 的英语份额权重不超过 1，因此每天至少需要 30 万个基线与当前累计之外的合格新键。[官方计分说明](competition/equivalent_english_domain_calculator/README.md)

设同一已完成材料范围内，去重后的带年候选处理速度为 r，审核通过比例为 q，通过审核后在 B∪A 之外的全局净比例为 n，净增项平均权重为 w，则对应产出速度为 r × q × n × w。这里各比例须来自同一材料范围的条件统计，不能把不同窗口、不同来源的边际比率任意相乘。

仅作容量敏感性分析，若平均权重沿用已有累计的 317.1713 / 490 ≈ 0.6473：

| 审核通过与全局净增的合同比例 q×n | 每日需处理的去重带年候选 | 每秒 |
|---:|---:|---:|
| 100% | 约 46.35 万 | 约 5.36 |
| 1% | 约 4,634.72 万 | 约 536.43 |
| 0.01% | 约 46.35 亿 | 约 53,642.59 |

这不是未来来源的权重或收益预测。它说明较小的净重合差异可以改变几个数量级的吞吐需求。已有完整 DMOZ 批次 1,525,310 host-year 产生 63.2063 EED，按该特定已消费范围的比例，30 万 EED 对应约 72.40 亿输入 host-year；该有限来源不能线性扩展到这个规模。[批次证据](DMOZ_ARCHIVE_EDITIONS_2026-11-27.md)

当前观测窗没有正净收益，不能给出“再提速多少倍就达标”的有限估计，也不能证明整个历史 Web 不存在足够新证据。可检验的下一项供给条件，是取得具体尚未消费、含核心年度网站事实的批量原件，并测量其原件范围、带年键数、资格率、B∪A 重合率和净 EED。原件未绑定的馆藏或研究数据仍是线索；已消费且关闭的同一文件范围继续关闭。光盘、同期目录、原始抓取和可信图谱都可以提供证据，光盘没有独占地位。

## 4. 本轮工程改动

### 发现调度

常驻 catalog 将请求准备/开始收据、网络获取、完成投影分开。SQLite 仍由单协调线程写入，独立 provider 的 HTTP 可以并行；一个 provider 的慢请求不阻塞其他 ready provider，也不采用等待整批最慢项的 barrier。provider 自身的时钟、预算、Retry-After 和冷却继续约束准入。

常驻 watcher 在在途请求整个生命周期持有 catalog 所有者锁。显式离线恢复工具需要先暂停同一 watcher，维护结束后恢复；普通网页和来源消费仍通过共享 HTTP 时钟协调，不取得这把 catalog owner 锁。

任务按来源检索、来源定位或数据集关系、普通参考文献探索及未知来源意图区分。普通引用仍保留探索机会；没有按标题关键词删除不明来源，也没有恢复深度、页数或总来源上限。DOI 注册方转发保持来源意图，避免将所有 doiRA 查询误计为独立有效来源。

若已有显式安装的 LivePolicy，保留其排序与探索协议，状态用 `catalog_scheduler_mode` 说明当前采用哪一种策略。按 provider/action/派发时意图保存请求及新候选小型聚合，后到证据即使提升了任务意图，也不倒改此前请求的成本归因。

另修正 Crossref 明确声明 `type=dataset` 的类型丢失：新解析响应保留 dataset 类型及其明确文件链接，每个附件关联本响应中自己的数据集记录。普通论文不因此变成文件来源，publication date 不写入网站 `observed_year`。此改动适用于此后实际解析的响应；没有全量重投历史成功收据。

### 原件格式与旧阻塞项

接入标准 CDX 和 ARC。CDX 保留原始 URL、完整时间戳、列布局和原行位置，不从 SURT 猜测 hostname。ARC 使用原生 uri、archive-date 和响应证据，不通过生成随机 WARC ID 来建立身份。未知布局报具体阻塞；新格式仍受原有 source-bound 审核规则约束。

parser binding 版本变化会分批重读已有文件变更 feed，重新评估旧 `parser_required`。已完成任务由原身份去重，不重新下载；documents 游标不回退；人工 deferred、dismissed、checked 决策保留。消费节点只领取自己声明支持的格式。

### 启动与心跳

启动超时现在只列真正未 ready 的组件，附最后 heartbeat、年龄、启动次数和最多 4 KiB stderr 尾部。正常状态不扫描日志。已有用户汇总的 7 个失败尚未逐项归因，Linux 基线回归未复现，不能声称全部已经修好。

确定性故障注入另外证明 settlement 心跳的临时文件替换错误可以传播到业务结算。现在可丢弃心跳失败仅记录诊断，后台继续恢复；ready 状态变化立即通知后台发布。权威 pointer 与 ledger 写入仍严格失败并保留恢复意图。

## 5. 部署后的单次只读检查

复用原 source DB 和 Hub state。以下命令只读既有指标及供给结构，不发起下载、不建库、不更新收据：

```bash
python -m creeperman.source_performance \
  --source-db <existing-source-frontier.sqlite> \
  --queue-state <existing-source-hub-state> \
  --target-eed-per-day 300000 \
  --window 3600
```

`ledgers` 分开报告发现/权威结算库和消费库，各自保留实际覆盖时长、阶段速率、来源族和缺测时信息。`target` 只使用 source DB 的 settle.net_eed；旧历史导入、解析记录和源内审核键不进入分子。零收益时 required_speedup 为 null，缺指标历史则 unknown。日速率只是当前窗口的等速换算，不是未来收益承诺。

`supply` 显示 catalog tasks、candidate kind/state、文件格式与阻塞、Hub 原件/解析状态和审核准备度。细项查询仅在显式诊断时运行；服务热路径继续使用既有聚合指标。`--metrics-only` 可略过供给细查。

验收关注实际转换：哪类任务消耗请求、发现了多少具体文件、多少文件进入可消费队列、多少来源含核心年度证据、多少来源产生权威净 EED。适配器通过测试不等于生产 60 个阻塞都已解除；跨 provider 并行通过测试不等于单 provider 实测速度已经提升。

本地完整离线回归为 **944 passed / 16 skipped，92.30 秒**，包含已挂载 RSIforme 参考的跨仓检查。第一次完整调用错误地设置了不存在的参考目录，产生 1 项环境路径失败、933 passed / 26 skipped；纠正路径后重新完成全套，不修改测试判据。原生 Windows workflow 已扩展到完整离线套件，固定同一 RSIforme 参考并安装所需 Parquet extras。验证记录见[工程记录](../audit/engineering/source_throughput_validation_20261203.json)。所有测试都是隔离夹具，测试记录量与耗时不进入生产收益。

验证分支首次完整 CI（5955752，run 47081469174）为 Linux 936 passed / 18 skipped、Temporal 5 passed；Windows 独立节点测试 18 passed，完整套件 943 passed / 9 failed / 2 skipped。9 项失败均来自固定 RSIforme 评估器对 POSIX `fcntl` 的依赖；该参考版本的 README 与原子文件/目录同步实现明确要求 POSIX。Creeperman 的原生 Windows 消费、审核、结算及共享内核字节检查继续全量运行，外仓评估/优化执行由 Linux CI 验证。混合的 provider-window 测试拆成原生控制器与外仓回放两个参数实例，前者仍在 Windows 执行，后者和另外 8 个外仓运行实例显式要求 POSIX。此调整后相关 49 项本地回归全部通过；最终提交的原生完整结果以该提交 CI 为准，不将外部平台限制写成 Windows 已支持。

## 6. 参考实现

- [Scrapy downloader slots / AutoThrottle](https://docs.scrapy.org/en/latest/topics/autothrottle.html)：独立下载槽的并发与延迟控制，约束作用于实际访问对象。
- [Apache StormCrawler configuration](https://stormcrawler.apache.org/docs/latest/configuration.html)：全局 fetcher 线程数与每队列线程数分开，便于区分机器空闲和单来源限制。
- [Crossref REST API tips](https://www.crossref.org/documentation/retrieve-metadata/rest-api/tips-for-using-the-crossref-rest-api/)：面向明确批量元数据需求时，用过滤与合适端点替代逐 DOI 获取；元数据本身不等于目标年度网站证据。
- [Internet Archive CDX fields](https://iipc.github.io/warc-specifications/specifications/cdx-format/cdx-2015/) 与 [pywb CDX 支持](https://github.com/webrecorder/pywb/blob/main/pywb/warcserver/index/cdxobject.py)：布局、时间戳和 original URL 的显式解析。
