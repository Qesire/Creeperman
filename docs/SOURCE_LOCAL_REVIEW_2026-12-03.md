# 2026-12-03：所有节点就地审核、共享结算与消费效率

2026-12-06 补充：已消费原件在完成结果及收据持久化后释放，重审依赖保留 parser 和原提交链；不要求保留原件副本。新增指定 `--job` 重审、具体目录规则编译及独立 PDF 目录资格，见[目录版次重审](DIRECTORY_EDITION_REVIEW_2026-12-06.md)。下文早期样例中仍保留原件的测试状态不代表现行存储要求。

后续格式更新见[归档、媒体与空间调度](SOURCE_PACKAGES_AND_STORAGE_2026-12-03.md)。新增 `archive_derivative` 审核 profile，要求明确来源规则绑定原件或具体可信范围、原生 `crawl_date` 字段语义及实际 schema；缺状态或 MIME 必须分别获得该规则的明确许可。没有添加生产默认规则。CDX 与符合完整覆盖条件的 Parquet/AUK 衍生结果现也可使用本文的紧凑回传；引用、缺日期、核心年份外、解析拒绝或语义排除仍使其退回完整回传。

本次仓库更新承接尚未部署的 `38c8f65`。用户在 **2026-12-03 01:49Z（北京时间 09:49）** 暂停的仍是 `862ec1b`：catalog 的 eligible 为 0，pages 已接收 149 页，光盘目录耗尽，AWS 在等待任务。来源库有 289,495 条观察、283,692 个资源、222 个候选，大小为 1.04 GB；新增合格 host-year / EED 仍为零。这些是用户提供的旧版本执行结果，不能作为本次实现的线上性能数据。

## 优化目标与节点分工

目标是提高从真实来源到可复核净贡献的吞吐。HTTP 请求、元数据行、解析记录、唯一待审键和最终 EED 分开计量。发现队列耗尽时，提高空轮询频率不会增加可消费原件；需要把已有具体文件接入消费者，并让后续审核继续推进。

| 节点 | 发现与 HTTP 协调 | 原件消费 | 本地审核与差集 | 最终共享记账 |
|---|---|---|---|---|
| Azure cp-edge-01 | 保留单一来源协调器，catalog/pages 共用原 source_db | 启用 source-consumer，使用自身 CPU、磁盘和网络 | 有资产时运行完整 B/A 精查与规则审核 | 建议在同机 source-settlement 中完成；需先放置真实累计 A、audit、model |
| AWS cp-aws | 通过 Hub 取得来源请求许可 | 光盘之外继续领取 CDXJ、WARC、目录、网页等支持格式 | 同样可以配置完整 B、audit、model 和 A 快照；没有 B 时仍解析、粗筛 | 提交本地裁决及快照证明，中心确认全局净贡献 |
| Windows | 本机 optical 预算可继续为 0 | 经 Azure 来源 Hub 消费其他来源 | 复用本机已有基线与审核资产 | 本机 A 可作节点快照；共享结算所有者发布的 A 是新奖励权威 |

AWS 没有“只允许 Bloom、不能放完整基线”的代码约束。不同节点不共享远程 SQLite 文件，文件原件直接保管在执行节点；每个上游的请求许可和真实限速仍由同一来源协调器管理。

## 本地做完哪些工作

`source_worker` 在下载、校验、解析之后默认调用 `source_review`：

1. 检查 exact hostname 语义，隔离不可信 TLD、裸 `www` 和重复终端后缀，保留排除理由及来源定位。
2. 按 **完整 hostname 与年份**聚合，同年同一 hostname 的 66 行只形成 1 个键；裸域、`www` 和其他子域保持独立。
3. 有适用 B 时查询完整冻结索引；有 A 快照时查询本地持久索引。没有这些资产时保留未知状态，不阻塞原件消费。
4. 按明确来源规则审核原始字段。符合规则的记录生成含原始 URL、日期字段、来源摘要、定位、规则身份和代表性证据的裁决。
5. 资产完整时生成绑定 B/A 快照的本地结算差集。节点的 `qualified_new_*` 仍为空；最终全局净贡献由共享账本确认。

当前规则实现覆盖逐项 CDXJ 捕获、WARC/WebKB 原生页面时间、明确版次的 DMOZ 目录、明确角色与年份语义的图记录，以及逐项 custodian 记录。普通外链、书目引用、电子邮件或“文件名里有 1999”不会自动获得网站年度资格。缺规则的来源完成粗筛后明确保留为 `review_pending`，不会从待办统计中消失，也不会作为零收益训练样本。

默认使用仓库中的 IANA `2026120200` 快照，并核对本地文件 SHA。当前根区成员资格只用于 hostname 语义，不证明历史年份存在网站；历史退役 TLD 可通过带年份范围、出处与原因的条目加入。该快照是依据官方公布标签转写的 LF 文件，其 SHA 是仓库本地文件的摘要。

Git 属性对该类固定摘要快照禁用换行转换，Windows 的 `core.autocrlf=true` 也必须检出相同字节。回归使用真实临时 Git 仓库验证这一点；手工改成 CRLF 仍会被摘要校验拒绝。

### 避免本地重复处理

基线句柄长期复用；A 按内容摘要与文件身份建立持久索引，同一快照不会每个来源重新扫描。审核状态按 4096 条记录或 5 秒保存一次，把输入位置、聚合结果和计数放在同一事务。它们是事务颗粒，不是来源总量限制。进度文件刷新单独节流，避免每批都 fsync 心跳。

审核缓存由各线程独立持有；配置切换只退休自己的 B 句柄，线程退出时释放，不让多个调用者相互清理缓存，也不增加覆盖整个解析过程的锁。

解析完成后保留 manifest、完整 parser 文件与核验凭据。审核中断只恢复审核；不会为此重新下载或重跑格式解析。下载成功后的 `/v1/acquired` 回执独立持久投递，解析失败也不会隐藏已经取得的真实原件。

Windows 在验证原件之前取得允许共享读取、禁止共享写入和删除的文件句柄，一直持有到解析结果和核验凭据发布结束。这样，同尺寸、同一时钟刻度内的改写或替换也会被系统拒绝；现有解析器可以继续按路径只读打开，不需要增加一次完整文件扫描或复制。POSIX 保留既有原件摘要与文件身份检查。

## 先聚合，再上行

新 worker 默认 `result_delivery: "review_only"`。实际紧凑回传有明确覆盖条件：CDXJ 的全部结果都能由唯一 hostname-year 及其已裁决代表证据覆盖，且没有 source links、解析拒绝、未定年、核心年份外或语义隔离记录。

满足条件时只上传审核 sidecar。完整原件、完整 parser JSONL 及其校验记录留在消费节点；Hub 保存节点、路径、SHA 和字节数，不声称自己持有全文。Hub 只校验紧凑证据，不再逐行解析完整重复流。

其他输入自动回退 `full`；HTML 中的新来源链接和未定年材料仍完整回传。可显式配置 `source_worker.result_delivery: "full"`。旧 outbox 保持原传输方式，不因升级重写未确认收据。`export-review` 能导出紧凑证据和远端完整文件位置，并分别报告实际 observation 行、sidecar 行、节点仍保留的 parser 行数。

真实 HTTP 隔离测试中，66 条重复 CDXJ 的 parser 文件为 **54,234 B**，审核文件为 **2,056 B**。两个文件全部回传为 56,290 B，紧凑模式实际 PUT payload 为 2,056 B，减少 **96.35%**。测试同时确认完整文件仍在 worker、Hub 没有全文、ACK 丢失重投没有第二次 PUT。这是该合成样例的应用 payload 结果，不是生产吞吐或全部网络字节。

## 共享结算与恢复

`source_settlement` 消费 Hub 已接受的审核版本。它检查配置的 authority、规则、数据类别与策略摘要，在读取 sidecar 的同一流中核对当前 SHA/大小，防止接收后损坏的证据被计分。

中心可以采用节点绑定完整 B 的精查结果；缺 B 的节点仍可交来资格裁决，由中心有基线时完成差集。对节点 A 的判断，中心始终再次核对自己的 `discovery_seen`。节点使用旧 A 不需要停工等待同步：当前全球 A 会在奖励事务中扣除。节点私有 A 中的键也不会掩盖中央尚未记账的合格增量。

奖励、全局唯一 hostname/year、已完成范围、学习反馈和 EED 指标位于同一 SQLite 写事务。验证和准备尽量在写锁外完成。多个节点同时提交相同旧 A 下的重叠结果，净贡献仍只记录一次。崩溃发生在奖励之后、Queue ACK 之前时，重放返回已有结果，不再次增加 EED 或吞吐计数。

中央结算也改成了磁盘暂存：年度键、原始决策校验、规范化和摘要在共享主库写锁外完成，每次最多保留 4096 条记录的 Python 批次。主事务通过 `INSERT SELECT` 合并已验证键和裁决，不再全量建立 keys / reviewed / all_reviewed 三份 Python 容器，也不在写锁内重新读源文件或重编码整份证据。临时库放在账本所在文件系统，失败清理，不成为第二本奖励账。

12,000 个唯一键、31,321,780 B 合成裁决的定向回归中，Python tracemalloc 峰值约 11.92 MB；该值不是总 RSS，也不是生产百万键基准。旧 batch_id、重复 witness 覆盖语义和 records SHA 保持兼容。合并仍需一个保证净奖励原子性的写事务，其实际锁占用应在部署后由阶段耗时观察。

完整裁决的真实零增量才可以作负反馈。仍有待审、未定年、语义隔离或 parser 拒绝项时，合格子集可以正常结算，未解决的残留不会被解释成整个来源已无价值。正收益由来源节点沿已观察的发现路径回写已有策略，而不是奖励元数据数量。

### A 的发布与空间

共享 SQLite 奖励账本每批立即更新。累计 JSONL 交换快照默认按 **30 秒**合并发布，正常停机排空及 `--once` 强制发布最后已提交的 revision；这段等待不暂停下载、解析、审核或奖励。

发布先保存持久意图，再原子替换 `current-reviewed.json`，崩溃重启能完成未结束的发布。首次 prior 绑定也会从全局账本发布一次，避免另一连接在初始化期间提交的新奖励被跳过。

默认只保留最近 **2 份由本协调器生成**的完整 A 快照，原有 prior 文件从不清理。历史发布 SHA、revision、首次获奖批次映射及完整不可变裁决保留，因此旧快照可逐字节重建；节点自己持有的旧 A 文件不受中央清理影响。可配置 `snapshot_retention: null` 保留全部生成快照。

需要重建一个旧的生成快照时，在停止该结算组件后执行：

```sh
python -m creeperman.source_settlement --config AZURE_NODE_JSON \
  --export-snapshot ACTUAL_PUBLISHED_SHA256 --snapshot-out NEW_EXPORT_PATH
```

导出不切换当前指针，目的文件必须不存在。每次快照发布仍需写一次完整累计 A；本次减少发布频率、重复 JSON 编解码和历史全文占用，没有把它描述成增量文件格式。

## 从当前暂停状态部署

### 1. 更新全部二进制，保留各自状态

可从 `862ec1b` 直接升级本次提交，不必先运行中间版本 `38c8f65`。保留原 source_db、optical 库、worker state、令牌、490 行累计账本和用户保全的 stash / 本地独有文件。

```sh
python -m pip install -e ".[source,archive,local,transfer]"
```

先按 [三节点来源消费配置](SOURCE_CONSUMPTION_2026-12-03.md#三节点接入) 在三台机器都加入 `source-consumer`。Azure 继续保留已拆分的 pages 单元；Windows 不使用 `--production` 去改掉本地 optical 的 0 预算。

### 2. 配置节点审核资产与统一规则

下面是配置结构，不包含生产证据。将占位字段替换为当前真实资产和已核准来源范围。已有字段直接复用；缺少完整 B 的节点可省略 `baseline`，让中央完成精查。

```json
{
  "baseline": "LOCAL_FROZEN_BASELINE_DIRECTORY",
  "audit": "EXISTING_BASELINE_AUDIT_JSON",
  "model": "EXISTING_SCORING_MODEL_JSON",
  "reviewed_pointer": "LOCAL_CURRENT_REVIEWED_POINTER",
  "source_review": {
    "rule_version": "EXISTING_REVIEWED_LEDGER_RULE_VERSION",
    "data_kind": "recorded",
    "rules": [
      {
        "id": "ACTUAL_SOURCE_CAPTURE_RULE",
        "profile": "capture_index",
        "origin_family": "ACTUAL_ORIGIN_FAMILY",
        "trusted_scope": {
          "origin": "https://ACTUAL_ARCHIVE_HOST",
          "path_prefix": "/ACTUAL_VERIFIED_COLLECTION_PATH/"
        },
        "reviewer": "ACTUAL_REVIEW_OWNER",
        "reason": "ACTUAL_RULE_AND_SOURCE_JUSTIFICATION",
        "date_semantics": "archive_capture_timestamp",
        "statuses": [200],
        "mimetypes": ["text/html", "application/xhtml+xml"]
      }
    ]
  }
}
```

规则也支持绑定单个原件 `input_sha256`，不要求所有文件都单独写 SHA；已经核准的来源族和实际 URL 范围可以覆盖后续该范围内的新原件。目录版次额外绑定 `edition_sha256`、`edition_year`、`date_locator`。各节点本地资产路径可以不同，公共规则内容与策略摘要应一致。

现有累计 490 行 A 必须作为 **完整 prior** 使用。Azure 若没有这些资产，应先复制已核验的实际 A、pointer、audit、model；不能用空账本或某一批 delta 代替。保留原始 A 文件，核对 pointer 的 authority 与全文 SHA。规则版本沿用该账本的实际版本。

### 3. 在来源 Hub 同机启用共享结算

在 Azure 节点配置中加入：

```json
{
  "source_settlement": {
    "enabled": true,
    "data_kind": "recorded",
    "publication_seconds": 30,
    "snapshot_retention": 2
  }
}
```

`source_settlement` 自动复用顶层 source_db、source_hub.state 和审核资产。它是单独的受管组件，原件审核仍在所有 worker 上并行执行。首次绑定 prior 只计历史累计，不当作新奖励或新速度。

```sh
python -m creeperman.local_node --config AZURE_NODE_JSON service-plan
python -m creeperman.source_settlement --config AZURE_NODE_JSON --once
```

`--once` 是实际执行一次待审核结算并发布 A；在恢复常驻服务之前使用，避免与同一结算所有者并行运行。缺规则的来源会保留待审状态。实际正常运行仍由 `node_supervisor run` / 现有系统单元管理。

### 4. 在停机窗口压缩旧来源库

现有 1.04 GB 库不会在启动时偷偷全量改写。用户当前已停止所有相关服务，适合按 [迁移手册](SOURCE_METADATA_STORAGE_2026-12-03.md#旧生产库的停机迁移) 执行 `source_storage compact --backup ... --vacuum`。它验证原件、请求、资源、观察、witness 等逻辑指纹，保存可回退的 SQLite 备份。

迁移后必须统一使用新代码；若回退 `862ec1b` 或 `38c8f65`，应停止服务并恢复迁移前库。只读视图兼容不等于旧 UPSERT 写入兼容。

### 5. 补齐规则或资产后重审已有消费结果

无规则的旧结果保留在 `review_pending`，状态中的 `review_waiting_policy_sources` 可见。更新公共审核规则和中心配置后，在持有该来源完整 parser 和完成收据的节点执行：

```sh
python -m creeperman.source_worker --hub AZURE_SOURCE_HTTPS_URL \
  --worker-id EXISTING_WORKER_ID --state EXISTING_SOURCE_WORKER_STATE \
  --token-file EXISTING_SOURCE_TOKEN_FILE --review-config NODE_JSON --rereview-only
```

该入口显式扫描自己的已完成任务；正常消费者启动不额外扫描全部历史。它读取完整 parser 和原始完成提交链，保存独立重审 outbox，通过 `/v1/review` 提交新版本；原件已释放也可重审。旧 sidecar、原始 complete 和已有奖励都不覆盖。规则未变且审核能力未变时跳过；补齐 audit/model/B 可触发重新审核，单纯 A 快照更新不强制重审全部历史。缺必要 parser 或完成绑定的条目明确报告 blocked，不重新取数来掩盖缓存缺失。可重复 `--job ACTUAL_JOB_ID` 只重审选定来源。

新版本由策略摘要与 sidecar 摘要共同绑定。旧版本的延迟结算或 ACK 只更新对应历史，不能把新版本误标完成。重审可以增加新获裁决的全球唯一键；相同来源的重审零增量不会反复增加负反馈，也不会重新增加下载数、解析来源数或首次有效来源数。

若仅能力元数据改变，而策略摘要和 sidecar 字节均与旧版相同，重审会明确报告不可变版本冲突，保留本地产物，不覆盖历史 manifest。它不会把没有提交的新审核伪装成成功。

## 消费效率与迭代依据

[指标完整定义](PIPELINE_METRICS.md) 分开记录：发现请求、新可消费文件、成功解析来源、含可审核证据的来源、最终产生净 EED 的来源，以及每个阶段的字节和耗时。`yielding_sources` 对同一个来源首次正收益计一次，`yielding_batches` 记录正收益批次。

指标随已有业务事务按批记录，不逐行写遥测；状态读取只查物化小表和分钟桶。历史导入不产生实时速度。墙钟速度包括等待和空闲；活跃处理效率只用有实测时长的批次，不能把它当成集群墙钟吞吐。来源和任务 ID 保留在收据上下文，URL/hostname 不成为时间序列标签。

```sh
python -m creeperman.pipeline_metrics --db AZURE_SOURCE_DB --window 300 --window 3600
python -m creeperman.pipeline_metrics --db AZURE_SOURCE_HUB_STATE/queue.sqlite3 --window 300 --window 3600
python -m creeperman.node_supervisor --config NODE_JSON status
```

source_db 主要持有 catalog/pages 和最终结算指标；queue 库持有通用来源的取得原件、解析、审核与传输结果。按阶段比较，不跨库把同一阶段或同一原件字节重复相加。尚无测时的下载活跃速度返回 null。

## 成熟实现与本仓库采用的机制

| 官方项目 / 实现 | 核查的机制 | 本次采用 |
|---|---|---|
| [Spark reduceByKey](https://spark.apache.org/docs/3.5.8/api/python/reference/api/pyspark.RDD.reduceByKey.html) | mapper 本地先合并同键，再发送 reducer | 节点聚合唯一 hostname-year 后回传紧凑审核证据 |
| [RocksDB MultiGet](https://github.com/meta/rocksdb/wiki/MultiGet-Performance) | 批量键查询复用索引与数据块，改善局部性 | 先去重、按年和主机排序、复用长期基线句柄 |
| [Flink fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/) | 输入位置与处理状态一致保存，事务或幂等输出 | 审核检查点、持久 outbox、全局唯一奖励及发布意图 |
| [Heritrix / OutbackCDX](SOURCE_METADATA_STORAGE_2026-12-03.md#参考的成熟实现) | 内容摘要历史、批写、增量序列 | JSON 正文共享、独立出处、批量摄取与变化队列 |
| [Scrapy Stats](https://docs.scrapy.org/en/latest/topics/stats.html)、[Prometheus instrumentation](https://prometheus.io/docs/practices/instrumentation/) | 低成本计数、逐阶段量、控制标签基数 | 批内整数累计、事务内一次持久化、低基数分钟桶 |
| [ACHE](https://github.com/ViDA-NYU/ache) | 用相关性结果学习后续链接优先级 | 复用已有路径学习，仅由真实已结算结果形成奖励 |

这些参考用于机制选择；本次没有新增 Spark、Flink、RocksDB 或 Prometheus 运行服务，也没有宣称跑赢这些项目的基准。

## 验收边界

部署后应同时看到三台机器的 source-consumer、真实输入与解析完成、明确待审核数量、结算回执和净贡献变化。零 EED 仍是可能的真实结果：支持格式不等于来源含有基线外年度网站证据。

工程回归覆盖真实本地 HTTP、旧 outbox、并发奖励、提交后损坏、旧 A、远端原件定位、发布崩溃及旧库迁移。工程 fixture 与生产账本隔离。公开基准的单次元数据摄取从 1.8371 秒到 0.8634 秒，空间从 25,616,384 B 到 15,396,864 B；仅说明该 10,000 文件描述样本的结构改善，详见 [工程收据](../audit/engineering/source_metadata_storage_20261203.json)。

本地完整回归为 **787 passed / 8 skipped，90.28 秒**；跳过项包括 Windows 原生进程身份/PowerShell 1 项及原生文件共享 7 项，交由 Windows CI 执行。完整命令与关键联测在 [验证记录](../audit/engineering/source_review_validation_20261203.json)。新增跨模块真实 HTTP 测试将粗筛、Coordinator 待审、同策略补齐 authority/B、重审、结算、旧收据重放和重启串在一起；67 条合成输入中，66 条重复新键加 1 条基线内键只产生 1 个 host-year / 0.6321 EED，原件、完整 parser、旧 sidecar 和初始 complete 均保持原字节。

原生 Windows 的首轮 CI 额外暴露并修复了固定摘要快照被 Git 转换换行、备份文件以只读句柄调用 fsync 两个实际平台问题；另修正了摘要兼容测试的默认字符编码，生产摘要算法没有改变。固定快照使用真实 Windows 风格 Git 检出回归验证，备份另通过 9 项定向回归。

后续复跑又定位了两处具体边界：线程模拟的双消费者曾因全局审核缓存并发清理，使 1 个来源解析失败后回到重试队列；每线程缓存修复后，保留前序 B 句柄的真实 HTTP 回归连续 10 轮均完成全部 12 个任务、租约与收据。Windows 的 stat 同刻度改写检查改由上述共享句柄保护，并新增 7 个原生测试验证改写、替换、已有写句柄冲突和异常释放。

本次尚未在生产节点采集或产生新 EED。源站下载中断后的 HTTP Range 续传仍未实现；结果上行已有断点续传。未知容器仍需明确的适配器绑定。节点 A 的跨机分发仍沿部署文件同步进行，较旧节点 A 不影响中央去重正确性。后续性能判断应由实际阶段速度、净 EED 速度、重试字节和磁盘增长共同决定。
