# 来源消费与真实产出指标

本页说明 `pipeline_metrics` 的统计口径。指标随真实业务收据提交，服务心跳、空队列轮询和工程样例不产生发现量或 EED。已有台账的累计值继续由业务账本负责；新安装指标模块不会把旧库记录的数量除以启动后的几秒钟。

## 从发现到净贡献

| 阶段 | 主要计数 | 可以据此判断什么 |
| --- | --- | --- |
| `discover` | `requests`、`http_successes`、`parsed_responses`、`invalid_responses`、`truncated_responses`、`transport_errors`、`sources_discovered`、`eligible_file_candidates` | HTTP 200 与完整解析成功分开。可进入消费的文件候选尚未证明有历史网站价值。 |
| `recover` | `recovered_responses`、`sources_discovered`、`observation_records`、`input_bytes` | 已保留 catalog 响应的离线恢复；无新增 HTTP 请求，原采集指标和失败收据不改写。 |
| `intake` | `admitted_sources` | 协调器首次接纳的来源任务。它与上游首次发现是两个阶段，不能相加当成新来源。 |
| `robots` | `requests`、`http_successes`、`http_failures`、`received_bytes` | 协调器真实执行的 robots 请求；与来源 GET 分开。 |
| `download` | `requests`、`received_bytes`、`downloaded_sources`、`retained_sources`、`input_bytes` | HTTP 成本与通过校验的原件。来源 GET 的所有实际尝试保留；同一任务与 SHA 的原件成功回执只计一次。 |
| `parse` | `parsed_sources`、`observation_records`、`source_link_records`、`input_bytes`、`logical_result_bytes` | 原件通过校验且节点解析完成；记录行数不代表唯一 hostname-year。完整解析结果可以由工作节点保留。 |
| `review` | `reviewed_sources`、`reviewed_versions`、`reviewed_records`、`source_reviewable_keys`、`evidence_bearing_sources` | 首次审核来源数与审核版本数分开。键计数是每个审核版本内的唯一 hostname-year 工作量，重审和跨来源重叠都不能当成新发现。 |
| `settle` | `net_host_years`、`net_eed`、`yielding_sources`、`yielding_batches` | 权威结算按当前基线和累计审核集计算真实净增；有正净 EED 的批次计为 yielding batch，同一来源首次产生正净 EED 才增加 yielding source。 |

“有效来源”应具体说是可消费候选、已解析来源、有可审核证据的来源，还是最终产生正净 EED 的来源。`yielding_sources` 采用最后一种口径。66 行同一 hostname、同一年的 CDXJ，即使逐行解析成功，也只能产生 1 个源内唯一键；最终新增仍可能为 0。

状态输出中的 `by_stage` 和 `windows[].by_stage` 是吞吐分析入口。兼容的 `live.counters` 是**各阶段事件的和**：例如下载与解析都处理了同一份原件，不能把两阶段 `input_bytes` 的和称为独立下载字节。`historical_by_stage` 另列显式导入的历史累计值。

2026-12-03 的 chunked 响应修复后，catalog 每次完成请求同时写入解析结果计数。`http_successes` 仅表示状态码为 200，读取中断或 JSON 无效时也不能把它解释成成功消费。`parsed_responses` 表示本次响应通过 provider 解析且投影提交；它仍不是有正 EED 的来源数。旧收据不补写这些新计数，因此跨升级区间不能直接用新 `parsed_responses` 除以包含旧历史的 `http_successes` 推定解析成功率。应选全部位于升级后的窗口，或检查原始请求收据的同一批次。

离线恢复单独进入 `recover`，记录实际恢复时长及新观察、候选。恢复不会增加 `requests`、`http_successes` 或净 EED，也不会将旧 `invalid_response` 成本改为历史成功；重新执行同一恢复不再计数。详见[响应修复与离线恢复](HTTP_RESPONSE_REPAIR_2026-12-03.md)。

## 节点审核回传与保留位置

完成收据支持 `result_delivery="full"` 和 `result_delivery="review_only"`。没有该字段的旧客户端保持 full。review_only 必须同时携带经过校验的审核 sidecar，以及 `parser_cache={worker,path,sha256,bytes}`；原件仍由 `raw_cache` 绑定。两份缓存都保留在执行节点，Hub 保存其不可变位置与内容身份。

review_only 时，Hub 校验 parser manifest 的任务、输入、来源身份与计数关系，再校验实际收到的 sidecar；不会打开或声称持有完整 parser JSONL。当前可以完整覆盖审核需求的紧凑通路是：CDXJ、仅含 observation、每个源内唯一 hostname-year 均有明确审核决策及代表 capture 证据，而且没有未代表的线索、解析拒绝、无日期项、扩展年份或语义排除。工作节点先检查，Hub 再检查；不满足条件的来源继续使用 full，所有来源格式仍可消费。

两种通路都保留完整原件和节点 parser 文件。后台结算只需要已提交 sidecar，其输入中同时带回传方式与 parser 缓存位置。手工 `export-review` 遇到 review_only 时输出唯一键 sidecar、原始节点决策／证据和完整 parser 的保留位置，明确区分已导出的审核键数与节点保留的原始 observation 行数。

字节统计使用以下口径：

| 字段 | 含义 |
| --- | --- |
| `logical_result_bytes`；兼容字段 `result_bytes` | 节点实际生成的完整 parser JSONL 逻辑字节数；不代表 Hub 收到了全文。 |
| `committed_parser_payload_bytes` | 以 full 通路接受的 parser 内容引用字节数；review_only 为 0。 |
| `committed_review_payload_bytes` | 已接受的 sidecar 内容引用字节数。 |
| `committed_payload_bytes` | 上述两项之和，按已提交来源收据累计。 |

这些 payload 计数不是网络接口流量，也不是去重后的实际磁盘占用；重试、HTTP 头、TLS、缓存命中不在该数值中。真实 wire bytes 应由传输端或系统监控测量。相同收据重投不会再次增加已提交 payload 量；改变 delivery 或 parser cache 的重复提交会被拒绝。

## 时间、分母与空闲

墙钟速率以本账本开始观测后的实际经过时间为分母，包括空闲、等待和停机。全期分母为 `as_of_epoch - observed_since_epoch`。不同节点的系列使用同一个观测区间，不能将其误读为该节点的在线时长。

活跃速率只使用有持久测时的业务批次：

`active_rate = sum(有测时批次的计数) / sum(这些批次的活跃秒数)`

这是一项任务处理效率，跨节点相加的活跃秒数可能重叠，不能当成集群墙钟时长。缺测时的批次仍保留计数，并在 `active_rate_coverage` 中说明覆盖范围；不会把它们的计数塞入已有批次的分母。下载准入等待、排队和 lease 时间不冒充下载活跃时间。没有可靠下载测时的原件回执，其活跃速率为 `null`。

窗口速率使用 60 秒桶。窗口末端包含当前分钟；开头不足一分钟的旧桶被排除，并返回实际 `since_epoch`、`covered_seconds` 与请求的 `requested_seconds`。例如请求 300 秒窗口，实际覆盖可能为 270 秒。分母为零时返回 `null` 及原因。显式历史导入无论是否附带旧时长，均不产生实时或窗口速率。

时间桶标记的是**本账本观察到完成收据的时刻**。离线节点积压回执恢复上送时，窗口反映这批完成收据的到达；有测时覆盖的任务处理效率单独保留。原始 HTTP 收据、来源和任务 ID 可以继续追溯实际工作，不能从上送速度反推此前未知的采集速度。

## 持久化与读取开销

`record_batch(db, event_id, ...)` 在已有业务写事务中运行，不自行提交。一次请求、一个来源结果、一份审核结果或一批结算各写一次。解析数百万条记录时，只在内存中累计该批整数，不逐行写指标。

相同事件 ID 与相同内容的重投返回 `False`；同一 ID 对应不同内容则报错。业务事务回滚时，指标同时回滚。历史迁移只重建队列状态和请求状态的累计 gauge，不制造新完成事件。`net_eed` 持久值使用精确十进制字符串，速率显示可使用浮点近似。

`snapshot()` 只读取按阶段、节点和来源族汇总的小表，以及指定时间范围的分钟桶，不扫描事件收据或整本来源账。任务状态、格式、待处理字节和 blocker 数也由业务事务中的触发器维护；最旧任务、活跃租约和最近提交通过索引查询。schema 迁移时才做一次旧状态汇总。分钟桶保留 7 天，控制循环每次至多清理 256 个过期桶，事件幂等 ID 保留。

节点和来源族用于汇总，hostname、URL、任务 ID 不作为时间序列标签。源和任务 ID 只进入批次审计上下文。旧配置中把 URL 当来源族的异常标签归入 `unclassified`，通过业务收据追溯原值。

## 规则补齐与重审

粗筛完成但没有合格证据时，当前审核进入独立的 `review_pending` 状态，保留原因和 sidecar。它不被标成 settled，也不在后台结算热循环中反复领取。`review_waiting_policy_sources` 显示这部分来源；`review_pending_sources` 同时包含尚未审核和等待补齐规则的来源。

补齐节点审核配置后，可以用工作节点的 `--rereview-only` 模式显式扫描自己的已完成任务。该模式利用仍保留的原件和 parser JSONL，只重新审核，不重新下载或解析；缓存不可用的项报告 blocked。新 sidecar 通过原已提交 worker/token 上传，再用 `/v1/review` 提交，原始完成收据保持不变。

审核版本身份由 `(policy_sha256, result_sha256)` 共同决定。两份规则可以得出相同 sidecar 字节，仍分别保留其审核版本；同一版本身份的不同 manifest 会被拒绝。版本和结算／待审核回执进入不可修改的历史表，当前审核只是调度投影。旧 complete 原样重投仍返回 duplicate；旧审核 ACK 重投不会把当前审核退回旧版本。并发到达的旧结算回执绑定它原来的两个 SHA，只更新对应历史，不会把新审核标成已结算。

重审增加 `reviewed_versions` 和本次实际审核工作量，不再增加该来源的 `reviewed_sources`。`reviewable_sources`／`evidence_bearing_sources` 也仅在同一来源首次出现相应有效证据时增加。`current_source_reviewable_keys` 是每份来源**当前** sidecar 唯一键数之和，由小表维护；它不重复叠加该来源的旧审核版本，但跨来源仍可能重叠。真实全球净增仍只读权威结算的 `net_host_years` 与 `net_eed`。

## 查看与实测

协调器状态已包含 `metrics`。可以单独只读查看某份账本：

```sh
python -m creeperman.pipeline_metrics --db work/source-hub/queue.sqlite3 --window 300 --window 3600
python -m creeperman.pipeline_metrics --db work/source-frontier.sqlite --window 3600
```

CLI 不初始化或改写旧库。缺少指标历史时返回 `available: false`，不会补造速度。

不同机器的 SQLite、磁盘和任务大小不同，可在目标节点运行独立临时库微基准：

```sh
PYTHONPATH=src python scripts/benchmark_pipeline_metrics.py --batches 1000 --trials 3
```

脚本输出标记为 `synthetic_fixture`，不向来源账或生产台账写入。它比较逐批业务提交与附带指标的业务提交，并报告状态读取耗时。2026-12-03 的开发临时环境中，1000 批、3 次中位数的增量约为 81.5 微秒/批，已有指标的单次状态读取约为 89.8 微秒，完整结果见[工程收据](../audit/engineering/pipeline_metrics_20261203.json)。这只说明该环境下该负载的成本，部署节点应自行复测；它不是采集速度或生产性能承诺。

## 采用的公开实现经验

- [Scrapy Stats Collector 文档](https://docs.scrapy.org/en/latest/topics/stats.html)及[实现](https://docs.scrapy.org/en/latest/_modules/scrapy/statscollectors.html)使用简单键值计数，增量累加在内存完成。本项目沿用批内整数累加，但把批次完成与现有业务事务一起持久化，以支持重启和回执重投。
- [Apache StormCrawler Monitoring and Metrics](https://stormcrawler.apache.org/docs/latest/index.html#_monitoring_and_metrics)分开记录抓取数量、字节、队列时间、抓取时间、线程/队列 gauge，并按时间桶报告。这里沿用阶段划分与时间桶，区分处理效率和端到端墙钟吞吐。
- [Prometheus instrumentation guidance](https://prometheus.io/docs/practices/instrumentation/)建议离线流水线逐阶段记录输入、在途、输出和最近进展，限制标签基数，避免在关键内层循环中反复更新复杂指标，并通过基准确认开销。本项目不把心跳或虚构条目送入证据流水线；最近真实完成时间与服务心跳各自记录。

本指标层没有引入 Scrapy、Storm 或 Prometheus 服务依赖，也没有改动来源预算或请求准入策略。
