# 下载等待期间的持续派发

[运行时代码 9e1d412](https://github.com/Qesire/Creeperman/commit/9e1d41202766ecb2cd79b95292c66f1be2f52983)接通两个并发入口。此前[单个 Worker 实验](D140_WORKER_PARALLEL_20261227.md)证明已入队的保留件可并发领取。当时每次清理后才供给下一页，无法验证下载重叠。

## 怎样判断下载延迟已被覆盖

对已预热的来源，跟踪相邻正文 GET 的**启动间隔**、实际重叠和最后一次启动到签收的时长。设平均下载时长为 L，容许的启动间隔为 s，窗口为 W。输入充足且可以独立授权时，平均在途需求约为 L/s，初始估算可取 W ≥ ceil(L/s)。吞吐还受来源额度、可见后继链接、处理速度和签收能力限制。长尾和突发需要额外余量。没有新件可发时，最后一件的剩余时间仍计入整批耗时。

2026-12-27 以隔离账本从已经清理的 122 个 Pastinter 搜索页继续。6 个查询沿已观察的表单和 Next 展开，发现进程通过逐次校验授权的 curl 适配器发起真实 HTTPS 请求。处理端只有一个常驻 HTML Worker，使用本机 TLS 控制服务、共享输入和直传。实网数据衡量发现端下载与领取、提交及 Inbox 签收的重叠。Worker 直接下载原件的对照见下一节。

| 时段 | 页数 | GET 时长之和 | 首次 GET 至最后签收 | 峰值在途 | 在其他下载期间启动 | 后发且抢先签收 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 开发中首次并发试跑 | 12 | 112.801 s | 52.371 s | 4 | 10 | 4 |
| 最终代码，先单路 | 3 | 23.661 s | 24.684 s | 1 | 0 | 0 |
| 最终代码，自动并发 | 10 | 100.226 s | 50.363 s | 4 | 9 | 3 |
| 最终代码，后单路 | 3 | 24.232 s | 25.050 s | 1 | 0 | 0 |

- 首次试跑包含冷启动和爬升。随后同一进程按单路、自动、单路顺序取 16 个新页。各段从首次正文请求启动计到最后一次 Inbox 确认，包含本地启动与传输开销，排除最初 robots 和段间等待。两段单路合计每页 8.289 秒，并发段每页 5.036 秒，短时吞吐比为 1.65。样本页面不同，无法把全部差值归因于调度。
- 自动组 10 页的平均下载时间为 10.023 秒。试验自设每 3.10 秒最多启动一次，估算需要 4 个在途槽。首发至末发为 28.3497 秒，9 个间隔的理想下界为 27.90 秒，实际启动速率达到该上限的 98.4%，最大间隔为 3.225 秒。第 10 页启动后停止补件，到最后签收另用 22.014 秒。启动速率达成比例只度量这 9 个间隔。
- 自动组的 GET 结束至入队、入队至领取、入队至签收的中位数依次为 134.55、60.49、200.19 毫秒。例如第 2 页在第 3.13 秒启动，第 13.09 秒才下载完。第 3 页在第 6.36 秒启动，第 12.98 秒已签收。
- 两轮共 28 个唯一页面 GET 和两次 robots 检查。共用同一小时窗口，账本核销 30 次、475,838 字节，限额为 36 次、96 MiB。最小实测启动间隔 3.1296 秒。短时速度不能直接外推为全天吞吐。Worker 对来源的二次请求为 0。
- 28 份均已签收、完成清理。直传落盘后，4 份的生产者删除确认早于 Inbox 验证。复核逐件匹配直传报告、producer_retired 时间、签收摘要和压缩证据。普通拉取仍验证签收先于清理。
- 共 2,600 行证据，其中 410 个目录条目各有唯一匹配。按入队顺序对前 122 页和本批已见项去重，样本内新增 328 个主机年，合计 1,960。未连接生产、CDX、冻结 B 或最新累计 A，未做正式年度裁决或净 EED 结算。

## 单个 Worker 直接下载

[回环实验](../../audit/engineering/check_download_pipeline_20261227.py)用本地 TLS 服务提供合成 CDXJ 原件，走真实 Worker 的授权、网络、解析、直传与签收流程。所有时间为 3 次中位数。

**新任务晚到。** 一个解析器，第一份原件的服务端延迟 350 毫秒，收到 GET 后 30 毫秒再放入一个独立来源。旧实现把上次授权时的空队列提示沿用到下载结束。现在自动模式在全部目标槽占用且有实际网络授权时，允许额外一个空闲槽等待新件，沿用容量、轮询和冷却限制。缓存续读没有真实请求额度，不能触发该动作。

| 版本 | 后件入队至领取 | 后件入队至启动 GET | 两个 GET 重叠 |
| --- | ---: | ---: | ---: |
| [9941f83](../../audit/engineering/download_pipeline_before_20261227.json) | 342.79 ms | 352.17 ms | 0 ms |
| [9e1d412](../../audit/engineering/download_pipeline_20261227.json) | 23.84 ms | 39.34 ms | 281.00 ms |

**连续积压。** 每组 32 个原件，另有 32 次 robots 检查，起点是首份授权，终点是末份报告，之后再验证全部签收与清理。顺序交替运行。

| 来源和模式 | 不加延迟 | 每个原件增加 180 ms | 延迟组峰值 GET |
| --- | ---: | ---: | ---: |
| 8 来源，单槽 | 0.9722 s | 7.0508 s | 1 |
| 8 来源，自动 | 1.4494 s | 1.6911 s | 8 |
| 单来源，自动，来源串行 | 未测 | 7.1267 s | 1 |
| 单来源，自动，来源允许自适应并发 | 未测 | 2.0709 s | 7 |

8 来源延迟组的吞吐比为 4.17，32 次 GET 中有 29 次在另一件下载期间启动。各自扣除无延迟用时后，单槽额外耗时 6.0786 秒，自动额外耗时 0.2417 秒。由此估计该负载下覆盖的额外等待为 1 − 0.2417 / 6.0786 ≈ 96.0%。无附加延迟时本机单槽更快。该比例只适用于此合成对照。

## 供给端接线

以前启用网络的 publisher-feed 把容量和每轮启动数都固定为 1。现在每个 URL 在同一个 Frontier 写事务中申请预算、排重、计入未完成需求。网络线程各写独立日志，协调器确认报告后随到随发布，重读后继、重新计价、继续补件。缓冲已满时，消费或签收也能在慢请求结束前触发复查。慢请求未完成期间按 0.2 秒间隔检查这类容量变化。

在[已有发现配置](D140_CONTINUOUS_SUPPLY_20261227.md#接线与使用)中合并相应字段。保留已登记节点、资源预留、原件目录、站点约束和历史账本。以下仅列出本次隔离实验用的相关字段，不能直接替换完整配置。

```json
{
  "frontier": {
    "publisher": {"parallel": ["print"], "claimants": ["a"]},
    "providers": {"print": {"hosts": ["dir.pastinter.net"], "interval_s": 0,
                            "adaptive": {"initial_s": 7.14},
                            "window_seconds": 3600, "requests": 36, "bytes": 100663296}},
    "discovery": {"node": "d", "low": 1, "high": 3, "online_s": 120,
                  "publisher_provider": "print",
                  "providers": {"print": {"requests_max": 2, "bytes_max": 6291456}}}
  },
  "publisher_feed": {"provider": "print", "max_pending": 6, "shared_inputs": true,
                     "concurrency": "auto", "start_interval_s": 3.1}
}
```

- `publisher.parallel` 仅列允许并发且启用自适应的来源。没有启用的来源沿用原单路流程。`claimants` 要保留所有仍需处理任务的身份。Worker 按[并行领取手册](D140_WORKER_PARALLEL_20261227.md#开启与回退)配置，使用直传并持续运行。共享目录必须对处理端可读。
- `start_interval_s` 是额外的请求启动间隔，包含 robots，默认 0。此次只把自己给隔离实验设定的等待改为按启动计时。来源明确要求的响应后间隔继续用 `interval_s`。已有冷却、robots、服务退避和窗口限额保持有效。冷启动、规则过期或不可存储时先单路检查，确认过的有效规则逐目标重验。
- `concurrency` 可设正整数或自动。自动上限取连接数、窗口和 `max_pending` 中的最小值，实际并发还取决于来源授权、就绪链接、在线需求和缓冲容量。若要临时退回单路，维持原身份及目录，排空后改为 1。重启仍会核对早先所有槽的日志。
- 运行 `python -m creeperman.d140 --config "$FRONTIER" publisher-feed --acquire --continuous`。不加 `--acquire` 只消费保留页。到件日志的 `in_flight` 是处理该完成事件时尚未移出的数量。可按 HTTP 时间区间复核真实并发。暂停或停止时停止补发，收齐已在途的报告。

## 离线复核

[实网汇总和相对时间](../../audit/engineering/publisher_pipeline_20261227.json)可用[复核脚本](../../audit/engineering/check_publisher_pipeline_20261227.py)重建。安装项目 source、transfer、test 依赖。本机 TLS 实验另需 OpenSSL。按顺序将三个私有包 Creeperman-publisher-field-20261227.zip、Creeperman-worker-field-20261227.zip、Creeperman-download-pipeline-20261227.zip 分目录解压。新包的 SHA-256 为 `c7b07f9b49df519aa867482b653a4bc6289f7816886dc807d0ca4da16362d83f`。在各解压目录执行 `sha256sum --quiet -c SHA256SUMS`，再从仓库根目录运行以下命令。

```sh
export PYTHONPATH=src:scripts
export D140_SUPPLY_INPUTS=/path/to/publisher-field
export D140_WORKER_INPUTS=/path/to/worker-field
export D140_PIPELINE_INPUTS=/path/to/download-pipeline
python audit/engineering/check_publisher_pipeline_20261227.py > "$D140_PIPELINE_INPUTS/check.out"
cmp "$D140_PIPELINE_INPUTS/check.out" audit/engineering/publisher_pipeline_20261227.json
python audit/engineering/check_download_pipeline_20261227.py
python -m pytest -q tests/test_d140_download_scout.py tests/test_d140_publisher_pipeline.py
```

前两条复核命令应逐字节一致。合成对照每次重新计时，可加 `--late-only` 只跑晚到任务。对照旧版本时保留脚本，将 PYTHONPATH 的 src 指向 9941f83 对应的源码目录。

## 回归范围

新增的 17 项测试覆盖晚到工作、空闲轮询数量、缓存续读、慢响应、授权与缓冲预留、同源间隔、429 退避、降槽恢复和占用释放。另一次隔离 CLI 检查使用本地构造的响应，在仍有下载时写入停止文件，3 个已启动的搜索任务全部上报，未留下授权。相关本地回归 511 项通过，缺少 D140_OBSERVATORIES 的历史语料，跳过 1 项至少需要 410 页的测试。三批离线复核结果均与各自的 JSON 逐字节一致。[运行时代码的跨平台检查](https://github.com/Qesire/Creeperman/actions/runs/52083459015)另计。
