# D140 私有留存件回放与故障复验

2026-12-27 在隔离工作区执行。两种回放各自使用临时目录，互不交换资格、账本或收据。仓库只保留测试、摘要与汇总数。原件、令牌、逐行结果、生产路径和账本留在私有环境。

## 回放结果

| 输入 | 运行路径 | 可复核的结果 |
| --- | --- | --- |
| 3 份真实馆目 HTML | 固定解析规则和独立标签 | 训练组 2 份、留出组 1 份均与预期输出一致，语料摘要与原审核相同 |
| 同一组 HTML | D140 retained → Frontier → Worker → Outbox → Inbox → 本地审核、尝试记录核对 | 3 个原件、65 条记录，含 37 条无年份观察和 28 条来源链接。每批上限 2 条，34 批全部 ACK 并处理，清理后 Worker 占用归零 |
| 5 项已完成任务的 parser 导出 | 既有 completed-job 收据核验 → 标准来源重审 → 独立校验各份审核 sidecar | 27,292 条观察。Luckman 7,970 条中 37 条未定年，2,453 条年度键重复，余下 5,480 个 1996 年来源合格键 |

HTML 的本地回环 HTTP 使用真实 D140 服务和隔离的测试权威库，只读取按摘要固定的 HTML。馆目页日期不自动赋给外链。每个原件单独分批，34 批仅用于验证拆分、重组与 ACK。入口到最终审核走通，未向原站发起请求。

已完成任务走 recorded 审核路径，使用仓库中的竞赛模型和基线审计绑定，复核全部 5 个任务，包括零观察任务。这里复用已保存的 parser 输出，没有重读光盘或 PDF。标准来源规则只覆盖 Luckman 目录正文，独立恢复附录不并入本次核对。当前缺少完整年度基线 B 和累计已审账本 A，membership 与净新增 EED 均为未知。详见[来源审核口径](../RETAINED_RESULTS_PROCESSING_2026-12-06.md)。

## 复验命令

在仓库根目录使用已安装测试及解析依赖的 Python 环境。两个变量分别指向私有原始 ZIP 文件，文件摘要不一致会使测试失败。只配置一项时，另一项会显示跳过。两项均未配置时，CI 仍执行回环 HTML 和错误包拒绝测试。

```sh
export D140_HTML_REPLAY="$PRIVATE/Creeperman_parser_factory_recorded_tests.zip"
export D140_REVIEW_REPLAY="$PRIVATE/creeperman-retained-results-20261206.zip"
python -m pytest -q -rs tests/test_d140_retained_workload.py
python -m pytest -q tests/test_d140_worker_inspection.py tests/test_d140_outbox_volume.py \
  tests/test_d140_supply_recovery.py tests/test_d140_discovery.py \
  tests/test_d140_checkpoint.py tests/test_d140_replica.py tests/test_d140_intake_overlap.py
```

工作区 Python 3.12 能加载 D140 的 13 种原生格式，回环 TCP 可用。此处创建 Unix 域套接字返回 EPERM，需在原生 Linux 验证该 ACK 通道。原有 Archive95、Boardwatch、Consultants、期刊 OCR、观测站和目录快照六组私有测试各需独立材料。真实线上验收还需目标节点的部署版本、远程连接、只读状态与日志、全量 B/A 和授权采集窗口。命令不会打开生产服务，也不会把留存件当作新任务投递到生产。

## 定位空转和积压

```sh
python -m creeperman.d140 --config worker.json status
python -m creeperman.d140 --config frontier.json status
```

- Worker 的 `adapters.implicit_cdxj` 表明远程配置省略了能力列表。默认只申报 CDXJ。检查 `available` 和 `unavailable`，确认节点实际装有角色所需的解析器。已登记节点变更能力时同步核对受信发布记录。
- Frontier 的 `queue_by_worker` 纳入受信且有效的 Spot 登记。配置许可但近期心跳的适配器版本无法处理某任务时，归入 `adapter_unavailable`。多槽按有效期内的版本并集检查。缺少有效申报时，`ready` 仅表示通过配置和队列条件，实际领取还受内存、卷空间和服务预算限制。
- Worker 顶层计数沿用主槽口径。`pool.slots` 包括缩容后仍在清理的槽，`pool.used` 汇总文件和隔离区字节，`pool.reserved` 汇总 RUN 尚未花掉的输出额度。卷空闲量取自实际磁盘，不跨槽累加。副槽不可读或身份冲突时，`pool.complete=false`，汇总项返回 null。每个槽有独立的只读视图，跨槽采样时间可能略有差异。
- 多槽开工前共享同一进程的卷空间预留，已提交的压缩输出冲减预留。模拟两份各 1 MiB 的任务时，领取后仅余 1.5 MiB 只启动一份，第二份返回 `space_pressure`。外部进程仍可竞争空间，写前检查及失败重试继续生效。
- D112 配套收据和 Catalog 快照迟到时，最近一页缺失项会触发重新核验。Catalog 与 Pages 复用本地冷却截止时间，唤醒后重新检查许可。文件出现和时钟到期都只触发复核。
- 默认 WAL 下，备份在同一接收锁内固定 Inbox、Frontier 与 follow-up 的读视图，随后释放锁再复制。离线增量恢复仅移除与已恢复 evidence 内容相同的 incoming 副本。镜像恢复保留整块前缀，截去未写完的尾块后重查卷空间。登记失败且磁盘写不出错误文件时，接收线程继续重试已持久的报告。

## 单槽和多槽共用连接生命周期

Worker 进入一次调度后持有一个线程本地 SQLite 连接，退出时关闭。领取、文件状态和上报分别提交。测试在领取和上报 RPC 内通过另一条连接执行 `BEGIN IMMEDIATE`，确认调用期间没有持有写事务。连接出错时回滚并丢弃该句柄，后续恢复另开连接。外层显式会话继续可用。

本地隔离环境使用同一份 `scripts/benchmark_d140_pipeline.py`，在三个版本间轮换运行顺序，分别执行 12 次。输入为 16 页、每页 128 条的合成 CDXJ。36 次结果的输入及证据摘要一致，每次均解码和输出 2,048 条、使用两次本地模拟请求。下表的连接数另用独立的单槽单任务用例计数，仅统计 Outbox。

| 版本 | Worker 耗时中位数 | 一次调度打开连接数 |
| --- | ---: | ---: |
| 2073146 | 362.85 ms | 15 |
| 7565fc3，含开工前卷空间复核 | 342.05 ms | 16 |
| 共用连接生命周期 | 256.55 ms | 1 |

首次各 10 次的两版本对照中，前两项耗时中位数分别为 368.96 和 390.90 ms，次序与三版本对照相反。三版本轮换时，共用连接的版本在 12 轮中有 10 轮快于 2073146，12 轮均快于 7565fc3。耗时受本机调度和磁盘影响，结果限于单槽合成任务。多槽原来已经复用连接，线上吞吐和净新增需另行实测。
