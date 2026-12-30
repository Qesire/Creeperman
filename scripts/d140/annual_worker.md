# D141 年度验证与 Windows Worker

## 检查年度验证

在控制目录运行 `python -B scripts/d140/annual_status.py --state state`。也可只将该文件装入现有主控环境，调用 `report("state")`。默认只依赖 Python 标准库。程序只读打开 `annual/followup.sqlite` 与 `annual/annual.sqlite`，核对数据种类、账本身份与查询范围。存在发布指针时还会核对 `consumer/authority/ledger.sqlite` 中对应的修订与摘要。默认输出仅含聚合。受控诊断可向 `emit` 传递回调以核查主机年、原件定位、物理预留、各页结果、原始摘要、下次到期和结算回执。逐键记录应留在私有环境中。

首次取样可追加 `--save-unreserved 私有新文件`，独占写入当前加权非显式等待队列中没有预留的目标。以后以 `--cohort 同一文件` 跟踪同一批主机年，即使其权重改变、转为显式或已经结算。丢失或身份变更的目标单列。不能用新样本代替先前未保存名单的历史统计。需要核实未完成分页中已有的阳性时，可在已有年审包的环境追加 `--replay-partial`，只在本地验证保留页的查询、摘要和原始记录。单页命中不改变分页终态或结算。

| 字段 | 解释 |
|---|---|
| `counts.targets` | 取数时 `explicit=0 AND priority>=8` 的全部主机年，含终态。新证据和优先级撤销会改变这个集合。 |
| `scheduler_attempted` | 目标表 `attempts>0`。一次调度可对应多页请求，等待下个服务时钟也可能尚未增加尝试次数。 |
| `with_reservation`、`with_reported_charge`、`with_cdx_hop` | 分别有预留、已核销非零请求、有明确 CDX 请求记录的目标数。旧版没有 hops 的记录单列。 |
| `pending`、`retry_reason`、`pending_last_request` | 按队列首验或重试和到期时间拆分，另列重试原因、最近查询类型及响应。到期后仍受全局服务时钟、真实资源及在途限制约束。 |
| `first_reservation_s`、`pending_without_reservation_s`、`due_retry_wait_s` | 从进入队列到首次预留、未获预留的等待时长、到期重试的超期时长，单位为秒。 |
| `progress`、`first_cdx_reservation_s` | 无预留、仅预留、核销后未确认 CDX、仅页数、已有数据页、完整阴阳性分别统计。等待时长取第一条确认含 CDX 请求的预留时间，实际发送时间可能更晚。 |
| `first_publication`、`annual_first_weight` | 按发布修订追溯首次入账。仅在结算回执、来源、原始网络请求及成本、响应摘要和首批证据相符时累计年度首账权重。其他渠道先入账、未经关联和历史存量分开列出。不能据此认定加权促成首账或当前可以导出。 |

### 首验、重试与新证据

- `annual_service.Service` 使用 `annual_fair.ready`，排除在途任务后，每四个实际提供的位置为非显式加权目标保留一个。连续三个保留位依次优先选高权重首查、最老首查、最早到期重试。两类任务可互借闲位。时钟、预算、退避、可复用响应和原件复验沿用原链。首次启动会建立最老首查与到期重试部分索引。
- 每次预留前检查同主机、同年份、当前审版的期刊原件和直审日志。最近 180 秒内有计时器心跳时，明确网址或该键的待批请求可以先处理 120 秒。相同标识在等待服务时钟或重启后不能重复延长。直审不活跃或未证明时仍可补证。年审角色按已发布修订核对覆盖，保留旧空结果和成本，不重开完整阴性查询。
- `annual_queue.Queue.project` 接收新版本的审核回执。对已修复且仍是当前版本的单个挂起回执，年度计划角色可调用 `queue.project(frozen, replay_held=(batch, version))`。它重读收据、校验原件、检查冻结基线和累计集合，成功后解除对应挂起。再次调用空转。旧查询的终态、到期时间与已付成本仍按具体原因处理。单纯多一次重复投影不会重开完整空结果。
- 对有审核缺口的原件，主机发现按原件和主机合并。若基线覆盖或版次筛选使某项没有年度任务，`trust_events` 临时保存一个原始定位。可信池持久化后才按同一批次、版本、序号和内容确认。挂起重放也走该通道。即使两个游标都已越过原序号，仍按原件实际采集时段核验。中途退出后可幂等重读。无年度目标的观察只能佐证主机，不会创建网络任务。
- `corroboration.Pool.tick` 在主控上分批核对 `frontier/frontier.sqlite` 的原始任务、批次与物理尝试。每轮最多核对 256 个历史或新增文献。发行系列或来源主机用于判别重复来源。两份独立原件的尝试发放至报告时段须严格分离，报告时间仅作上界。缺少证明的材料仍保留。主机可信度只影响优先级。只有有年度语境的主机年才能获得年度加权，直接结算仍须独立网站年度证据。旧池升级期间按 `windows_checked`、`windows_verified`、`settled` 和 `priority` 观察复核与撤销进度。

### 角色兼容范围

年度计划角色的 `annual_queue.py` 和 `corroboration.py` 需要成对安装。它们沿用原队列、可信池与游标，以附加表接收缺失的主机线索及已修复收据。旧池仅能从已有文献回填可复核时段，历史上已被完全滤除且未保留的观察仍需重放对应的原始审核材料。首次升级期间，同一来源的历史线索可能撤销加权。比较首验进度时须保留升级前队列口径，避免把分母缩小计作已尝试。

年度审核角色保留其原有 `annual_queue.py` 与 `annual_frame.py`。旧版 frame 使用 `scan`，缺少计划角色所需的 `_project` 与 `per_line`，因而不能单独替换其 queue。两个角色共享的目标表、来源定位和响应重放格式不变。核对实际入口时，先比较模块摘要，再逐项检查来源重放、任务选择、回执验证与写账。此变更不会启动额外写账者。

## 已迁移的 Windows Worker

使用现役环境与已批准的当前 wheel，将当前安装目录置于 `PYTHONPATH` 首位。参数路径均使用绝对路径。从现有激活、授权与迁移记录取值，保留 `journal-transfer.json`、混合配置、原 Worker 配置和原有状态。

```powershell
$workerOptions = @(
    '--config', $mixedConfig, '--original', $originalWorkerConfig,
    '--wheel', $currentWheel, '--staged', $currentLocalStagingReceipt,
    '--release', $activeWheelSha256, '--authority', $baselineAuthority,
    '--config-sha256', $approvedMixedConfigSha256, '--token-sha256', $approvedTokenSha256
)
& $python -B $launcher check @workerOptions
```

`$launcher` 是本目录的 `windows_mixed.py`。检查模式核对配置、已迁移状态、当前包及适配器，不领取任务。实际升级应由主部署流程在旧进程结束后以 `run` 取代 `check`，核对单实例、主控登记、实际领取、回执和恢复。启动时仍尊重已有的 PAUSE 与当前版本 STOP 标志。禁止为验证重启复制或清空旧日志和任务状态。

心跳文件及其日志出现 Windows 5、32 或 33 错误时，在短暂重试后向标准错误流告警。后续成功心跳会携带 `heartbeat_conflicts`。正式观察任务的 deposits 使用独立的不可覆盖写入，任何失败继续向调用方报告。离线故障回归见 `tests/test_d140_windows_mixed.py`。


## 期刊回执版本和年版精度

目录日期、具体期刊和网站的原文位置各自保留。只有年或年月时不补日。发送新版描述前，先确认所有要消费这些描述的角色都支持该精度。V4 期刊任务保留网站栏标签和定位，V3 的旧任务继续按旧解释重放。二者都走同一个审核与写账入口。

核对 `native.versions(["periodical"])` 中新旧指纹、已有任务的 `parser_version` 和实际运行包。先验证接收、回放、审核、写账和 Worker 对新旧回执的读取，再允许调度端签发新版。早期单函数读取修复只支持已查明的 V3 旧包组合，不能代替完整 V4 读取器。旧回执和已付任务保留原身份，不因发布新版而重新下载。

[本地重放测试](../../tests/test_periodical_v4_replay.py)从原件字节独立核对新旧次序和位置，历史样例比对旧包摘要。[直接结算原则](../../docs/operations/D141-growth-20261229/direct.md)及[部署时间表](../../docs/operations/D141-growth-20261229/README.md)分别列出判定口径和实测状态。
