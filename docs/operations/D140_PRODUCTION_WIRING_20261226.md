# D140 生产链路核查与升级

本次将改动接在 `feat/d140-elastic-20261220` 的 `9b24d66` 上。排查依据为该提交的 GitHub Actions 日志、隔离数据库和本机回环服务。生产发布版本、现场积压、吞吐和净 EED 仍需用现场数据核对。

## 先定位积压

在能读取实际 Frontier 和 Inbox 数据卷的主控机上，使用本分支的程序，将命令中的配置文件换成服务实际加载的 **consumer 角色配置**，其中须有 `controller` 段。配置名称可以自定义。

```sh
python -m creeperman.d140.cloud health --config controller.json
```

此命令只读查询已有数据库、状态文件和交付目录。它核对数据类型与消费者身份，跳过服务启动、建表、迁移、联网、领取和结算。成功时输出一行 `d140.health.v1` JSON。诊断时可比较相隔 60 秒的两份输出和部署提交号。仅共享成功输出，异常堆栈可能包含私有路径。

| 观察到的变化 | 检查位置与处理 |
| --- | --- |
| `scheduling.pending_files` 有积压，`frontier.ready` 持续为零 | 检查 Supply 服务、`quarantined_files` 和封存收据。隔离文件须向原保管方核实。已入队的 `ready_waiting` 还未到允许执行的时间。 |
| `ready` 很多，`leased` 始终为零 | 先查 `scheduling.workers.recent` 和 `window_s`，再看 `paused`、`memory_pressure`、`outbox_pressure`。核对 Spot 登记、版本、适配器、区域和资源余量。最近报过状态的节点仍可能处于排空期。 |
| `scheduling.providers_waiting` 偏高 | 这是全局占用或下一时刻限制尚未解除的提供方数。结合来源预算、节点限制和实际响应核查。保留 Retry-After 与历史成本。 |
| `frontier.expired` 或 `deferred_due` 持续增长 | 前者是到期仍标为 LEASED 的任务，后者已到重试时间。查 Frontier 写入、有效领取请求和续期。另看 `deferred_waiting` 与 `blocked`，分别表示尚未到期和已阻断。 |
| `deposits.bound=false` | 比较 Frontier 的 `direct.root` 与控制器的 `controller.deposits`，路径分别相对各自配置。目录不匹配时跳过清点。 |
| `deposits.ready.count` 持续增长 | 已交付的报告还在等 Frontier 登记。检查受影响节点的登记错误和原始报告。该节点须完成之前的成本登记才能再次领取。 |
| `deposits.registered.count` 增长 | 查看 `services.receiver`。已登记报告待接收，有损坏时只隔离检查对应目录，保留原件与回执。 |
| `inbox.awaiting_ack` 上升或 `ack_replay=true` 持续 | 数据已落盘，等待 ACK。检查 Frontier 唯一写者、证书绑定、本机 ACK 传输和数据库竞争。让接收端以原请求 ID 重放。 |
| `inbox.awaiting_review` 上升 | 已经 ACK。查 `services.writer` 的心跳、内存、磁盘与 `open_round`。中断轮次由原写者恢复，保留 WRITER 身份和累计 A。 |
| `services.feedback.awaiting_report` 持续存在 | 对照期刊未完成尝试及重派记录。已完成版次可独立进入反馈。未配置年度追证时仍可发布诊断与来源定价信息。 |

`ready` 只表示队列状态和时间条件满足。具体授予还要检查提供方、权限、适配器及预算。`recent` 最多覆盖最近 512 次尝试，`inflight` 只计算该任务当前持有且有效的未报尝试，`unreported_expired` 还包括已被替换的旧尝试。两类计数分别用于即时调度和历史诊断。

交付目录按报告计数，每层清点设有上限，每个入口最多访问 512 个目录项。遇到 `truncated` 时显示下界，`missing`、`invalid` 和 `unavailable` 需核实目录及访问权限。一个报告可能包含多包。Frontier 的 `pending` 与 Inbox 的 `awaiting_ack` 可能覆盖同一包，数据库和目录也分别取样。Inbox 的 `queue = awaiting_ack + awaiting_review`。

服务 `status` 中，`busy` 表示等待资源，`partial` 表示有错误且仍有进展，`error` 保留失败信号。接收、写入及看板的心跳满 180 秒标为 `stale`，反馈为 900 秒。`future` 提示时钟偏差，`missing` 与 `invalid` 表示没有可用心跳。检查相应服务是否已启用。接收端 `total` 和 `acked_total` 分别累计本次运行中完成目录移交的帧数和本地提交的 ACK 包数，进程重启后重新计数。

## 此次修复覆盖的边界

- **发现与派发**　同一轮中可继续尝试其他获准的提供方。已有付费请求先完成成本回报，各来源的实际冷却独立保留。单份清单在读入期间变化时撤回该文件本轮全部候选，其他清单继续。批准的 Spot 节点暂时排空或登记过期时，可保留尚未指定节点的来源描述，重新领取仍需有效登记。
- **磁盘与内存**　同一机器的新并发槽和清理旧 ACK 的主槽共用在途预算。内存按系统保留量、同一解析池仍需的最大预留和各活跃任务工作集核算。回传时只释放未用的输出预留，仍在盘上的包和续读原件继续占用空间。`outbox.hard` 约束每个槽自己的已用与预留量。已报告但尚未删除的包计入本槽实际用量，整卷可用空间由各槽共同观察，所有槽的总占用可能超过单槽硬上限。原 RPC 已达上限时省去可选等待字段，清理与续读请求立即处理。
- **回传与审核**　登记阶段和接收阶段均让正常报告继续前进。同节点还有未登记报告时，保留领取屏障。审核前核对本地 ACK、持久化收据及证据绑定。冷备仅在副本中一起移除待接收数据和对应的紧凑传输引用。
- **反馈**　未完成的尝试单独登记，每次轮转复查最多 256 项。按 Frontier 已提交的归属变化判断是否结束等待，跨越到期时刻提交的准时报告仍可补记。调度成本和正式结算分开记录。

## 切换及恢复

使用 wheel 安装时保留同一发行包的 `.dist-info/RECORD` 与 `share/creeperman`。本次用 Python 3.12 实测，`pip --target` 搬移资源后，安装记录仍可能指向临时前缀。新版直接核对清单声明，优先读取包旁的资源，避免因临时目录消失而导致启动失败。缺失声明或相邻资源不完整时，请重新安装同一份已审核构建。

1. 保留实际运行版本、配置、收据和已验证的冷备。沿用现有停领、排空及单写者切换流程。核对各节点发布摘要和已批准的适配器。接收、审核主进程和进程池使用同一构建。
2. 保持 Frontier、Outbox、Inbox、交付目录、审核目录、B 和累计 A 的原有绑定。正常启动时 Frontier 增加可空列 `attempts.parser_reserve`，记录新租约对应的共享解析池预留量。旧租约仅在有效期间按节点最近一次预留回退。Inbox 增加 `deposit_scan`，期刊投影缓存增加 `series_waiting`。保留原请求和游标，等待节点重新报送可用资源。
3. 确认一次真实报告从登记、接收、ACK 到清理都能向前推进。检查同一批次的审核和结算收据。历史已拒绝的来源和升级前已越过的历史成本需要单独核查，升级不会自动重发或重算。
4. 如需回退，先排空服务并保留最新账本、收据及未完成请求，再按原版本核对兼容性。旧期刊投影不处理等待表，回退后需核对反馈覆盖范围。禁止用旧备份覆盖较新的累计 A。

## 离线验证

在独立目录运行 [D140 运行手册](D140_RUNBOOK.md) 中的合成演练。本次演练有 4 包完成 ACK 和清理，冷备恢复成功。两条合成差集仅用于核对重放，生产贡献为零。

原分支的 [Linux CI](https://github.com/Qesire/Creeperman/actions/runs/51933879951) 在 TLS 客户端拒绝固定证书后断开，以及SQLite 指令预算检查中断期刊重算时失败。修复仅处理读取请求首行时的断连，证书、令牌与 ACK 持久化校验继续执行。

期刊汇总有两个独立问题。

- 原测试使用 12,000 条指令的回调周期。SQLite 3.51.2 复用建表后首次重算的缓存语句时，本轮仅执行 450 条指令也能触发一次回调。测试改为逐条累计本轮开销，重试、触发器与两个统计窗口合计仍须少于 12,000 条指令。在 SQLite 3.45.0、3.51.1、3.51.2、3.51.3、3.53.1 和 3.55.0 上，这一阶段实测 1,938 至 1,961 条。
- 陈旧的索引统计会使旧版 SQLite 按任务等值查询时仍扫描整个索引。期刊汇总改用同一任务键作为索引范围的两个端点。在本地 SQLite 3.55.0 上人为构造陈旧统计信息，对 16,000 个版次中最早一个追加重试，单次汇总的虚拟机指令从 272,381 降至 407。这一实验刻画特定查询计划的风险，线上数据库的统计分布仍未知。

旧 D139 校验器绑定历史 Hub 发布字节。`9b24d66` 更新了 Windows 进程跟踪，直接用当前目录核验旧版会报告 `node_supervisor.py` 摘要不符。以下命令在独立工作树验证原发布，再确认当前引入的全套 `scripts/d139` 字节相同。需要本地已有该历史提交和一个未占用的工作树目录。

```sh
git worktree add --detach work/d139-reference f6fd20784e3adf3bd469507e64550204d7b5fbd9
python work/d139-reference/scripts/d139/verify.py
git diff --exit-code f6fd20784e3adf3bd469507e64550204d7b5fbd9 -- scripts/d139
python -B -m pytest -q scripts/d139/autosupply61 tests/test_d140_periodical.py
```
