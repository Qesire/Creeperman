# 用 Tailscale 接入间歇在线的 Worker

此入口分派**已经保存在 Hub 的光盘目录和可读成员的解析任务**。目录 URL 的下载、robots、限速与重试沿用 Hub 上唯一常驻的 `optical_watch`，各 Worker 主动领取待解析的原件。Hub 把解析结果和新发现的子任务提交到原有的 `optical-frontier.sqlite`。Worker 彼此无需可达，各自使用本机状态目录。CDXJ 分片可在原件所在盘与完整冻结基线做差，剩余原行通过同一个 HTTPS 端口投递。[本地节点与光盘消费者](LOCAL_NODE_DEPLOYMENT.md) · [每盘基线及收包流程](DISK_LOCAL_BASELINE.md)

## 启动中心与 Worker

在 Hub 和 Worker 上安装同一版本的项目，在仓库根目录运行 `python -m pip install -e ".[source]"`。示例以 `work/node/optical-frontier.sqlite` 表示 Hub 已使用的光盘队列。接入已有节点时，用 `node.json` 的 `state` 目录找到**现有数据库的实际路径**。所有下面的路径均相对于执行命令的机器。

1. 保留现有 `optical.json` 的 `roots`、`inputs`、请求预算和间隔。缺省的混合模式在中心立即解析小于 64 KiB 的原件。已初始化远端租约的大件积压给 Worker 默认 4 秒领取，超时后中心也参与处理。未初始化远端租约时，大件同样可在本地立即开始。显式 `local` 让中心立即参与，`remote` 将普通解析交给 Worker。[元爬虫与流式消费](STREAMING_DEPLOYMENT.md)
2. 由既有的 Windows `local-node.ps1 -Action Start` 管理光盘消费者；独立部署时，在 Hub 上使用下面的 `follow` 入口。每个上游来源始终单点执行 HTTP 获取。再在同一台 Hub 上启动 `optical_hub`，两进程使用相同的本地数据库位置。
3. 在 Hub 的私有目录放置高熵随机令牌文件，将同一令牌交给获准 Worker。令牌至少 32 个可打印的非空白 ASCII 字符，可用 `secrets.token_urlsafe(32)` 生成。Hub 与 Worker 也可从进程环境 `CREEPERMAN_WORKER_TOKEN` 读取。示例使用文件以免命令行和日志带入密钥。每台设备使用稳定、唯一的 `--worker-id`，以及本机专用的 `--state` 目录。共享令牌将这些 Worker 放在同一个信任组中；设备撤权时同时移除网络授权并轮换共享令牌。

```sh
# Hub，已有受管消费者时仅启动第二条命令。两个服务在各自的终端或服务单元运行。
python -m creeperman.optical_watch --db work/node/optical-frontier.sqlite follow --config work/optical/optical.json
python -m creeperman.optical_hub --db work/node/optical-frontier.sqlite --config work/optical/optical.json --port 8787 --token-file work/private/worker.token
```

发布下节的 HTTPS 入口后，在第二台机器的项目目录运行以下一行。把示例域名替换为 Serve 返回的完整地址；令牌文件位于这台机器的私有目录。Linux 与 Windows 均可使用同一组 Python 参数。

```sh
python -m creeperman.optical_worker --hub https://hub.example-tailnet.ts.net --worker-id desk-b --state work/desk-b --token-file work/private/worker.token
```

休眠或掉线后可用同一命令、同一状态目录恢复。`hybrid` 会在远端离线后自动接续，也可把中心消费者的 `parse_mode` 调回 `local` 让它立即参与。Windows 节点保存配置后再次执行 `local-node.ps1 -Action Start` 可替换受管消费者；独立运行的前台 `follow` 则在正常停止后用原配置路径和原数据库重启。中心会避开仍有效的远端租约。

## 发布 Hub 服务

在管理控制台给 Hub 分配 `tag:creeperman-hub`，给计算节点分配 `tag:creeperman-worker`。下面是可合入现有 tailnet 策略的片段。`tests` 检查 Worker 可以访问 Hub 的 HTTPS 入口，同时验证 Worker 之间的 443 和 Hub 的本机 Temporal 端口仍受限制。既有宽泛 grant/ACL 与新 grant 会叠加；若测试失败，收窄相交的既有授权并保留当前网络所需的其他规则。[Grants 语法](https://tailscale.com/docs/reference/syntax/grants) · [策略测试](https://tailscale.com/docs/reference/syntax/policy-file#tests)

```json
{
  "tagOwners": {
    "tag:creeperman-hub": ["autogroup:admin"],
    "tag:creeperman-worker": ["autogroup:admin"]
  },
  "grants": [
    {"src": ["tag:creeperman-worker"], "dst": ["tag:creeperman-hub"], "ip": ["tcp:443"]}
  ],
  "tests": [
    {"src": "tag:creeperman-worker", "proto": "tcp", "accept": ["tag:creeperman-hub:443"],
     "deny": ["tag:creeperman-hub:17333", "tag:creeperman-worker:443"]}
  ]
}
```

在 Hub 上启用 tailnet 的 HTTPS 证书。将本地 HTTP 服务绑定回环，运行 `tailscale serve --bg --https=443 http://127.0.0.1:8787` 转发给上节启动的 Hub。运行 `tailscale serve status`，在每台 Worker 上使用它显示的完整 `https://机器名.网络名.ts.net` 地址。Serve 在重启后会恢复配置，Hub 进程本身仍需由宿主机启动。这个入口只对获准的 tailnet 设备开放。[Tailscale Serve](https://tailscale.com/docs/features/tailscale-serve) · [Serve 命令与持久化](https://tailscale.com/docs/reference/tailscale-cli/serve)

Windows 无人值守机器在 Tailscale 托盘的 **Preferences → Run unattended** 打开退出登录后联网，再为 Hub 或 Worker 进程设置独立的启动任务。Linux 的 `tailscaled` 默认是系统守护进程，使用运行服务的账户固定工作目录和本地状态目录。笔记本待机后，其他在线节点应能继续领取剩余任务。[Windows 无人值守模式](https://tailscale.com/docs/how-to/run-unattended)

## 已保管的通用发现分片与 Temporal

可独立执行的 `discover` 作业（例如已有原件的离线发现批次）走通用 `BatchWorkflow`。在不同机器上安装 `.[worker]`，Worker 连接同一已获准的 Temporal endpoint、namespace、`creeperman-compute` 队列和私有 S3 对象前缀。作业信封走 Temporal，输入和结果对象按引用从 S3 读取或写入。前面的 HTTPS Serve 仅发布光盘 Hub；这条通路需要单独配置 Temporal 和对象库的可达性与认证。CDXJ 本地节点的 `run-directory` 仍依赖本机对象库。[Temporal/S3 部署参数](HANDOFF_LOCAL_AGENT.md#3-有限在线执行先本地再真实多地) · [本地 CDXJ 路径](LOCAL_NODE_DEPLOYMENT.md)

```sh
# 在每个计算 Worker 上，换成实际的地址、namespace 和对象库。
creeperman worker --role compute --queue creeperman-compute --concurrency 2 --address ENDPOINT --namespace NAMESPACE --store s3://BUCKET/creeperman
# 在调度端，用实际生成的 discover 作业清单和新的回执文件名。
creeperman dispatch --plans work/discovery.jsonl --limit-jobs 100 --max-inflight 4 --address ENDPOINT --namespace NAMESPACE --out work/receipts-001.jsonl
```

`--max-inflight` 限制当前 dispatch 等待结果的工作流数，上限 16。任一工作流完成后立即按 `workflow_id` 写入并刷新该行回执，随后在空出的槽位继续派发。阻塞一个任务只占用一个槽位。所有槽位都在等离线队列时，新计划仍会等待。离线计算活动最多尝试三次；活动从入队到最终结束的超时为四小时，每个工作流的执行时限为五小时。相同 ID 可在重跑时附着，使用新的回执路径，按 manifest 引用收集结果。`ia`、`arquivo` 各自由单独的采集者管理，该角色的活动并发固定为 1，在线活动的单次尝试和显式授权沿用原规则。[工作流时限](../src/creeperman/workflow.py) · [派发与收集](HANDOFF_LOCAL_AGENT.md)

## 验证实际吞吐

先在 `remote` 模式用已保存目录做离线验收：把 `daily_budget` 暂设为 0，追加一个有子目录的真实清单。先只启动 Worker A，随后让 A 在领取后离线，再启动 B。观察 Hub 的带令牌 `GET /v1/status` 及 `python -m creeperman.optical_watch --db work/node/optical-frontier.sqlite status`。比较最终目录、成员、子任务和原件摘要，并记录租约过期至 B 接手的时间。恢复原有网络预算后，再验证新目录的真实下载。

把同一份冻结工作负载分别交给一台、两台 Worker。以 Hub 确认的唯一输入和完整结果为计数单位，固定上游请求预算、原件和基线版本。分别记录首次读盘、热缓存、真实跨机传输，另列每台节点的在线秒数。并行效率取 `双机每秒完成量 / 两台单独运行时每秒完成量之和`，分母应来自同一输入和相同缓存条件。

| 验收场景 | 现场观察 |
|---|---|
| Worker A 在一个任务中途休眠，B 保持在线 | 记录 B 首次接手时间、重复计算时间、唯一完成数，A 恢复后核对结果 |
| Hub 在确认后重启，Worker 在发送时断网 | 使用相同状态目录重启，比较最终任务数、结果摘要和重复上传字节 |
| 多台机器处理同一来源 | 按来源汇总物理请求、429 和重试等待，并核对中心账本总量 |
| CPU 与网络孰先饱和 | 分开记录队列等待、磁盘读入、解析、上行、中心持久确认耗时与双向字节 |

调参时先固定 `--slots 1` 测单节点，再逐台增加 Worker，对照 `--slots 2`；每次改变一个参数。若小清单用在往返上的时间高于解析时间，比较较大的 `--batch` 与中心本地解析。用 `--max-bytes` 限制每批分派的字节，观察慢节点持有任务的时间及掉线后的重复传输。若每秒仅下载一份新清单且 Hub 能即时解析，增加 Worker 只能消化旧积压。每秒 500 条应在同一组原件上按中心已确认输出行数和端到端墙钟计量，另列目录数/秒与 MiB/秒。

在 Worker 上运行 `tailscale ping <Hub机器名>`，随后用 `tailscale status` 记录测量期间是 `direct`、`peer-relay` 还是 `relay`。连接可能起初走中继，随后转为直连。长期走中继且上行耗时占比高时，在两端运行 `tailscale netcheck` 核查 UDP 和 NAT 条件，再比较直连与中继的实得吞吐。公共提供者的限流和磁盘解析速度分别测量。[连接类型](https://tailscale.com/docs/reference/connection-types) · [吞吐诊断](https://tailscale.com/docs/reference/troubleshooting/poor-performance-tailnet)

## 按原件大小分配计算

三轮测试分别使用同一批已保存在中心的合成原件。表中单位为中心已确认的原件数/秒，取中位数。HTTP 各列走 Linux 回环连接，每个 Worker 是独立进程，各使用一个解析槽。每轮比较七张业务表的行数和内容摘要，包括出处、待办子目录和已解析成员。[机器回执与复现命令](../audit/optical_fleet_benchmark_20261202.json)

| 输入和待完成工作 | 中心直接处理 | 1 个 HTTP Worker | 2 个 | 4 个 |
|---|---:|---:|---:|---:|
| 384 份短目录、HTML 和 Guide，提取 2,048 条带位置引用 | 802.1 | 450.7 | 515.7 | 552.2 |
| 64 份目录、128 份约 192 KiB 的 HTML/Guide 正文，提取 1,024 条引用 | 111.1 | 76.2 | 120.0 | 182.5 |

短清单在中心直接展开更快。长正文的 CPU 解析耗时较高，4 个解析进程在这次测试中达到中心单进程的 1.64 倍。长正文测试中，4 个 Worker 合计从中心接收约 4.54 MB 的 HTTP 实体。中心单进程中位耗时约 1.73 秒，因此仅发送这批字节就需要超过 21 Mbit/s 的有效上行才有机会缩短墙钟时间，往返延迟和提交还要另外计时。

对短清单和长正文混杂的队列，可以在同一份光盘配置中加入下列字段，同时把这份配置传给光盘消费者和 `optical_hub --config`。二者在启动时读取配置，调整阈值后用原数据库重启两个服务。例中的 64 KiB 用来区分上表两种输入；现场取值应由本机与真实 tailnet 的配对测试确定。大于等于阈值的原件可以被 Worker 领取，小于阈值的原件由 Hub 立即处理。超过宽限期仍积压的大原件也能由 Hub 接手。默认阈值为 65,536 字节。

```json
{"parse_mode":"hybrid","parse_grace_seconds":4,"remote_min_bytes":65536}
```

工作站按完成顺序上报；有空余槽位和字节额度时，可以在慢件完成前追加领取。每次至多 32 份、8 MiB，慢节点会根据耗时下调下一批数量。Hub 使用自己的时钟决定到期时间，默认租约 120 秒，健康的慢解析会续租。Worker 失联后同一原件可能再次计算，Hub 仅发布当前租约对应的结果。领取回包丢失时以同一领取编号重试，提交回包丢失时由本地持久队列重送。重连后较大的待确认批次先按任务及结果摘要查询回执，只上传仍待提交的部分。

## 减少光盘原件的中心上行

默认 Worker 使用 `--body-mode auto --codec auto`。没有本地原件索引时随领取回包接收正文；已登记本地原件时先领清单；一批完全没有本地命中时直接传输四批再试。Hub 能用一份原始字节表示批内多个同摘要成员，各成员仍按自己的 URL 和位置解析。Worker 持久缓存默认 64 MiB，最近见过的摘要提示可帮助中心分派。提示碰撞、文件移动、缓存淘汰都可用当前租约按完整 SHA-256 补取；旧节点继续使用原有传输格式。

若这块盘**已有光盘目录或成员原件**，先原位索引对应目录，再用同一状态目录启动 Worker。以下两行可在 Windows 或 Linux 项目目录运行，替换原件目录、Worker 身份及 Hub 地址即可。索引只登记磁盘上的文件，批包清单到达时再次校验文件长度与摘要；缺少的原件合批补取。完整年度基线走单独的 CDXJ 入口。[每盘基线部署](DISK_LOCAL_BASELINE.md)

```sh
python -m creeperman.optical_cache --state work/desk-b index local-optical-originals
python -m creeperman.optical_worker --hub https://hub.example-tailnet.ts.net --worker-id desk-b --state work/desk-b --token-file work/private/worker.token
```

确实受 Hub 上行带宽限制时，双方可安装 `python -m pip install -e ".[source,transfer]"` 并在 Worker 增加 `--codec zstd-dense`。自动编码起初使用 gzip。对足够大的响应测得正文读速低于 2.5 MiB/s 时，具备 zstd 的双方可改用高压缩级；缺少可选库时使用标准库 gzip。历史四进程的同一批 192 份冷原件上，旧协议、gzip、zstd-dense 的 Hub 出向 HTTP 字节分别为 4,548,268、2,522,412、2,166,557 B；反向分别为 35,470、42,065、42,526 B。同批旧协议约需 21 Mbit/s 才能在中心本地处理的 1.73 秒内发完数据，新协议对应约 11.7 和 10.0 Mbit/s。这个换算仅用于估计上传预算。

另一次对照中，两台 Worker 各自已持有互不重叠的一半原件，使用清单模式后，中心出向从 1,523,856 B 降到 41,180 B。完整原件均已在同一 Worker 时，只需 14,250 B 控制流量。两组均核对了目录、成员、子任务和引用位置等七张表。测量含双向 HTTP/1.1 头和实体，使用本机回环；TLS、Tailscale 封装、外网往返和预先复制原件的成本需在现场单列。[51 次实测与复现命令](../audit/optical_uplink_benchmark_20261202.json)
