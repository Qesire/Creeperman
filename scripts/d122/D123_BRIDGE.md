# D123：将通知桥接放到 SY2，并批量减少 Hub 往返

## 已实现的行为

`host.py` 采用 Linux `flock` / Windows `msvcrt` 单例锁，支持 SIGTERM、SIGINT 和原有
pause 文件。Linux 只需要 boto3/botocore，Windows 登录流程继续使用 AWS CRT。
运行状态和旋转日志可通过 `CREEPERMAN_BRIDGE_RUN_DIR` 放到独立目录；相同状态最多
每 30 秒刷新一次状态文件，状态变化会及时写入。

`bridge.consume()` 每次长轮询最多取得 10 条通知。多条通知使用 `verify_many`：
同一条 SQL 按每条消息的 job、recovery_id、generation、worker、下一次时间和当前
Hub 开关验证。可交接项一起写入原有 `source-worker/d122-inbox`。每个文件均
flush/fsync、原子改名，最后同步目录，再返回有序的指纹确认；此后才删除 SQS 消息。
单条消息仍走原来的接口。

局部失败保留恢复路径：

- 批次中途写入失败时，整批 SQS 消息保持未确认，已写入文件可按相同指纹重放。
- SQS 批量删除部分失败时，未删除项再次投递，沿用同一 inbox 身份。
- 畸形消息保留给既有诊断队列；同批健康消息可以完成交接，避免被连带耗尽接收次数。
- `wait` / `unknown` 保留消息，`superseded` 可删除；长轮询后再次读取 AWS 控制开关。

接收时将消息可见性设为 240 秒，为 Hub 与 worker 的远端调用留出时间。进程中断或
异常延迟仍可能产生重复投递，持久化身份和重放规则继续生效。此参数只影响 SQS 消息，
不改变 Hub 的业务租约或检查并发。

SDK 默认凭据链支持 EC2 实例角色自动取得和更新临时凭据。SY2 的桥接进程因此可使用
实例角色独立运行。实例角色配置是否已存在，需要在部署账户中核实。参见
[Boto3 凭据链](https://docs.aws.amazon.com/boto3/latest/guide/credentials.html) 和
[EC2 应用角色](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_use_switch-role-ec2.html)。

## 预期减负与测量口径

以下是代码路径和隔离回归证明的调用数量，条件为一次实际收到 10 条、都可交接的通知。
SQS 不保证每次填满批次，生产收益应按实际批次大小统计。

| 项目 | 原路径 | 新路径 |
|---|---:|---:|
| Azure 远端 Python / SQLite 连接 | 10 | 1 |
| Azure mode + 身份核验 SQL | 20 | 2 |
| 工作机交接 Python 进程 | 10 | 1 |
| 工作机 inbox 目录 fsync | 20 | 2 |
| 消息删除 API | 10 | 1 |
| 消息内容文件 fsync | 10 | 10 |

Linux 配置私有 SSH control 目录后，OpenSSH 连接可复用 60 秒，保留已有别名、密钥和
`StrictHostKeyChecking=yes`。显式指定本机为 SY2 时，SY2 自己的 inbox 写入在原 worker
edge 目录执行，省去一次 SSH 到自身。其他节点仍走现有管理 SSH。

这一步减少通知附带的 Hub 开销。检查租约占槽、原件读取、证据审核及净 EED 仍由各自
业务收据评估。批量通知交接数量不能当作完成任务数量。

## 配置现有 SY2

发布使用独立 release 目录。服务模板约定：

- `/opt/creeperman-bridge/release` 指向本次仓库 release。
- `/opt/creeperman-bridge/venv` 是仅桥接使用的 Python 环境，安装 `boto3>=1.36,<2`。
- 服务账户使用当前 SY2 worker 账户，以便访问原有 inbox、SSH 配置及已核验主机密钥。
- `/etc/creeperman/bridge.env` 保存配置；`/var/lib/creeperman-bridge` 保存运行状态；
  `/run/creeperman-bridge/ssh` 保存本机私有连接控制 socket。

在安装的 `bridge.service` 中将 `User` / `Group` 替换成实际 worker 账户；原模板中的
`creeperman` 是安装占位账户。环境文件沿用现用 D122 的表名，填写 SY2 edge 的实际目录：

```ini
CREEPERMAN_TABLE=YOUR_EXISTING_D122_TABLE
CREEPERMAN_BRIDGE_LOCAL_NODE=sy2
CREEPERMAN_BRIDGE_LOCAL_EDGE=/ABSOLUTE/PATH/TO/SY2/EDGE
AWS_DEFAULT_REGION=ap-southeast-2
```

角色方式通过 SDK 凭据链读取实例 profile。服务环境应移除旧会话的 `AWS_PROFILE`、
`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`、`AWS_SESSION_TOKEN`，使实例角色成为
实际使用的凭据来源。凭据不进入仓库或环境模板。已有其他服务权限继续由原实例角色管理。

以下命令只生成一份可审查的策略 JSON，不访问 AWS：

```sh
CREEPERMAN_TABLE=YOUR_EXISTING_D122_TABLE python scripts/d122/manage.py bridge-policy \
  --account-id YOUR_12_DIGIT_ACCOUNT_ID > bridge-policy.json
```

将策略添加到当前实例角色。策略只覆盖现有 D122 stack 的 DescribeStacks、
现用表内 `d122#` 项的必要读写，以及三条工作队列的收发和删除。此服务不需要创建资源、
IAM 管理、Lambda 调用、Scheduler 管理或表容量变更权限。批量删除使用 `sqs:DeleteMessage`
权限，参见 [SQS 权限参考](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-api-permissions-reference.html)。

`manage.py inspect` 属于管理命令，另外需要 `dynamodb:DescribeTable`；最小运行角色不包含
这项诊断权限。角色策略生成命令没有此依赖。

## 切换顺序

1. 在 SY2 准备 release、桥接 venv、服务账户配置、实例角色和现有三个远端的 SSH 别名。
   以服务账户、相同环境运行 `python scripts/d122/host.py check`，核对凭据和本机 edge。
   `check` 不消费通知、不申请业务租约。
2. Windows 原桥接执行 `control.ps1 pause`，等待它报告 `stopped`，再启动 SY2 服务。
   此处只换桥接所有者；Hub 原有本地 due 路径继续工作，SQS 消息和 inbox 均保留。
3. 将服务模板装到 `/etc/systemd/system/creeperman-bridge.service`，执行
   `systemctl daemon-reload` 和 `systemctl enable --now creeperman-bridge.service`。
   保持原有 AWS control mode，先确认服务日志已运行、投影和交接持续前进。
4. 验收 `/var/lib/creeperman-bridge/status.json`、`bridge.log`、SQS 最老消息年龄和三机
   worker inbox → 后继租约回执。检查 `systemctl show` 的 MemoryCurrent、CPUUsageNSec、
   IOReadBytes / IOWriteBytes；这些才是本轮节点运行开销的实测。
5. 在 Windows 桥接保持停止时核对后续通知和租约继续产生，确认已解除本机在线依赖。
   本次仓库回归未执行上述生产验证。

同时运行两个桥接所有者会产生额外的幂等重试和重复工作。单例锁负责同一机器；跨机切换
通过先停止旧所有者再启动新所有者完成。

### 无 GSI 时维护轮转名单

DynamoDB 投影成功与进入分钟轮转名单是两个步骤。当前 checker 只读取控制项指定的
分片；新加入的 future-DEFERRED 项即使已投影，也要进入新分片，才能在到期后由
Lambda 唤醒。原 Hub 本地 due 路径持续覆盖尚未入名单的任务。

迁移时以及每一批新增恢复对象入队后，在管理端执行：

```sh
python scripts/d122/manage.py refresh-cohort
```

此命令适用于 observe / live，读取 Hub 当前 READY、DEFERRED、LEASED 身份，按 20 项
写入分片，然后条件更新 edition/shards。它保留 mode、pilots 和 index；并发控制变更会
使更新失败，重新核对现行控制项后再执行。pilot 模式继续采用原有显式 pilot 选择入口。
不扫描 DynamoDB 全表，不创建 GSI。迁移时可在旧桥接排空后、新桥接启动前刷新，减少
管理写入与日常投影竞争。持续新增 recovery 的部署应将刷新纳入现有运维节奏；本次没有
增加周期性 Hub 全队列扫描。

## AWS 预算

本改动保留每行投影 0.4 秒节奏、条件 revision、通知 180 秒保留窗口、分钟 checker、
现有 5 RCU / 5 WCU 和无 GSI 布局。批量路径不增加 DynamoDB 写入速率，不创建新资源。
在其他生产者同时写入时仍应观察 throttled requests、consumed capacity 和费用；保留节奏
不等于已验证整个账户绝对免费。满批消费减少控制项读取次数，具体改善随队列批次大小变化。

## 回退

执行 `systemctl stop creeperman-bridge.service`，等待进程排空并退出后，恢复原 Windows
release 的桥接。原有任务身份、inbox 单文件格式、DynamoDB 项和 D122 outbox 均兼容。
保留队列消息、工作机 journal/checkpoint 和服务状态记录，回退无需恢复旧数据库快照。

需要暂停整个云通知通道时，使用管理端原有 `manage.py stop-watch`：它先将控制项置 off，
再禁用 Scheduler。已开始的 Lambda 仍读取同一控制开关。单独停止 SY2 bridge 只停止该
进程，并不禁用 Lambda 侧的通知检查。

## 回归

```sh
python -m pytest scripts/d122/test_w5.py scripts/d122/test_d123_bridge.py
```

覆盖旧 D122 投影/保留/收据逻辑，新增满批调用数、每条当前 generation 校验、部分交接失败、
部分删除失败、毒消息隔离、长轮询期间关闭、批量 fsync / 重放、Linux 单例 / SIGTERM、
本机交接和私有 SSH 复用。测试使用构造的通知和数据库，不访问生产或 AWS。
