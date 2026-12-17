# D123 减轻 Hub 压力与调整职责：执行入口

日期：2026-12-18（北京时间）。本变更增加两个独立只读工具和下一次操作的判定规则。它们可以直接放入 D122 的现有工作目录使用；不要求切换 Creeperman 包版本。

## 当前证据与本变更的执行范围

用户提供的 D122 07:32:44 快照：原始 140 项为 4 已交付、25 结束本轮检查、6 有效后继租约、3 延期、102 READY，未知/矛盾为 0；累计 39 项取得后继并完成旧意图对账。40 项未确认许可中的 12 项以未知字节成本闭合，28 项待处理。23 项补证已分诊，20 项形成 418 条后续条件，当前净 EED 为 0。

Azure 采样 CPU 60.12%、I/O 等待 37.27%，有明显换页；其他云节点 CPU 1.59%–3.79%。105 项待领取或延期任务中，103 项最近因检查槽不足受阻。领取扫描和写锁等待的中位耗时已分别降到 29 ms 和 54 ms。

本会话没有 D122 生产 SSH/Windows 执行连接，GitHub 当前可访问的最新相关版本仍为 D106 `bd291695fd4b1de77de0b82283be751edce70908`，D122 部署包未挂载。因此本提交不改生产配置、不替换生产模块、不声明已经减轻线上压力。新增工具只读取运行指标和小型活动状态，不回传源码、凭据或原件正文。

**采用时只复制本提交新增的两个脚本。保持正在运行的 D122 包和补丁。**

## 1. 先把两个瓶颈分开

D106 的 `source_inspection.claim_slots()` 统计：

```sql
SELECT count(*)
FROM source_jobs j CROSS JOIN source_inspections i ON i.job=j.id
WHERE i.state='inspect' AND j.state='leased' AND j.lease_until > ?;
```

这是全局有效 inspect 租约数，包含原始 140 项以外的任务。D122 的 6 个后继租约不能用来推断全局只使用了 6 槽。上线下一步先核对当前 D122 是否仍使用相同定义。

两个问题分别验收：

- **Azure 资源问题：** 哪些进程/角色有较高 PSS、SwapPss 和实际读写，当前是否持续换入换出。
- **检查槽问题：** 谁持有全部槽、占用多久、正处于读取/解析/许可等待/交付哪一阶段，最近真实进展是什么。

仅凭低 worker CPU 或高 iowait 不能决定增槽。槽是逻辑许可，PSS/换页是运行资源；需要建立两者之间的实际对应。

## 2. 在原部署环境取得同窗口读数

### 2.1 四台 Linux 节点采样

在每台节点的现有部署工作目录运行，`--label` 改为当前节点名。输出文件名每次取新名称：

```bash
python3 scripts/creeperman_pressure_probe.py --interval 30 --top 15 --cgroups --label azure --output pressure-before.json
```

脚本默认间隔 10 秒，共两次快照；上述命令取约 30 秒窗口后退出。它输出：

- CPU 执行、idle、iowait、steal 的独立占比。
- `pswpin` / `pswpout` 增量与页/秒、字节/秒。
- `MemAvailable`、memory/io PSI 的端点及窗口占比。
- PID/PPID、comm、systemd unit、PSS/SwapPss/RSS、进程 CPU 与存储读写速率。
- 可选 cgroup v2 内存实际用量、high/max、swap、events 和 I/O。

使用已有运行用户执行。权限不足的字段输出 `null` 与原因，不将它们当作 0；如已有受管运维身份可读取更多进程指标，使用该既有方式。工具不读取 `/proc/PID/cmdline`、环境变量或凭据。进程到角色的映射可用 PID 对照现有监督器状态。

### 2.2 Azure 上检查全局持槽任务

从 D122 实际配置取 `source_hub.state` 对应的 `queue.sqlite3`，将它赋给任务变量 `CREEPERMAN_QUEUE_DB`。不猜测数据库路径。随后执行：

```bash
python3 scripts/creeperman_inspection_probe.py --db "$CREEPERMAN_QUEUE_DB" --output inspection-before.json
```

可用 `--cohort` 指定原 140 项 CSV，只用它标注任务是否属于历史集合；统计仍覆盖所有有效 inspect 租约。

工具直接使用 SQLite 只读连接，不导入项目包，不调用初始化或迁移。它检查表结构，限制查询时间，输出持槽身份、owner/custodian、租期、已有检查计数和未对账范围数。它不输出 token、原件 URL、正文或原始错误内容，也不释放槽。

`source_inspections.updated` 仅标注为记录更新时间，不能代替真实进展。把查询结果与 D122 的 Range 正文、解析、许可和交付遥测关联，才能判断当前阶段。可用同一命令在下一窗口复查累计字节和请求数，但持续不变也不能单独证明任务可以取消。

## 3. 依据读数执行职责调整

| 查实的情况 | 当场执行的调整 | 验收 |
|---|---|---|
| Azure 存在重复常驻实例或重复加载大对象的非权威角色 | 识别真实进程归属；使用已有监督器的单角色控制，先安排承接再退出旧实例 | 对应 PSS/SwapPss 下降，服务责任有接手者 |
| Azure 承担报告、聚合、来源排名等独立后台计算 | 将计算及其只读输入摘要移到 AWS 1/GCP 或本机；通过现有 API/outbox 交接 | Azure 相应进程和读写负担下降，远端产出正常 |
| 重复通知或投影重试造成数据库访问放大 | 使用 D122 的 job/generation/event 身份合并重复；保留独立目标重试，按持久 next_action 退避 | 每项有效进展所需控制请求减少，通知仍能恢复 |
| 槽被来源冷却、补证输入等待等长期占用 | 原保管者按 D122 持久延期/恢复协议保存检查点、闭合旧许可并释放相应租约 | 旧事实完整，待办确有后续唤醒，其他符合条件任务取得槽 |
| Azure 主要负担确为最小 Hub/账本集合，去除外围任务后仍持续换页 | 将完整权威 Hub 与其本地 SQLite 作为一个整体迁到 GCP；Azure 转轻量边缘节点 | 全程单一权威 writer，旧身份/累计账本延续，压力与端到端交接实测改善 |

每轮只改变一个已确认的负担，再用同样窗口复测。不要将单节点的全局检查上限转换成“每节点各 8 槽”。当前 8 槽保持原约束，先缩短无进展占用。

原版 D106 已有若干优化：Hub GET/PUT 按 1 MiB 流式读写，8 MiB 是协议帧上限；普通状态历史总数由事务触发器物化；心跳关闭详细 metrics。不要依据旧印象再次重写这些路径。真正需要核对的是 D122 新增恢复、投影和报告代码的访问成本。

## 4. 调整后的职责目标

| 节点 | 目标职责 |
|---|---|
| 当前 Hub 节点 | 租约、provider 预算、许可/恢复回执、短事务权威写入和必要结算 |
| AWS 1 | 原保管任务恢复、综合解析、具体补证、冻结基线本地预筛 |
| SY2 | 原保管任务恢复；承接现有 AWS 通知/投影桥接，使用实例角色和 systemd 常驻运行 |
| GCP | 有优势来源的网络读取、流式处理；如最小 Hub 实测无法适配 Azure 1 GiB，则作为完整 Hub 迁入目标 |
| 本机 | CPU/GPU 补证、OCR、规则开发和大型重解析；退出无人值守自动恢复的在线依赖 |

AWS 桥接迁到 SY2 的主要收益是消除本机在线和交互式 AWS 登录依赖；它不自动证明 Azure PSS 下降。桥接迁移时转交现有游标、未完成投递及回执重试状态；使用原事件身份，保证只有一处主动接管职责，随后暂停本机桥接。实例身份采用明确授权的 IAM instance profile；不要把本机登录缓存或长期密钥复制过去。[S4]

现有 `source_settlement` 与 controller 本地队列绑定。将它的进程名移动到 AWS 并不足以完成拆分。先复用 worker 本地审核与冻结 baseline proof，中央验证必要事实与最新累计 A；若完整搬迁权威 Hub，则连同其数据库与本地消费者一起迁移。活跃 WAL 数据库保持在执行主机本地，通过 API 和不可变结果交换跨机数据。[S3]

## 5. 完整 Hub 迁移的采用条件

只有在同窗口读数表明 Azure 的最小必要工作集仍不能稳定运行时，执行以下迁移，而不是继续向 Azure 加后台角色：

1. 在 GCP 确认内存/磁盘和版本，准备 D122 同版软件与配置。使用既有受管方式交付授权文件，避免在诊断输出中包含凭据。
2. 停止新领取和新派发，持续处理已有回执与必要续期；确认可安全交接的窗口。
3. 使用既有一致性备份和最后同步流程保存队列、来源账本、审核累计、outbox 及所需最小对象。保留工作机本地检查点。
4. 旧 Hub 完成最终写入并停止权威服务，确认 writer 已退出；随后在 GCP 启动唯一新权威。
5. 通过既有 Tailscale 服务配置与节点配置切换入口。以一个原任务核对 lease、permit、检查点及回执，再恢复分配。
6. 核对原始 140 项分母、40 项许可账和已发生的交付/结算事实。迁移窗口内失效的 lease 按既有恢复处理，不修改旧 deadline 制造有效性。
7. 回退也执行单 writer 切换，并携带新主机期间的最新已提交状态。旧快照留作灾难恢复，不能覆盖迁移后新产生的事实。

迁移涉及实际路径、TLS/私网入口和活跃租约，必须在原运维环境读取当前配置后执行。本提交不提供猜测路径的自动搬库脚本。

## 6. 补证从条件推进到执行

418 条后续条件不是 418 项已执行任务，也不能直接作为并发输入。对每条条件关联原 review、具体成员/页/范围、依赖、当前可执行性和幂等身份：

- 可用现存材料重绑定/重解析的，进入 AWS 1 或本机执行器。
- 需要图像文字的，只将指定页送本机 DirectML OCR。
- 需要来源请求的，保留原保管关系与 provider 预算，进入现有许可路径。
- 前置材料缺失的保留具体 next_action，不占计算执行槽等待。

新增审核使用既有版本身份；原审核回执和历史贡献保持幂等。产能报告分别列已执行补证、可靠交付、settled 和净 EED。

## 7. 同窗口验收

调整前后对比：Azure memory/io PSI、实际 swap-in/out、各角色 PSS、存储读写；全部检查槽的阶段分布与平均占用时间；READY 最老年龄、单位时间后继授予和可靠交付；各 worker 的真实读取/解析/补证产出。

检查完成率受 `槽数 / 平均占槽时间` 约束。平均占槽时间必须来自 D122 当前任务；D121 成功批次的 587 秒租约中位数不能代入作为本轮均值。

13 项僵尸回收测试通过是用户报告的既有结果。四个零 RSS 僵尸不解释本次常驻内存压力，按既有单角色/滚动发布处理，保持恢复主线。

## 8. 本变更验证

在本提交独立目录运行：

```bash
python3 -m unittest discover -s tests -p 'test_*probe.py' -v
```

测试只验证只读工具的计数、身份、缺失数据、SQLite 活动状态选择与不改写约束。容器内实际采样仅说明脚本能运行，不代表 Azure 或其他生产机器的测量。

本轮验证结果：13 项单元测试通过；两个脚本语法编译通过；压力脚本在当前执行容器完成 1 秒窗口的实际运行与 JSON 检查。生产读数、职责迁移和部署后性能尚未执行。

## 参考

- [C1：D106 全局检查槽计数](https://github.com/Qesire/Creeperman/blob/bd291695fd4b1de77de0b82283be751edce70908/src/creeperman/source_inspection.py)
- [C2：D106 Hub 连接、传输与状态路径](https://github.com/Qesire/Creeperman/blob/bd291695fd4b1de77de0b82283be751edce70908/src/creeperman/source_hub.py)
- [C3：D106 节点角色与审核约束](https://github.com/Qesire/Creeperman/blob/bd291695fd4b1de77de0b82283be751edce70908/src/creeperman/local_node.py)
- [S1：Linux /proc、PSS 与 I/O 统计](https://docs.kernel.org/filesystems/proc.html)
- [S2：Linux Pressure Stall Information](https://docs.kernel.org/accounting/psi.html)
- [S3：SQLite WAL 的同机共享内存和并发约束](https://www.sqlite.org/wal.html)
- [S4：Amazon EC2 实例角色](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html)
