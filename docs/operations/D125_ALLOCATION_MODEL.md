# D125：按服务需求、瓶颈和任务约束计算分工

日期：2026-12-18。D124 已合并、部署并迁移权威状态，是用户报告的已完成事实。
旧 Azure 数据库及本轮回退副本已删除；后续分工保持 GCP 为现有唯一权威。
本文件和脚本进行离线计算，不连接生产、不启动或停止角色、不修改资源配置。

## 1. 先把百分数换成可相加的资源量

CPU 容量以每秒可执行的 vCPU 秒计量。Azure B2ats_v2 的 20% 是归一化到整机
0—100% 的基线，2 vCPU 对应 `2 × 20% = 0.4 vCPU`；官方 24 credits/h 也与
`24/60=0.4` 一致。AWS t3.small 同为 0.4；GCP e2-medium 的两个 vCPU 各保证
50% CPU 时间，合计 1 vCPU。因此四台云机的长期持续总量为 **2.2 vCPU**。
[Azure Basv2](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/general-purpose/basv2-series) ·
[Azure 积分模型](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/b-series-cpu-credit-model) ·
[AWS 积分](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-credits-baseline-concepts.html) ·
[GCP 共享核心](https://docs.cloud.google.com/compute/docs/general-purpose-machines)

将本次整机 busy 乘 2，可得到以下瞬时窗口的等价消耗。这只是资源核算，尚未确定哪些
进程、任务或阶段可以移动，平均 busy 也需要与云侧实际计费指标核对。

| 节点 | 持续 vCPU | D124 busy 等价 vCPU | 相对持续额度的有符号余量 |
|---|---:|---:|---:|
| Azure | 0.400 | 0.060 | +0.340 |
| AWS 1 | 0.400 | 0.532 | −0.132 |
| SY2 | 0.400 | 0.050 | +0.350 |
| GCP | 1.000 | 0.470 | +0.530 |

GCP 当前仍有 CPU 预算，而 I/O 等待达到 60.6%。**iowait 是 CPU 记账中的等待时间，
不是磁盘利用率**，不能推导“磁盘只剩 39.4%”。Linux 官方还指出多核下该字段存在计量
局限。磁盘容量需要设备 IOPS、吞吐、等待、队列深度、读写构成和角色归因。
[Linux /proc/stat](https://www.kernel.org/doc/html/latest/filesystems/proc.html)

### 突发预算按时间范围单独计算

设 `b` 为持续 vCPU，`n` 为可见 vCPU，当前积分 `C` 的单位是 vCPU·分钟；在 H 小时内
均匀使用且保留 `C_min` 时，可用于规划的平均 CPU 上界为：

\[
u(H)\le\min\left(n,\ b+\frac{C-C_{min}}{60H}\right).
\]

若负载不均匀，还必须对每个时间前缀满足积分非负，不能先借用未来积累的积分。
用户 D123 报告的 576/404 是历史余额，**并非本轮当前余额**。仅以该历史值举例：

| 历史余额情景 | 24 h 平均 CPU 上界 | 整机 CPU 百分比 | 持续满 2 vCPU 的时长 |
|---|---:|---:|---:|
| AWS 1：576 | 0.800 vCPU | 40.00% | 6.00 h |
| SY2：404 | 0.68056 vCPU | 34.03% | 4.21 h |

按当前平均 busy 不变的情景，AWS 1 净消耗 `60×0.532−24=7.92 credits/h`，SY2
净积累 `24−60×0.05=21 credits/h`。因此 AWS 1 超过持续基线不等于立即耗尽；调度应
读取实际余额，并按所需运行时段分配突发额度。

## 2. 磁盘空间、卷规格和实例 I/O 分开约束

既有 cloud-worker 变体对新任务保留 4 GiB + 64 MiB。若该变体适用，仅从 D124 空闲
磁盘扣除这一项，得到**新增原件准入的宽松上界**：

| 节点 | 空闲磁盘 | 扣 4.0625 GiB 后 |
|---|---:|---:|
| Azure | 23.35 GiB | 19.2875 GiB |
| AWS 1 | 5.41 GiB | 1.3475 GiB |
| SY2 | 12.11 GiB | 8.0475 GiB |
| GCP | 5.94 GiB | 1.8775 GiB |

实际还需扣在途预留与解压/结果工作区；Azure 当前只是转发，表中数值没有授权它自动成为
原件 Worker。此处已经足以排除“所有大件默认交给 AWS 1”的容量推断，但不能仅凭
Azure 空闲磁盘最多就给其 1 GiB 内存配置重解析。

两块 AWS gp3 的 3000 IOPS / 125 MiB/s 是卷配置。t3.small 本身还有 EBS 通道基线：
**1000 IOPS、21.75 MB/s**（官方分别以 16 KiB 和 128 KiB I/O 标定），最大
11800 IOPS / 260.62 MB/s；最大性能至少每 24 小时可维持一次 30 分钟，突发预算耗尽后回基线。
CPU 积分与 EBS 的突发状态不同。[AWS 实例 EBS 规格](https://docs.aws.amazon.com/ec2/latest/instancetypes/gp.html)

有效能力受实例和所有卷中较小者限制，还受操作大小制约。21.75 MB/s 是约
20.74 MiB/s；不能和 125 MiB/s 混用单位。GCP 只报告约 30 GB，实际磁盘类型未知；
Azure 报告 64 GiB Premium SSD，具体 SKU 未核实。脚本保留这些未知项，避免生成伪造
的磁盘容量系数。实际迁移或购买判断必须先用真实磁盘类型及角色 I/O 需求代入。

例如，仅假设 GCP 实际挂载一块 **30 GiB zonal** 磁盘，按官方尺寸公式：

| 假设磁盘类型 | 尺寸公式对应的读取 IOPS | 尺寸公式对应的吞吐 |
|---|---:|---:|
| pd-standard | `0.75 × 30 = 22.5` | `0.12 × 30 = 3.6 MiB/s` |
| pd-balanced | `3000 + 6 × 30 = 3180` | `140 + 0.28 × 30 = 148.4 MiB/s` |

还须受 VM 上限及真实读写构成约束，pd-standard 的读写共享半双工能力。这是展示
磁盘类型影响的**条件情景**，不是当前 GCP 实测，也不把“约 30 GB”当成已经确认的
30 GiB。GCP 有 4 GiB RAM 本身无法决定数据库的最优位置。
[GCP Persistent Disk 性能公式](https://docs.cloud.google.com/compute/docs/disks/performance)

## 3. 数学分工的变量和约束

对任务类别 j、节点 i，令 `x_ij` 为每秒处理单位数。一个单位可以是页、MiB、成员或
已定义的工作包，单位不能跨类别直接相加。固定目标工作构成 `m_j`，令共同完成率为 λ：

\[
\sum_i x_{ij}=m_j\lambda,\qquad x_{ij}\ge0.
\]

每条可行路由有资源需求 `d_ijr`；资源 r 的可用预算为 `B_r`：

\[
\max\lambda\quad\text{s.t.}\quad\sum_{ij}d_{ijr}x_{ij}\le B_r.
\]

这是一种流量分配模型：CPU 需求用核秒/单位，网络和磁盘用字节或操作/单位，writer
用持锁秒/单位。RAM 与磁盘占用可用 `每单位生命周期内字节占用的时间积分`，乘到达率后
得到平均占用；离散调度仍需验证同时驻留峰值与单个大任务能否放入内存/磁盘。

每个 SQLite 数据库的 writer 都是共享资源，不按工作机数量复制容量。以独立库分别建
约束，例如 queue writer、frontier writer。正常 WAL 允许读写并行，但同库一次仍只有
一个 writer，且所有使用同一 WAL 数据库的进程须在同机。
[SQLite WAL](https://www.sqlite.org/wal.html) · [SQLite 事务](https://www.sqlite.org/lang_transaction.html)

必须另外限制可行路由：现行 Hub、settlement、evidence、Catalog/Pages/Optical
生产者直接访问权威库；当前协议下其可行节点集合不能任意扩大。保管中的 inspect、
原件检查点和已提交重审绑定原 Worker/journal。通用 HTTP Worker 的可移动阶段才进入
自由分配。数学结果不会自动改变这些执行合同。

目标 λ 是指定工作构成的处理率。若要优化净 EED，还须在当前 B/A 和规则下估计各任务
的实际新增，并处理跨任务重复；当前零新增不能支持凭 CPU 吞吐外推 EED。补证缺口
未闭合时，应先完成能使资格判断可执行的具体工作。

### 为什么加槽未必有效

同一稳定流的 Little 定律是 `平均在途数 L = 完成率 λ × 平均逗留时间 W`。因此当瓶颈
使完成率保持不变时，加在途任务只会增加平均逗留时间。8 槽 99.8% 被占说明 WIP 很满，
并不能证明增加到 16 槽可以翻倍吞吐；早期租约中位数也不能代替这里的同窗均值。
[Little 原论文](https://bpb-us-e1.wpmucdn.com/sites.mit.edu/dist/9/2055/files/2020/05/ContentServer.pdf)

对单 writer，以 M/G/1 的到达/服务假设作解释性模型，`ρ=λ_w E[S]`，平均排队时间
`E[Wq]=λ_w E[S²]/(2(1−ρ))`。临界区过长及长尾都会放大等待。该式需要持锁时间的
均值、二阶矩及事务到达率，不能把 iowait 或 RPC P95 填作 S。降低非必要扫描、减少
进入事务的次数、把可验证计算移到持锁之外，都直接改变该模型；单纯重启不改变服务需求。
[M/G/1 排队模型课程资料](https://www.andrew.cmu.edu/course/18-847F/lectures/queueing_intro_2019.pdf)

## 4. 用已测数据算一个可核对的比较优势实例

D120 只有单进程 wall 吞吐，缺 CPU 秒。因此下例明确假设样本为 CPU-bound，且每个
进程占满一核；两台 AWS 各 0.4 核全部用于这两类任务，暂时移除 I/O、内存、许可、
传输、保管和共享 writer 约束。它是该假设模型的 CPU 松弛上界，**不是物理上界或
生产预测**。若原测量已经受节流、等待等影响，真实每 CPU 秒效率需要另测。

假设目标构成为 **100 个小页 + 1 MiB HTML**。AWS 1 小页/HTML 吞吐为 115 页/s、
1.24 MiB/s；SY2 为 286 页/s、1.22 MiB/s。

SY2 在小页上的相对优势为 `286/115=2.487`，在 HTML 上为 `1.22/1.24=0.984`。
一 MiB HTML 占用的 CPU 可以替代的小页量，AWS 1 为 `115/1.24=92.74`，SY2 为
`286/1.22=234.43`。因此先让 AWS 1 做 HTML，把 SY2 更多 CPU 留给小页。

模型最优解可以解析求出：AWS 1 完成 `0.4×1.24=0.496 MiB/s` HTML，SY2 完成
其余 HTML 和全部小页，满足

\[
\frac{\lambda-0.496}{1.22}+\frac{100\lambda}{286}=0.4,
\quad\lambda=0.6897647.
\]

| 分配 | HTML | 小页 | CPU 使用 |
|---|---:|---:|---:|
| AWS 1 | 0.496 MiB/s | 0 | 0.400 vCPU |
| SY2 | 0.193765 MiB/s | 68.9765 页/s | 0.400 vCPU |

若两节点各自都按同一 100:1 构成处理，只能得到 0.5807395 单位/s；数学重排提高
**18.77%**。这是明确输入和假设下的计算结果。实际 Worker 当前自动探测全部格式，
尚没有此比例的生产路由器，因此本文件不会宣称这份比例已经在运行。

## 5. 本机并发与审核批量有直接的数据依据

本机 D120 混合基准中，24 进程 84.6 task/s，32 进程 88.0 task/s。24 进程达到最高
中位吞吐的 **96.14%**，进程数少 25%；24→32 的增益仅 **4.02%**。这支持以 24
作为该任务构成的起点，再按新增吞吐与资源使用调整；不能用 32 线程乘单进程速度。
当前本机可用内存、在线比例及竞争工作没有在 D124 报告中更新，D123 内存不充当当前值。

审核完整流程的三个点换成时间为 `32/95=0.336842s`、`256/540=0.474074s`、
`1024/1094=0.936015s`。拟合 `T(n)=a+b n` 得：

\[
T(n)\approx0.318442+0.000603356n\quad\text{秒}.
\]

在已测 32—1024 键范围，批量能够摊薄约 0.318 s/批的固定成本。这是三个观测点的
经验拟合，不证明内部实现恰有这项固定开销，也不是 SQLite 持锁时间。批次单位是候选键，
不能与 D124 工作清单中每批 128 个来源任务混用。低供给时须按已有 deadline flush，
不能为了填满 1024 而把两份新提交无限等待。

## 6. 复算与自定义约束求解

```sh
python scripts/d125/allocation_model.py report
mkdir -p work
python scripts/d125/allocation_model.py example > work/d125-two-aws.json
python scripts/d125/allocation_model.py solve --profile work/d125-two-aws.json
```

`report` 和 `example` 仅需 Python 标准库。`solve` 显式使用可选 SciPy；项目运行时
依赖保持不变。输入聚合数据在 [d124_inputs.json](../../scripts/d125/d124_inputs.json)，
来源标签区分用户报告、历史微基准、公开规格和假设。脚本不读原件或业务数据库。

自定义 profile 的 `resources` 每项给出 kind、node（共享资源为 null）、capacity 和 unit；
`classes` 每类给出 unit、mix 及 routes。routes 的节点就是 affinity；每条 route 必须
填写该节点全部资源和全部共享资源的需求，零也需显式填写。capacity 是分给本模型的
预算，应先扣未建模的固定工作；不要把已在 x 中建模的任务消耗再扣一次。

`scope=cpu_only_relaxation` 始终输出 `model_complete=false`。
`scope=declared_resource_model` 要求每节点 CPU、RAM、存储、磁盘读写、网络以及共享
writer/provider 维度，并验证每条路由需求齐全；缺值报错，不把未知默认为零。
`model_complete=true` 只表示这些已声明的流体模型维度完整，仍不等于真实系统覆盖、
峰值可行或生产预测。需要多库、多提供方时，在 resources 中逐一列出，均共同约束 λ。

输出含处理率、分配、各资源 used/slack、约束是否紧及 shadow_price。shadow_price
表示在当前最优基附近，每增加一个该资源预算单位可增加多少 λ；它是决定下一项资源
优化的局部依据，资源互相替代的区间改变后需重算。

完整 D124 最优分工仍缺按任务的 CPU/读写/驻留需求、每库 writer 到达与服务分布、实际
提供方额度、任务 mix 和最新资格转化。脚本显式列出这些缺项。下一轮应围绕最大
shadow price 对应的资源补测和改动，而不是让每台 CPU 都达到同一个百分数。
