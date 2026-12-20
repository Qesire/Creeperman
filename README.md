# Creeperman

Creeperman 为 Internet Digital Ark 竞赛恢复 **1996–2001 年实际出现过的网站主机名与年份**。系统找到有出处的历史材料，提取可定位的记录，按来源规则审核，再从冻结基线和累计已接收账本之外计算净 EED。最终产物包括年度主机名、证据引用、审核版本与结算回执。

本文记录 **D139 部署形态**。来源 Hub 沿用 D137 的任务退避，D138 调整四台来源消费者的检查窗口，D139 更新 AWS 1 和 Azure 的期刊调度。运行样本来自 2026-12-19 的验收。实时状态以各机心跳、回执和账本为准。

[系统全图](#系统全图) · [离线复现](#离线复现) · [来源处理](#来源处理) · [并发和存储](#并发和存储) · [期刊调度](#期刊调度) · [恢复通知](#恢复通知) · [审核与结算](#审核与结算) · [门户与内存](#门户与内存) · [部署与排空](#部署与排空) · [验收与排障](#验收与排障) · [代码与历史](#代码与历史)

## 系统全图

**来源任务**由 GCP Hub 管理，适合文件、容器和需要断点的长任务。**期刊任务**由 Azure 登记，AWS 1 和 Azure 分领不同版次，Windows 还保留独立的本地采集与交接程序。两条链都能产生待查线索，只有通过年度审核、全局差集并落账的记录才有净贡献。

```mermaid
flowchart TD
    Sources["馆藏、网页、索引、保留原件"] --> Intake["发现、范围准入、来源清单"]
    Intake --> Hub["GCP 来源 Hub"]
    Hub <--> Q[("队列、租约、许可、检查点")]
    Hub <--> Forward["Azure 受限转发"]
    Forward <--> Clients["Windows · AWS 1 · SY2 来源消费者"]
    Hub <--> GC["GCP 保管任务消费者"]
    Clients --> Objects["各机原件、Range 缓存、解析与审核"]
    GC --> Objects
    Objects -->|结果与回执| Hub
    Hub --> Evidence["GCP 审核版本、证据路由与补证"]
    Evidence --> Settle["GCP 共享结算"]
    BA[("冻结基线 B 与已接收账本 A")] --> Settle
    Settle -->|发布新版 A| BA
    Q -.到期提示.-> Bridge["SY2 单例桥接"]
    Bridge <--> AWS["DynamoDB · Lambda · SQS"]
    Bridge -.核验后写入.-> Inbox["消费者恢复收件箱"]
    Inbox -.重新申请租约.-> Hub
    Supply["Azure 期刊生成器 source61.py · D112"] --> Catalogue[("目录补给库 queue.sqlite3")]
    Catalogue -->|editions| Registry[("Azure 期刊登记库")]
    Catalogue -->|win64| Local["Windows 本机采集与交接"]
    Registry -.已核实的回执.-> Supply
    Local -.需求和游标.-> Supply
    Registry <--> Send["AWS 1 和 Azure 发送端"]
    Send <--> IA["元数据与现成 OCR 文本"]
    Registry --> Pending["Azure 收件与历史记录"]
    Local --> Pending
    Pending --> Recall["原版召回与交叉核对"]
    Recall -.受限只读.-> BA
    Recall -.可定位候选.-> Evidence
```

实线表示主要的数据或控制关系，虚线表示提示、查询或待审材料。各节点通过 Tailscale 互联。消费者直接向来源请求正文，Azure 兼容入口转发来源 RPC，原件不必绕 Azure 转存。期刊程序使用独立的私有标准输入输出通道。

### 节点与数据所有权

| 节点 | 部署的角色 | 本地持有的状态 | 如何判断有效工作 |
| --- | --- | --- | --- |
| Windows | 来源消费、本机期刊采集与交接、五节点门户 | 任务日志、保留结果、内存偏好、采集与展示缓存 | 在途阶段、最近读取、交接游标和预留值版本 |
| AWS 1 | 通用来源消费、原件续读、期刊定时发送 | 来源缓存、独立期刊身份、未确认批次 | 分开看来源提交与期刊成功件，定时器活跃仅表示调度已启用 |
| AWS SY2 | 来源消费、分段读取、唯一 AWS 恢复通知桥接 | 检查点、原件缓存、桥接进程锁 | 分段次数、有效字节、在途任务、通知积压及交接确认 |
| Azure | 来源入口转发、期刊自主补源、协调与本机发送、历史收件和召回 | 目录补给库、期刊登记库、计划、发送端状态、召回收件箱 | 检索回执、新增候选、两端轮次、版次 ACK、召回游标 |
| GCP | 唯一来源 Hub、基线与审核资产、证据处理、结算、保管任务消费 | 来源库、队列库、许可账本、结果、B、A 及发布指针 | 写锁等待、WAL 积压、审核版本、结算批次和实际净 EED |

每台消费者写自己的任务目录和日志。四个来源消费者通过 API 交付，由 GCP 对同一任务的状态做最终判断。Azure 的期刊库单独处理版次归属与 ACK。SY2 的通知表记录恢复进度。节点本地解析成功不会直接改写另一台机器的账本。

| 持久状态 | 写入时点与恢复依据 |
| --- | --- |
| 来源发现库 `--source-db` | 来源身份、范围、发现操作、出处和反馈。已消费范围与失败范围分开保留 |
| Hub `--state` 下的队列与网络记录 | 领取回执、`source_jobs`、`source_leases`、检查状态、请求成本和恢复时间 |
| Worker `--state` | `claim.json` 保存未对账的拉取。任务日志保存原件身份、阶段、回执与待发结果。重启优先恢复同一目录 |
| 期刊 `fleet56/registry.sqlite3` | `nodes` 绑定身份，`jobs` 记录分配和 ACK，`lease93` 管代次，`done` 保存结果，`rounds` 保存统计 |
| 每个期刊发送端 `state.sqlite3` | 本端身份、待交记录和确认批次。注册库与本地历史必须能相互核对 |
| 审核与结算资产 | 保留结果、定位、规则指纹、审核版本、B、A 和结算回执。恢复时保持它们的绑定关系 |

### 公开仓库的边界

- [期刊自主补源](scripts/d139/autosupply61/)包含 Azure D112 实际生成器、反馈与目录解析模块、双份校验清单和离线重建工具。服务沿用 `source61.py` 入口名。仅部署根目录用占位符替换。详见[离线验证和生产依赖](scripts/d139/autosupply61/README.md)。

- `src/creeperman/` 是通用实现。[角色差异](scripts/d139/roles/)从本次仓库的 `source_worker.py` 还原四台机器各自使用的 Worker 文件。AWS 1 与 SY2 共用同一份差异。GCP 和 Windows 各有独立版本。
- [期刊程序](scripts/d139/fleet/)包括协调器、发送端、固定版本解析器、传输实现、入口模板和回归。[门户](scripts/d139/portal/)包括 Windows 控制器、仪表盘、资源偏好和采样程序。公开版用主目录、SSH 别名和安装配置替代部署地址，期刊校验值按公开版本重新生成。
- SSH 信任配置、令牌、云账号、服务私有参数、旧版封存程序与计划、竞赛包和生产数据留在部署侧。公开仓库可离线验证控制逻辑。接续已有生产状态需要对应私有资产，不能用空库重建身份或补造回执。

## 离线复现

使用 Git 和 Python 3.11 或更高版本。首次复现建议使用与 CI 相同的 Python 3.11。在仓库根目录操作，Windows 可用 `.\.venv\Scripts\Activate.ps1` 激活环境。

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[test,local,source,archive,parquet,media,transfer,linear]"
python -m pip install -r scripts/d139/fleet/requirements.txt
python scripts/d139/verify.py
python scripts/d139/verify.py --tests
```

第一条校验命令重算 Hub、桥接和期刊文件摘要，在临时目录逐一应用消费者差异，编译并对照四台机器的目标摘要。`--tests` 还运行传输栈自检、所有 `test*.py` 期刊回归以及 Windows 上的 Tk 门户用例。期刊传输代码固定检查 `requests` 和 `urllib3` 的版本，升级要一起核验连接池、重定向和 TLS。

### 用合成数据走通一条任务

在没有同名输出的目录执行。样例只在 `work/` 生成合成基线、观察、对象和计划，不申请生产租约。重定向按 Bash 写法给出，Windows 使用能输出 UTF-8 的终端。

```bash
python examples/make_fixture.py work/synthetic
creeperman census --baseline work/synthetic/synthetic-baseline --audit work/synthetic/audit.json --model work/synthetic/model.json --sources work/synthetic/sources.json --out work/census
creeperman discovery-job --store work/store --input work/synthetic/source-a.jsonl --source-id fixture --origin-family synthetic --format observations --allow-source > work/job.json
creeperman run-local --store work/store --job work/job.json > work/result.json
creeperman collect --store work/store --db work/catalog.sqlite --refs work/result.json
creeperman plan --store work/store --census work/census --limit 3 --batch-size 2 > work/plans.jsonl
```

检查 `work/census/report.json`、`work/result.json` 和 `work/plans.jsonl`。本次演练导入 1 份清单、8 条含尝试记录的结果、6 个发现主机，线上请求为 0，`qualified_new_eed` 为 `null`。以下检查覆盖真实 Hub 入口和来源流水线。

```bash
python scripts/d129/preflight.py
python scripts/d138/verify.py
python -m pytest -q tests/test_task137.py tests/test_window138.py tests/test_report135.py
```

`preflight.py` 在临时空库用回环地址与随机端口连续启动两次，检查状态、领取和正常停止。`d138/verify.py` 汇总历史回归。最后一行适合单独定位退避、窗口和检查回执。Windows 进程管理按子进程 PID 与心跳配对。虚拟环境启动器与实际写心跳的进程 PID 不同时，可用安装同一依赖集的原生解释器复核。完整 CI 的固定跨仓依赖和 Temporal 环境见 [工作流](.github/workflows/v1-smoke.yml)。


## 来源处理

### 从发现到交付

1. **限定范围。** `source_frontier`、`source_pages`、`source_watch`、已有索引或显式清单提供可定位的 URL、文件、成员与研究范围。先检查既有处理记录。旧空结果只覆盖当时的查询与范围。优先复用已有原件和保留结果。
2. **生成任务。** Hub 将可处理的具体来源放入队列。记录任务身份、来源规则、格式、关联原件、所需能力和最早可调度时间。缺少解析器、需要补证、已消费和可重试分别处理。
3. **持久领取。** 消费者先写 `claim.json`，再带 `worker`、`pull_id`、可读格式、检查能力、缓存线索及磁盘预算拉取。成功领取才产生租约。丢失响应后用同一身份重放，先核对旧回执再改变请求。仅保管模式通过 `claim-custody` 恢复已绑定任务。
4. **获取原件。** 优先用本地已校验副本或缓存。普通下载逐次记成本。大型镜像通过检查预算和 Range 读取目录、索引与候选成员。`acquired` 登记已取得的输入、原件缓存与耗时。
5. **解析与审核。** 下载和上传各用线程池，解析使用独立进程。可流式解析的工作不必等整个队列下载完。输出保留来源、成员路径、字节位置或记录定位。有配套审核资产的节点就地做差集和审核，缺件时保留待审材料。
6. **交付。** 本地先持久化待发清单，按需上传结果或审核侧文件，再调用完成或重审接口。Hub 核对租约、摘要和结果绑定，持久确认后才能清理可释放的数据。ACK 丢失先重放交付，避免重新下载。
7. **补证与结算。** 证据服务复用既有版本，将缺失条件路由到对应操作。结算器读取已接受的审核结果，按最新 B/A 去重，生成增量与回执，再发布给后续消费者。

### API 与状态边界

以下为 [Hub 实现](src/creeperman/source_hub.py) 的主要接口。路径相对于受保护的服务入口。

| 操作 | 接口 | 成功后能确定的事实 |
| --- | --- | --- |
| 就绪与资产 | `GET /v1/status`、`GET /v1/reviewed-a/…` | 服务进度及指定的已审核版本可查询 |
| 领取与续期 | `/v1/claim`、`/v1/claim-custody`、`/v1/renew` | 领取回执有任务时才持有租约，续期只延长所有权 |
| 准入与普通读取 | `/v1/admission`、`/v1/permit`、`/v1/http-result` | 准入、物理请求许可和实际结果分别可追溯 |
| 原生检查 | `/v1/inspection-permit`、`/v1/inspection-prior-range`、`/v1/inspection` | 核验本段资格、历史请求与检查点成本 |
| 原件与缓存 | `/v1/acquired`、`/v1/handoff`、`/v1/cache-claim`、`/v1/cache-complete`、`/v1/cache-maintain` | 登记原件、确认保管和按条件回收 |
| 对象与结果 | `/v1/objects/…`、`/v1/results/…`、`/v1/result-cache` | 由摘要、租约和清单定位数据，上传完成仍待业务确认 |
| 完成与重审 | `/v1/complete`、`/v1/review`、`/v1/review-parquet` | 接受结果或审核版本，后续结算单独记账 |
| 失败与恢复 | `/v1/fail`、`/v1/recovery`、`/v1/input-block`、`/v1/input-reinspect` | 保留失败原因、限制条件和恢复动作 |

### 三类续接

| 事件 | 应记录的字段 | 如何判断进展 |
| --- | --- | --- |
| 领取扫描 | `worker`、`pull_id`、前后游标、`claim_s`、`writer_wait_s`、`scan_pending` | 游标前进说明在寻找任务。看实际返回数量确认是否取得工作 |
| 租约续期 | 任务、脱敏租约标识、授予、续期、失效、截止时间、保管者 | 同一租约续期与过期后重领分开计数。心跳和续期都不能证明读到了新字节 |
| 原件续读 | 原件摘要、校验器、检查点、偏移、Range、实际字节、重复字节 | 同一版本内计算已覆盖区间的并集，过滤掉重复覆盖后才是新增进度 |

延迟分析用任务和请求身份串起领取、许可等待、首字节、正文、解析、审核排队、上传、持久 ACK 与 `settled`。跨机时钟偏差会污染时间戳相减的结果，优先按事件关联和阶段内耗时分析。对外日志只保留脱敏关联值。

### 同一来源的独立退避

[NetworkGate](src/creeperman/source_network.py) 在请求前核实归属、实际主机和服务规则。D137 的网络表以 `(job, host)` 记录任务退避。换租约或换消费者后沿用原期限，同站另一份可执行任务能继续工作。

| 情况 | 等待范围 | 恢复规则 |
| --- | --- | --- |
| 连接异常、成功响应正文截断、408、500、502、504，且无服务端重试或配额信号 | 任务与实际请求主机 | 第一次 30 秒，连续失败指数递增到 3600 秒。相同回执重放不重复计数 |
| 同任务成功 | 对应任务 | 清除该任务符合条件的过期失败记录。无新速率反馈的正常成功跳过主机表更新 |
| 429、503、拒绝访问、`Retry-After`、配额耗尽、robots 或明确服务限制 | 对应站点或服务策略 | 保留声明的期限、拒绝或停止状态。其他任务仍需通过服务级检查 |
| 写锁竞争、校验容量不足或工作盘空间不足 | Hub 或本机资源 | 资源恢复后重试。单独观察 `writer_pressure`、验证退避与存储跳过数 |
| 缺解析器、结构损坏或加密 | 原件或成员 | 保存失败定位与已覆盖范围，修复后按明确范围复查 |

`request_id` 标识物理请求的对账身份。许可回答是否已允许读取、实际读了多少、重试时是否要补账。下载期间不持有数据库写事务。未确认的旧许可要先查清，不能视作零成本失败。提供方的限制按服务端声明执行，不依赖更换出口。

### 镜像与原件生命周期

- **定位。** 用范围请求读取结构和有用成员。`--inspection-step-bytes`、`--inspection-max-bytes`、`--inspection-max-requests` 分别控制单步字节、累计未决字节和请求次数。检查并发与单件成本分开计算。
- **续读。** 复用原保管者的检查点、已读区间和验证信息。若返回完整正文、校验器变化或范围不符，核实恢复条件并按实际成本记录。HTTP 206 是一段响应，多段才可能构成一个输入。
- **等待。** 预计等待超过 15 秒、满足可延期原因、尚未启动物理读取且没有当前或待对账旧许可时，Worker 可请求持久延期。Hub 在同一事务核对所有者、结束租约并记录到期时间。重放回执不推迟期限。许可先发出时继续对账。
- **释放。** 活跃解析、未完成交付、保管与恢复仍依赖的原件不能提前删除。可复用保留结果时尽量不再读取原件。已消费且满足释放条件的缓存由维护路径回收。不要按年龄批量删除任务日志、回执、数据库伴随文件或未发布结果。

## 并发和存储

`--inspection-slots auto` 让 Hub 按节点可执行需求发放检查任务，取消旧的固定全局检查租约数。正整数仍能显式启用固定策略。`--slots` 控制解析进程，`--download-slots` 和 `--upload-slots` 分别控制两类传输能力，三者支持 `auto`。

[Worker 控制循环](src/creeperman/source_worker.py) 按以下顺序调整窗口。

1. 根据可用内存、CPU、解析器工作集和文件描述符余量求初始容量。每个传输方向按可用内存四分之一估算，每个传输占两个缓冲区加 512 KiB。保留续租、日志和进程管道需要的资源。
2. 普通下载有足够样本时，用 `ceil(解析槽数 × 平均下载用时 / 平均解析用时)` 估计窗口，再受传输容量约束。样本不足时沿用可用传输容量。
3. 有待执行的原生检查且下载槽自动调节时，D138 用 `min(传输容量, floor(实时可用内存 / (2 × 单解析器估计内存)))`，至少保留一个窗口。检查可能跨多轮 Range，普通文件的平均时间难以代表它。
4. 约每秒评估一次。若待解析量达到解析槽数或待回传量达到上传槽数，窗口减半，最低为一。下载已占满、解析仍空闲且无待解析积压时，窗口按约一半的步长扩张到目标。缩窗不会撤销已保管任务。
5. 新领取需求从窗口扣除待下载数。重试任务排到其他就绪任务之后，保留原截止时间。心跳将 `retry_wait`、`download_queued` 和正在下载分开。GCP 保管模式允许已持有的续读在传输容量内恢复。
6. 逐件检查剩余磁盘与已有预留。云端角色对新分配额外保留 4096 MiB 工作盘底线和 64 MiB 写入余量。已有工作按真实剩余容量处理。这项磁盘保护独立于 Windows 内存滑块。

### 为什么仍有锁

SQLite WAL 支持并行读取。**同一数据库文件一次只能提交一个写事务**。多机可以同时下载不同任务。需要串行完成的是任务归属、许可成本、检查点、回执和结算版本等会改变后续决策的状态。

| 位置 | 原子操作 | 怎样减少等待或 I/O |
| --- | --- | --- |
| Hub 写入队列 | 领取和许可连接按序申请写入，跨进程由 SQLite 协调 | 普通扫描遇到竞争时在可续接位置让出。等锁较长且仍有竞争时返回 `writer_pressure` 与 `scan_pending` |
| 检查回执 | 在事务内重核租约、预算、Range 成员与幂等结果 | D135 将已结束许可的成本预读移到锁外，缓存缺项重新核对，只更新未对账行 |
| 大结果校验 | 按独立验证容量接收完成和审核数据 | 容量不足时提前退避，减少大正文占用连接和内存 |
| WAL | 保留 FULL 同步、自动检查点和持久回执 | 被动检查点按新增帧和读者阻塞调整间隔，最长 20 秒。跟踪 `frames`、`checkpointed`、`pending_frames`、`delay_s` |
| 期刊协调 | 发送端身份、分配、代次和 ACK | 每个发送端各自互斥，两个合格发送端可同时执行各自获准的轮次 |

实际磁盘效果需对照设备读写字节、队列、延迟、换页及每次成功交付的成本。把权威回执只存内存会破坏断电后重放的依据。


## 期刊调度

### 谁生成下一批版次

GCP 的通用 Catalog 面向来源文件任务。期刊有独立的生成器和数据库。Azure 的 `creeperman-source61.timer` 触发 [source61.py](scripts/d139/autosupply61/source61.py)，由 `step()` 根据剩余库存和 Windows 需求决定本轮是否检索。程序优先分配暂存页，再根据检索历史、馆藏和[回执反馈](scripts/d139/autosupply61/feedback61.py)选择下一页。D112 的 `gain112()` 用已核实的历史收益选择相邻页，未选中时继续原有选题、探索与重试。

生成器请求公开 IA 目录，校验检索结果和版期，排除受限、已预留和重复条目。它把版次 ID、系列、目录摘要和行号写入 `autosupply61/queue.sqlite3`。待分配条目留在 `shelf64`，云端读取 `editions`，Windows 接收 `win64`。云端的 `append61()` 读取已生成的版次并核对分配前缀。诊断断供时先看 `searches` 的状态、返回量和新增量，再看各分区库存、登记与签收。检索成功不代表 OCR 已取回，版次签收也不代表净 EED 增长。

### 谁领取并交付版次

[期刊协调与发送代码](scripts/d139/fleet/release139/periodical_fleet.py)通过私有管道交换结构化消息。Azure 常驻进程负责协调和启动本机发送轮次，AWS 1 用定时器触发独立发送，双方沿用原身份和 SQLite 历史。

1. **启动与对账。** [Azure 常驻入口](scripts/d139/fleet/azure/resident139.py)检查清单、文件摘要、路径、发送端身份和已确认批次。[AWS 调度入口](scripts/d139/fleet/aws/dispatch139.py)核对旧发送服务、保存的待发批次、暂停状态、内存与磁盘。旧工作有优先权时让出本轮。双方先排空未确认回执。
2. **分配。** 协调端验证计划与代码指纹。同一发送端持有独占锁，短时间的 `dispatch.lock` 保护登记。`BEGIN IMMEDIATE` 内先选择本端到期未确认任务，再考虑故障接管和新任务。不同节点不能同时拥有同一版次的当前代次。
3. **估算工作量。** `--limit 0` 启用自动估算。`plan114` 取最近 24 条轮次，筛选 1800 秒内可用的完成样本，综合每件耗时、成功率、超时、内存、磁盘和 CPU、I/O、内存的 PSI 压力。对端 360 秒内有有效样本时参与比较。无历史时先探测一件。预测以 90 秒处理轮次为基础，为末次传输留时间。URL 收益只轻微影响排序。
4. **并行。** 代码版本匹配且身份为 `aws61-a` 或 `az56-a` 时，两个发送端能同时持有主采集锁的共享模式。旧版或原主程序仍需独占。轮次在 `pipeline85` 记录 `claimed`、`granted`、`released` 和 `parallel139`。共享区间重叠仅证明获准时段重叠。
5. **逐跳读取。** 每次请求及重定向前核对租约代次、有效窗口和停止条件。元数据与正文读取保留各自的节奏反馈。读取的是可用的历史元数据和已有 OCR 正文，不能从下载件数推断跑了多少本地 OCR 页。记录版次、原文件、摘要、实际出现的 URL 和出处。
6. **失败与暂停。** 单项重试写该项的 `after_at`。HTTP 500 附带 0–60 秒的明确短期重试时，协调端只延长 `retry_until139`。401、403、429、503、明确停机头或识别出的限制页面触发共享停止。其他任务的普通失败不会被当作全站停机。
7. **确认。** 发送端先把待交结果写入本地 `done`。Azure 校验任务、来源定位、正文和摘要，在同一事务写 `jobs.ack`、删除对应租约、插入完成记录，再向收件箱发布。发送端比对返回摘要，成功后才填入本地 `batch` 并释放已确认正文。相同摘要重投返回原确认，冲突摘要拒收。
8. **接管与迟到。** `LEASE93` 为 4200 秒。接管要同时满足原发送端长期未见、租约到期、重试截止时间已过和历史归属约束，每轮最多接管一个。接管会递增 `epoch`。旧所有者的迟到结果按 `prior93` 和 `late93` 核对，不能覆盖当前 ACK。

Azure 收件与历史记录供原版召回程序读取。需要 GCP 上的基线、审核版本或 Hub 结果时，走受限只读查询。期刊程序里的 `settled` 消息表示发送端结束该轮传输，与来源结算器发布的净 EED 是两种事件。

## 恢复通知

[桥接实现](scripts/d122/bridge.py)由 SY2 单例运行，处理 AWS 1、SY2、GCP 的恢复队列。Windows 侧不同时启动另一份桥接。业务任务归属继续由 GCP Hub 决定。

1. Hub 在本地恢复记录和 outbox 中保存任务、代次、保管者与下一次可执行时间。桥接将符合范围的状态投影到 DynamoDB，通知不携带原件。
2. Lambda 对配置中的任务按分钟轮转检查。到期通知进入 SQS。未纳入轮转名单或没有云端通知的工作，仍由 Hub 本地到期检查覆盖。名单更新入口为 `refresh-cohort`。
3. 桥接逐队列长轮询，等待最多 20 秒，每批最多 10 条，消息可见性窗口为 240 秒。消费前后核对控制开关，`pilot`、`live` 与只观察模式行为不同。
4. `verify_many` 批量核对 `job`、`recovery_id`、`generation`、`worker` 和到期时间。可交接项写入对应 Worker 的 `d122-inbox`。交接使用文件刷盘、原子改名和目录同步。
5. 持久交接完成后才删除 `deliver` 消息。已被新版本替代的 `superseded` 可删除。`wait` 或 `unknown` 留待重试，畸形消息保留诊断。部分写入或删除失败后仍按同一身份重放。
6. Worker 读取提示后向 Hub 重新核对任务。SQS 可见性、业务租约和原件检查预算各有独立时钟。通知丢失不会自行授予或撤销读取权。

部署侧需核对实例角色、控制模式、实际队列和表容量。仓库里的模板及历史配额不能替代账号现场读数。详见 [桥接操作](scripts/d122/D123_BRIDGE.md) 与 [AWS 部署说明](docs/operations/D124_AWS_INFRASTRUCTURE.md)。

## 审核与结算

### 记录进入年度账本的条件

- **精确主机。** 以 `(exact hostname, year)` 去重。裸域、`www` 和不同子域分别处理。路径用户不扩展为主机，不猜测子域、不补写年份、不从 Common Crawl 引入候选。
- **可复核出处。** 保存原 URL、历史时间、原生版次、条款和逐条定位。索引或目录本身满足规则时可以使用。后来保存的原件按可验证的原生版次判断。普通网页外链、DNS、注册、邮件或正文中的年份不能单独赋予目标站某年度资格。
- **与基线同口径。** 内容质量标记用于诊断。共享模板、默认页等仍分别核对真实主机和时间。CDX 保留状态、MIME 与原记录。扩大查询范围后使用新范围身份。超时、截断、限流和完整空结果分开处理。
- **留待复核。** `evidence_gap` 表示缺少指定条件。优先在保留结果或原件中查找，缺少适用规则时保留待审版本。`source_evidence_workplan` 生成工作计划，计划行数和捕获假设均不计分。

### 不同格式的处理与计量

| 输入 | 可复核的处理动作 | 建议同时记录 |
| --- | --- | --- |
| 元数据、小页面、已有 OCR 文本 | 绑定版次、地址和原文件，保留字面 URL | 请求数、首包、正文 MiB、成功版次 |
| HTML、XML、JSON、WARC | 流式解析与出处保留。ZIP 中的 JSON 仅接受一次开头的 UTF-8 BOM | 解压后 MiB、记录数、截断或 CRC 错误 |
| PDF、WinHelp、MediaView | 读取文本层、原生正文或显示文本，验证结构和词典边界 | 页、成员、记录数、解析时间、未覆盖范围 |
| ISO、HFS、嵌套压缩容器 | 先定位目录和成员，记录物理段、Range 与缺口。混合 Rock Ridge 缺失名称时不猜路径 | 请求、有效字节、重复字节、成员覆盖、解压放大 |
| 扫描页 | 只有实际启用渲染与识别时才按 OCR 运行计量 | 页、像素、版面、推理与后处理耗时 |
| 差集、审核与结算 | 比对 B、A，按规则生成审核与增量回执 | 候选键、审核版本、批次、已结算净键与 EED |

新格式故障先定位到层级和偏移。保存脱敏最小复现，分别测试应恢复和必须拒绝的近似输入，复核摘要、定位、成本与覆盖缺口，再定向恢复受影响的任务。已有案例见 [JSON、ISO 与 WinHelp](docs/operations/D134_FORMAT_RECOVERY.md) 和 [Rock Ridge 与 gzip](docs/operations/D136_MEDIA.md)。

### 从待审结果到账本

设 `Q` 为本批已裁决合格的主机年度键，`B` 为冻结基线，`A` 为结算时最新累计已接受集合。净新增为 `Q ∖ (B ∪ A)`。按适用模型计算这些键的权重并保留证据与绑定版本。重复投递或同键多来源不能重复计入。

[结算器](src/creeperman/source_settlement.py)核对资料类型、权威身份、规则版本、审核结果和侧文件，遇到 SQLite 忙按现有退避重试，发布已审核增量与新版指针。`recorded` 与 `synthetic_fixture` 分库。不同历史报表的累计数只有在账本、模型、基线和快照一致时才可对比。

`source_queue export-review` 导出审核材料。`competition-export` 将核心年度、扩展年份、候选和证据分开保存。`settle` 或共享结算确认净增量。正式提交仍需独立核对官方口径和授权。可选的 Temporal 批处理、光盘专用消费者及研究策略循环见文末索引。


## 门户与内存

[Windows 门户](scripts/d139/portal/app.py)显示本机、AWS 1、SY2、Azure 和 GCP。门户有两套更新时间，需要同时看读数和时间戳。

| 数据 | 刷新和有效性 | 含义 |
| --- | --- | --- |
| 五节点采样 | 独立线程约每 60 秒启动一轮，单次远端探测超时 24 秒。150 秒以上标过期 | CPU、Linux I/O 等待、可用内存、磁盘、在途与角色状态。某节点超时保留缓存标记 |
| 服务心跳 | 同时检查 PID、`ready` 和约 75 秒内的心跳 | 过旧时先查进程、续租、读取和提交，避免把忙于 I/O 的消费者判作僵尸 |
| GCP 来源提交 | 最近 3600 秒按 `source_leases` 的 `committed` 与结束时间分组 | 每台来源消费者实际交付了多少项。查询走完成索引 |
| Azure 期刊 | 最近一小时分配、成功、完成、最后活动及完整轮次等待均值 | 门户的等待为均值。下文验收采用固定窗口的中位数 |
| 发现账本 | 正常约 180 秒刷新，异常约 60 秒重试，超过 1200 秒提示陈旧 | 校验范围、年度合计、版本与时间。`discovery only`、`submission_ready=false` 和 `qualified_eed=null` 不能当成正式贡献 |

### 预留 4 GiB 时程序做什么

1. 滑块经 [controller.py](scripts/d139/portal/controller.py) 取得本机门户锁。[budget62.py](scripts/d139/portal/budget62.py) 将 `reserve_gib`、`version` 和新 `revision` 写入 `memory-budget.json`，刷盘、替换并回读验证。
2. 可选范围从 3 GiB 到 `min(256, 物理内存整 GiB − 1)`，下限至少为 3。共享预算读取器缓存约 0.2 秒。读失败时保留上一次有效保护，首次读取失败时保守处理。
3. 使用该预算的本机采集程序按用户值与前台保护要求中较高者保留物理内存，同时检查系统提交余量。通道估算取两个余量的较小值，扣除 64 MiB 前台缓冲，每条通道预估 24 MiB，再结合当前传输上限。
4. 设置 4 GiB 表示希望采集在资源允许时逼近该余量。需求不足、提交余量不足、前台保护、上游等待或解析积压都会使空闲内存高于目标。它不强制填满 RAM，也不修改云端内存或云端磁盘底线。独立来源 Worker 还受自己的进程与传输预算约束。

门户的启动和停止只操作对应的本机采集控制路径。停止标记区分门户创建与外部创建，恢复时不覆盖外部停机要求。云端角色通过各自的服务管理器操作。

## 部署与排空

### 首次接入或接续已有环境

1. **准备资产。** 将原始材料、B、审计摘要、模型、累计 A 指针、规则、任务清单和各机状态目录放在部署侧。校验数据类型、版本和摘要。每个 Worker 使用稳定且唯一的 ID，重启复用本机日志。`work/` 与本地凭据不进 Git。
2. **确认网络。** 节点加入同一受控 Tailscale 网络。来源入口、转发、桥接、只读召回和期刊管道分别限制调用者和用途。服务令牌使用权限受限的文件。不要将令牌写进命令行、日志或 README。
3. **选择发布文件。** 先运行 `python scripts/d139/verify.py`。普通源码测试使用通用实现。复现旧节点的 Worker 时，从干净版本在独立目录应用一份角色差异，再核对 [worker.sha256](scripts/d139/roles/worker.sha256)。这些差异仅覆盖 `source_worker.py`。已应用的版本不能再次叠加，历史发布目录里的全套补丁也不能混用。
4. **启动顺序。** 先确认 GCP 的单一权威、存储和审核资产，再检查 Azure 转发、GCP 证据与结算服务。逐台恢复来源消费者，先对账已有任务，再放行新工作。SY2 确认唯一桥接持锁后处理通知。期刊按独立流程切换。
5. **逐机验收。** 核对实际加载文件、进程身份、心跳、领取和续期、最新有效读取、持久 ACK、审核回执和结算。旧进程退出与新进程就绪都要确认。没有样本的阶段标记无样本。

### 命令与参数

下列 Bash 模板展示各进程的职责。变量由部署环境提供，生产节点由服务管理器启动时不要再手工启动第二份。Hub 示例仅绑定回环地址，跨机使用已配置的受限入口。

```bash
# GCP 上的来源 Hub
python -m creeperman.source_hub --source-db "$SOURCE_DB" --state "$HUB_STATE" \
  --host 127.0.0.1 --port 8790 --token-file "$TOKEN_FILE" --inspection-slots auto \
  --reviewed-pointer "$REVIEWED_POINTER" --heartbeat "$HUB_HEARTBEAT" --stop-file "$HUB_STOP"

# 每台来源消费者分别执行。仅保管角色加 --custody-only
python -m creeperman.source_worker --hub "$HUB_URL" --worker-id "$WORKER_ID" \
  --state "$WORKER_STATE" --token-file "$TOKEN_FILE" --review-config "$REVIEW_CONFIG" \
  --slots auto --download-slots auto --upload-slots auto --result-delivery review_only \
  --heartbeat "$WORKER_HEARTBEAT" --stop-file "$WORKER_STOP"

# 唯一结算服务，配置绑定相同的权威、基线和审核版本
python -m creeperman.source_settlement --config "$NODE_CONFIG" --source-db "$SOURCE_DB" \
  --queue-state "$HUB_STATE" --heartbeat "$SETTLEMENT_HEARTBEAT" --stop-file "$SETTLEMENT_STOP"
```

- `--source-db` 指向发现库，`--state` 按角色区分，`--queue-state` 为对应 Hub 队列目录。各组件有自己的心跳和停止文件。`--validation-slots` 单独控制大结果校验容量，`--lease-seconds` 单独控制来源租约。
- `--result-delivery review_only` 在符合条件时交付审核材料，本地保留可复核解析结果。需要完整交付的环境选 `full`。重审用 `--rereview-only` 和指定的 `--job` 限定范围。`--drain` 用于处理队列直至排空，计划停机应使用该服务自己的停止机制。
- 对已托管节点，先查看以下状态。`source_queue` 直接打开本地队列，使用拥有该状态的环境。日常远程巡检优先用门户和认证状态接口。

```bash
python -m creeperman.node_supervisor --config "$NODE_CONFIG" status
python -m creeperman.source_queue --state "$HUB_STATE" --source-db "$SOURCE_DB" status
python -m creeperman.source_evidence_workplan --help
python -m creeperman.source_settlement --help
```

### 期刊与门户的现场绑定

- **期刊。** 在两端对应的 `fleet56` 下安装同一套 `release139`，保持文件原始字节。恢复既有计划、主程序、发送端身份、收件箱、旧版校验资产及私有传输。先运行 `python -IB scripts/d139/fleet/release139/periodical_fleet.py verify`。它只核对程序和传输依赖。安装后在正确的工作目录用 `resident139.py check` 进一步核对历史与注册库。
- **受限入口。** [serve139.py](scripts/d139/fleet/serve139.py) 中两个地址占位符未配置时直接拒绝执行。部署时将它们绑定到经确认的 AWS 1 和 Azure 内网地址，再计算渲染后脚本的摘要。强制命令只接受 `fleet61` 和对应发送端身份，沿用固定来源、主机指纹、禁止交互终端和转发的限制。先暂停新轮次、等旧轮次交接完成，更新协调端及受限入口，通过探测后再启用 AWS 定时器。两端代码不匹配时不能按新版并行验收。
- **门户。** 安装 Windows OpenSSH 与 Tk，为 `creeperman-aws`、`creeperman-sy2`、`creeperman-azure`、`creeperman-gcp` 设置固定内网目标、身份和可信主机指纹。公开版使用 SSH 别名统一读取，不分发私钥或站点的 known_hosts。`CREEPERMAN_ROOT` 指向本机项目根，`CREEPERMAN_CONTROL_ROOT` 指向已有的采集控制目录。核对 `probe134.py` 中的权威工作目录与现场布局。节点探测与期刊受限入口用途不同。
- **既有本机控制资产。** 本机启停需要对应的 `memory_guard_v14.py`、`policy61.py`、`version131.json` 及其绑定文件。发现账本刷新还依赖 `active_report`、既有版本清单、查询脚本与本机召回模块。配置齐全后用 `python scripts/d139/portal/app.py` 打开门户。缺少站点资产时仍可运行离线测试，不能把缺失的真实数据补成零。

### 正常停机与恢复

先暂停新领取或定时触发，等待进行中的工作提交、形成检查点或退回恢复队列。保持续租、回执和 Hub 可用，最后再停权威服务。SY2 桥接收到停止信号后让已开始的交接结束。核对没有活跃旧写入者，复用原状态目录和身份启动，先重放未确认交付，再恢复新任务。若迁移权威存储，按 [迁移核验步骤](docs/operations/D124_HUB_MIGRATION.md) 保证只有一个写入者。不要在活跃 WAL 上直接复制单个主库文件。

## 验收与排障

### 期刊上线对照

北京时间 2026-12-19，切换前窗口为 22:52:50–23:07:50，切换后为 23:15:10–23:30:10。两个窗口各 900 秒。按 `done.at` 落入窗口、`outcome='ok'` 且同版次 `jobs.ack` 已存在计数。失败但已确认的回执单独统计。

| 指标 | 切换前 | 切换后 |
| --- | ---: | ---: |
| AWS 1 成功版次 | 57 | 86 |
| Azure 成功版次 | 42 | 70 |
| 成功合计 | 99 | 156 |
| 含失败的已确认回执 | 105 | 165 |
| 完整采集轮次 | 13 | 19 |
| 分配后等待中位数 | 33 秒 | 0 秒 |
| 分配后等待最大值 | 102 秒 | 0 秒 |
| 两端获准区间交集 | 0 秒 | 304 秒 |
| 控制器记录的压力事件 | 10 | 19 |
| 超时 | 2 | 0 |

成功件数在此窗口增加 **57.6%**。等待和重叠只计起止均落在窗口内的轮次，时间分辨率为 1 秒。核对时当前租约与任务归属不一致数为 0。任务大小、压力事件和上游响应会影响短窗，不外推全天结果。

复核成功件可在期刊登记库的只读连接上执行以下参数化查询。`:start`、`:end` 表示同一时区换算出的 Unix 秒，采用左闭右开窗口。

```sql
SELECT j.node,
       COUNT(DISTINCT j.id) AS acknowledged,
       COUNT(DISTINCT CASE WHEN d.outcome = 'ok' THEN j.id END) AS successful
FROM jobs AS j JOIN done AS d ON d.id = j.id
WHERE d.at >= :start AND d.at < :end AND j.ack IS NOT NULL
GROUP BY j.node;
```

**来源链另行统计。** 同日晚间另一个 15 分钟窗口，AWS 1 和 SY2 分别有 772 次和 751 次 HTTP 206，SY2 约读取 74 MiB，本机目录请求出现 67 次连接超时。后续门户快照中 GCP 的 I/O 等待为 59.0%。当时检查的来源结算账本为 12 条、1.2821 EED，该轮观察到的净增为 0。历史批次按其自身账本与基线解释，不能把以上读数相加。

### 每次优化都应保留的对照

- **有效工作。** 对同一任务跨租约累加实际占用时段，分出读取、等待和解析。已持久延期且释放租约的等待单列。统计重复读取的字节与比例。
- **分阶段延迟。** 拉取和持久 ACK 分别报 P50、P95、样本数及超时数。另报许可往返、首包、正文、审核排队和 ACK 到结算的时长。无样本不填零。
- **资源。** 按节点采集 CPU、可用内存、换页、PSI、I/O 等待、设备队列、完成读写延迟、磁盘余量和实际可领取预算。标记冷启动、缓存预热和服务切换。
- **结果。** 分开报告发现键、成功版次、来源提交、已裁决净键和已结算净 EED。单位时间净贡献取同一账本相邻快照之差。高 CPU 或高请求数本身无法证明提速。

| 现象 | 先查什么 | 处理方向 |
| --- | --- | --- |
| CPU 低、任务很多 | `claim_state`、游标、保管限制、可领取字节、待解析和待上传队列 | 区分找任务、等截止时间、磁盘不足和下游积压，按阻塞阶段调整 |
| SY2 在读但每小时提交少 | Range 区间、新增字节、累计预算、成员覆盖 | 检查大镜像的实际前进量，将分段吞吐与完成份数分列 |
| 心跳变旧 | 进程 PID、主循环、子进程状态、最近许可、续租与读取 | 区分忙于 I/O、父进程未回收的僵尸和真正失去进展。先保存状态再排空 |
| Hub 慢，GCP I/O 等待高 | `slow_writer`、写锁等待、WAL 未完成帧、长读事务与换页 | 分辨检查回执、重查、领取和结算的成本，检查时避免全表反复聚合 |
| HTTP 400 或重复恢复 | 脱敏响应正文、请求身份、许可状态、已结束成本和检查点 | 先确认确定性拒收还是传输结果未知，核对原回执与代次后再恢复 |
| 期刊互等 | 两端版本、旧主程序锁、`parallel139`、`provider_stop` 和 `retry_until139` | 识别独占回退、正常退避或未交接轮次。不能手工删除活跃锁来提速 |
| 有候选但净增为零 | 年份证据、来源规则、审核版本、B/A 命中、结算回执 | 优先重审可复用材料，按缺口安排补证，禁止将候选权重直接入账 |

## 代码与历史

| 主题 | 代码与操作说明 |
| --- | --- |
| 发现与来源调度 | [发现工作流](docs/SOURCE_DISCOVERY_CRAWLER_WORKFLOW.md) · [队列](src/creeperman/source_queue.py) · [多来源部署](docs/STREAMING_DEPLOYMENT.md) |
| 来源控制面 | [动态检查](docs/operations/D126_INSPECTION.md) · [写入顺序](scripts/d127/README.md) · [I/O](scripts/d128/README.md) · [回执预读](docs/operations/D135_REPORT.md) · [退避](docs/operations/D137_TASK.md) · [窗口](docs/operations/D138_INSPECTION.md) |
| 期刊与门户 | [发送程序](scripts/d139/fleet/release139/periodical_fleet.py) · [并行测试](scripts/d139/fleet/test_parallel139.py) · [遥测](scripts/d139/portal/probe134.py) · [仪表盘](scripts/d139/portal/dashboard.py) |
| 审核与结算 | [基线口径](docs/BASELINE_PARITY_ADMISSION_2026-12-11.md) · [节点审核](docs/SOURCE_LOCAL_REVIEW_2026-12-03.md) · [补证](docs/operations/D124_EVIDENCE_WORKPLAN.md) · [结算实现](src/creeperman/source_settlement.py) |
| 其他执行模式 | [本地操作手册](docs/HANDOFF_LOCAL_AGENT.md) · [Temporal 与本机节点](docs/LOCAL_NODE_DEPLOYMENT.md) · [策略循环](docs/COMPETITION_RSI_LOOP_2026-11-29.md) · [解析规则工厂](docs/PARSER_RULE_FACTORY_2026-12-07.md) |
| 历史资料 | [原 README 与专题索引](README.pre-D139.md) · [工程基准](audit/engineering/README.md) · [资源分配模型](docs/operations/D125_ALLOCATION_MODEL.md) · [竞赛资料](docs/competition/) |

历史文件保留编写时的机器角色、版本与验收口径。排障时先确定正在运行的代码、表结构和角色，再选取适用的操作步骤。
