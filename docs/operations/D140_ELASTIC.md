# D140 弹性采集与 STOP 试点

这份增量手册配合[双链运行手册](D140_RUNBOOK.md)使用。现有 Frontier 管理任务、租约和来源授权，Windows 负责 B/A 审核、结算和冷备。新增的部署、成本和试点核查命令在各角色本机运行。Worker 继续主动领取，注册接口不对网络开放。

## 1. 升级次序和兼容边界

1. 用已验收的 wheel 和独立的依赖环境部署。校验外部发布收据中的 SHA-256。相同的包版本号不代表相同发布。无需让云机访问 Git，也不从运行中的分支更新。
2. 保留 Frontier 状态库、发现与补货游标、Worker 的原持久 Outbox、Windows Inbox 和冷备。升级前使用原备份程序取得一致快照，保存实际路径、配置与旧 wheel。SQLite 正在写入时不要只复制主文件。已移交的历史预约与来源余额继续生效。旧待审及 WARC/ARC 不回填。
3. 先升级 Windows 接收端并配置 `reader_directory`，保留 `readers`。再升级主控及使用同一库的服务，随后逐台升级常驻 Worker。旧静态角色在弹性配置关闭时仍可按原方式工作。为某台静态机启用画像前，确认它已经能报告内存和共享盘空间。旧客户端不报告可用内存时，不能承担明确需要内存预算的任务。
4. 先将文件压缩协商、B 探针及地区排序保持关闭。核对原有领取、交付、ACK、清理和审核闭环，之后独立启用每个试验。以下命令均以隔离运行环境下的 `python` 为例。命令参数相对于工作目录，角色 JSON 中的资源相对于配置所在目录。
5. 第一次登记前，确认新节点经 Tailnet 到主控的 TLS 连接，以及 Windows 到该节点的读取连接已获许可。已有其他节点的规则不会自动覆盖新地址。部署工具不改防火墙、ACL、IAM 或磁盘挂载，不开放公网。私钥留在生成它的节点，配置、令牌、云清单和登记包只放在受控目录。

### 主控与消费者的增量字段

下列片段合入既有 Frontier 配置的 `frontier` 对象。将 `WHEEL_SHA256` 换成已核验的 64 位小写十六进制摘要。`profiles` 可为空，原静态 Worker 与发现身份仍登记在 `workers` 中。

~~~json
{
  "elastic": {
    "releases": ["WHEEL_SHA256"],
    "profiles": {},
    "memory_bytes": {},
    "observe_paths": false,
    "affinity": false
  }
}
~~~

静态 `profiles` 以已有节点 ID 为键，值含 `node_id, cloud, region, zone, instance_id, storage_identity, reader_identity, sustained_vcpu, memory_total_bytes, memory_reserve_bytes, capabilities, provisioning, termination_action`。常驻机使用 `regular` 和 `NONE`。能力应与原配置相同，实例、磁盘和读取身份不可与其他机器重用。现场硬件或地理信息缺失时保留未知。只有明确的来源授权涉及地区时才配置 `provider_regions`，例如将某个来源映射到允许地区列表。同时填写 `authority_region`，供主控本机执行目录探查时校验。空列表代表没有获准地区。未配置地区准入的来源不受此项约束。

在 Windows 消费端顶层配置 `"reader_directory": "private/d140-readers"`。登记工具可自动安装私有读取包。取件时经消费者身份向现有 `list_pending` 查询端点，只接受与本地批准包一致的节点、实例、盘、读取身份、数据类别、Tailnet 字面地址、端口和 TLS 证书摘要。任务和心跳都不能指定下载 URL。地址改变要经可信部署工具更新批准包和登记代数，所有权不变。

## 2. 第一台已启动的 GCE Spot

### 准备工作

使用运营方已批准并已启动的 STOP 实例。上游[说明了 Spot 的停止、持久盘和容量语义](https://docs.cloud.google.com/compute/docs/instances/spot)。关机通知只能尽力送达，不能把保全依赖放在关机脚本中。停止后仍需核算保留磁盘的成本。登记工具核对已挂接、可写且为 READY 的持久盘，另外报告删除虚拟机时磁盘是否会随之删除。不要删除仍保管未交付数据的实例或磁盘。

计划对应单台机器的不可变 ID。实例名和盘名不足以标识原件保管人。通过可信管理环境读取实例、盘及机型清单。内存来自 [machineTypes](https://docs.cloud.google.com/compute/docs/reference/rest/v1/machineTypes) 的 `memoryMb`。依据 [E2 规格](https://docs.cloud.google.com/compute/docs/general-purpose-machines)，e2-medium 按持续 1 vCPU 记账。其他共享核规格若无法推导，计划须显式给出经核实的 `sustained_vcpu`。

下面是用于说明字段的合成示例。地址、ID、预算、时间戳、分区及摘要均需换成已核准的实际值。`partition` 为 0 表示整盘文件系统，1 表示第一分区。设备由 [GCE 稳定符号链接](https://docs.cloud.google.com/compute/docs/disks/disk-symlinks) 和磁盘附件的 `deviceName` 推导。真实节点会比较块设备与 Outbox 所在文件系统，不能只复制一份标记。示例不为任何实例授权。

~~~json
{
  "target": {
    "project": "project01", "zone": "us-west4-a", "instance": "example-pilot",
    "instance_id": "2026", "disk": "example-collector", "disk_id": "1234",
    "node_id": "example-worker", "data_kind": "synthetic_fixture"
  },
  "capabilities": ["cdxj", "periodical", "text", "html", "tei", "pdf"],
  "reader_identity": "read-example",
  "memory_reserve_bytes": 268435456,
  "outbox": {"soft": 2147483648, "hard": 4294967296, "reserve": 1073741824},
  "expires_at": 0, "partition": 1,
  "address": "100.100.1.2", "port": 8444,
  "controller": {"address": "100.100.1.1", "port": 8443},
  "release_sha256": "WHEEL_SHA256"
}
~~~

真实环境使用 `recorded`，测试使用 `synthetic_fixture`，两者的目录、凭据、收据和账本完全分开。有效期使用 UTC Unix 秒。自定义 `limits` 必须同主控和 Windows 接收端一致。可按部署设置真实 `agent`。`pdf` 用于已准入的文本成员，期刊走 OCR。ISO 与 ZIP 目录用 Range 定位目标成员，网页年份不得由文件时间或 PDF CreationDate 推断。

### 准备三方材料

所有命令以已核验的私有输入为准。在 Worker 生成私钥和读取服务证书，证书的 IP SAN 必须覆盖实际 Tailnet 地址。只把公开证书传给受信任部署端。部署端需有主控的 CA 证书和批准的 wheel。装有受信管理凭据的机器可以用 `--read-gcp` 代替下面的 `--instance ... --disk ... --machine-type ...`。该选项仅针对 `recorded` 的指定目标执行三次 describe，不建立实例，也不保存完整云元数据。

~~~sh
python -m creeperman.d140.pilot --plan plan.json --instance vm.json --disk disk.json --machine-type type.json \
  --certificate reader.pem --ca control-ca.pem --wheel creeperman-0.2.0-py3-none-any.whl \
  --output private-packet --install-reader consumer.json
~~~

若部署端不在 Windows 上，省略 `--install-reader`，仅把 `reader.json` 通过受控通道交给 Windows，再在 Windows 上执行下一条命令。整个 `private-packet` 含两套独立凭据，不能作为日志或公开附件。Windows 上应通过 ACL 限制到对应运行账户。跨端文件传送不改变既有网络授权。

~~~sh
python -m creeperman.d140.deployment install-reader --config consumer.json reader.json
~~~

* Worker 只拿 `worker/`。把该目录放在计划对应的持久卷上，在其下创建 `outbox/`，把原私钥以 `reader.key` 放到此目录的配置文件旁。升级和换地址时保留原 Outbox 及其持久日志。不要用空目录替换旧状态。安装匹配 SHA-256 的 wheel，运行环境使用已验证的 Python 3.11+ 和所选适配器依赖。轻量路径需要 `d140` 依赖，原件格式按根目录 `pyproject.toml` 的 `source`、`media`、`linear` 等安装。未用到的完整光盘解析器不必申报。校验程序会检查发行文件、持久盘设备号、读取密钥和 IP SAN、控制端信任及本机可用解析器。
* Frontier 仅拿 `frontier.json`，内含登记资料、令牌摘要和文件服务证书摘要。核对 `generation`，首次登记使用 0。主控启动时须已经加载该 wheel 的批准摘要。登记后不需要重启主控。
* `receipt.json` 是部署端核对用的准备记录，不能证明已挂载、已开机、已抢占、已交付或有收益。

~~~sh
# 从 Worker 的持久配置目录执行，使用单独的运行环境
python -m pip install --no-index --no-deps --force-reinstall ./creeperman-0.2.0-py3-none-any.whl
python -m creeperman.d140.deployment verify-worker --config worker.json

# 从主控执行
python -m creeperman.d140.deployment enroll --config controller.json --expected 0 frontier.json

# 以下两个 Worker 进程独立托管，各启动一个
python -m creeperman.d140 --config worker.json serve
python -m creeperman.d140 --config worker.json work --continuous --pause-file PAUSE --stop-file STOP
~~~

若使用系统服务，应依赖对应文件系统及 Tailnet 就绪，在启动时再次执行 `verify-worker`。工作进程负责领取、持久化和上报，读取进程仅提供可发布文件。业务暂停用 `PAUSE` 或主控的 drain，让在途报告、ACK 和清理仍可继续。`STOP` 使循环退出。首包必须实际通过 Windows 的 `pull` 和原有证据验证。TLS 预检不代表实际跨机连通。

## 3. 资源与网络调度

* `memory_bytes` 的键为格式或合同名，值为可信配置的字节预算。取任务显式值、格式值与合同值中的最大值。给已入队任务补充预算时只调高原预约，不改变原件、范围和解析器版本。在有画像却没有测量时，使用双方约定的解压窗口作为暂定预算。这一估计不保证进程峰值。按目标机型及真实输入分布校准，保留操作系统余量。`scripts/benchmark_d140_working_sets.py` 只给出隔离夹具进程的观测峰值，不能直接当作所有输入的上界。
* 节点报告当前物理内存余量和 Linux cgroup v2 各级限制。主控取登记总量与观测值较小者，扣除较大的安全预留、未结束租约以及本次已分配工作集。Worker 执行前重查。可用空间同时受 Outbox 软硬水位、在途预留、临时空间和共享盘实际剩余空间约束。一个小成员的需求由成员大小和解析合同确定。
* 新节点完成有效领取请求才计入补货容量。暂停、资源不足、过期、退出派单、版本不合或离线超时的观测不能授权新发现。已明确配置的 `max_pending` 继续生效，原自动值随在线节点数量适配。文本成员按单机能力补货。首次目录探查中已经找到的其余成员按原路径、长度和强 ETag 保留，后续可使用已登记的目录，不重取目录字节。首次探查本身仍有 Range 和目录遍历边界，不代表对每一层目录的完整扫描。
* 单一 Provider 共用 HTTP 授权、额度、明确访问规则、冷却和 Retry-After。原件解析与 HTTP 阶段可独立推进。未知网络成本保守计入，恢复不可重新使用旧授权余额。地区和云厂商均不增加额度。不会因 IA 之外的来源短时没有合格候选而推断其永久优先级。
* 第一次现场对照在相同的节点画像下先打开 `observe_paths`，并保持 `affinity` 关闭。主控在同一候选池和同一收益模型下保留原选择与网络建议，仍按原策略派发。不会额外取件、推进探索计数或把假设的变化当作实测收益。两项同时为真时会实际使用软排序。切换前后都保留配置和实测时段。
* `affinity: true` 启用软排序。基于成功请求的响应头耗时与每字节正文耗时，在同一来源路径估计串行请求时间。只在当前领取者可接、同等生产优先级与收益条件的任务间比较相对节约。保管复用、有限探索、FIFO 轮次和公平保护优先。其他节点须有新鲜、匹配版本且资源足够的领取记录。冷启动或计时不可靠时沿用原顺序。该算法只做当前领取者的局部选择。
* 验证时固定来源、任务集合、顺序、请求授权和证据摘要。分别比较网络服务、入队、领取、Outbox、报告和端到端时间。`scripts/benchmark_d140_affinity.py` 使用本机回环并注入延迟，不能替代跨云试点。不要从任务包数量外推净 EED。

以 Unix 秒指定半开区间，读取两种模式下同一 Provider、解析合同、格式、解析器版本、模型和策略的对照。只统计已启用观测的新尝试。区分建议改派、实际改派、回退、实测请求和缺少计时的任务。输出 `truncated=true` 时按时间拆分窗口，不将截取的近期样本解释为完整区间。两个模式都有计时只说明数据可读，同种来源仍可能有不同的文件大小和请求形态。报告只作诊断，不自动修改策略。

~~~sh
python -m creeperman.d140.path_report controller.json paths.json --begin BEGIN_EPOCH --end END_EPOCH --limit 512
~~~

## 4. STOP 恢复与账单

管理器只考虑已经登记、因抢占而停止的同一台实例。它不会创建、删除、主动停止实例或替用户配置费用上限。对照 [Spot 事件说明](https://docs.cloud.google.com/compute/docs/instances/create-use-spot)、[区域操作字段](https://docs.cloud.google.com/compute/docs/reference/rest/v1/zoneOperations)和 [gcloud 操作列表](https://docs.cloud.google.com/sdk/gcloud/reference/compute/operations/list)核实 `compute.instances.preempted`、所在区、目标的不可变 ID、前次启动、停止及操作完成时间。仅有 `TERMINATED`、心跳中断或历史抢占不能推断本次停止原因。

独立审批文件 `approval.json` 顶层含 `target` 内的八个目标键，以及以下字段。不要把目标放在嵌套对象中。

| 字段 | 含义 |
| --- | --- |
| `desired`、`allow_restart` | 期望 `running` 或 `stopped`，另加布尔重启许可 |
| `approved_by`、`valid_until`、`release_sha256` | 责任人标识、有效截止时间、允许的发布摘要 |
| `currency`、`limit_micros` | 三个大写字母的币种和累计额度，均按百万分之一货币单位核算金额 |
| `reservation_micros` | 预留至本次审批截止时的计算、盘、网络和恢复费用 |
| `retry_seconds` | 仅在确认容量不足且场景仍获批准时采用的重试间隔 |

账单文件 `meter.json` 仅含 `target` 对象、`currency`、`through`、`valid_until`、`evidence_sha256` 与 `actual_micros`。`through` 为累计账单覆盖的截止时刻，摘要绑定实际账单凭证。预留和实付对象各含 `compute, disk, network, recovery` 四个非负整数，免费项必须有结算依据。按同一实例和盘的累计口径导入。税费、抵扣、跨区传输及共享免费额度在账单归集端统一处理。不要按每台机重复计免费量，也不要把价格预估当成实付。管理器依赖受信审批文件和账单导入，不能独立验证账单出具人。

~~~sh
# 默认只检查云状态，更新本地管理账，不触发付费启动
python -m creeperman.d140.spot manager-state approval.json meter.json --frontier-config controller.json
~~~

仅在单独授权启动、确认预算和角色权限后，才可在同一条命令后附加 `--execute-approved`。每次运行只做一轮判断。实付、尚未确认的启动和本次预留均计入额度。启动前再次检查审批、登记代数、同一盘和同一抢占事件，先持久记账，再发起启动。未知结果保留收费预留并等待独立核对。主动停机前先将期望状态改为 `stopped` 并禁用重启。停机意图、预算耗尽或审批过期都会阻止新重启，但不会终止已经运行的机器。磁盘的持续成本也要纳入下一次账单。不要删除 `manager-state` 来清除未知尝试。

### 现场验证同盘恢复

此流程针对一个明确样本。仅在获准的试点窗口取证，保持时钟同步。选取已经上报而尚未 ACK 的批次，在第二次取样前保留其未交付状态。不要为了演练而中断其他节点的结算。采样程序以只读方式访问角色数据库，将核验材料写到单独的私有文件。避免故意制造抢占，模拟事件与自然抢占分列。

1. 在已核验的 Linux Worker 上使用 `sample`，将 `before.json` 留在安全位置。默认一个包，`--limit` 可选择样本数。不包含原文或凭据。记录本次尝试发放前的累计账单。
2. 实际停止后保留可信控制端导出的 `stopped.json`、`disk.json` 和同一生命周期的区域操作数组 `operations.json`。授权恢复后导出 `running.json`。在原持久路径、原实例及原盘重新运行 Worker 校验，再由 `--before` 精确重读同一批次。
3. 恢复该节点的正常取件。Windows 在验收文件仍保留时调用 `received`，核查规范压缩帧、物理证据和持久回执。主控等到实际 ACK 与清理完成，再使用 `verify`。此处 `target.json` 是计划内的八个目标键形成的对象。

~~~sh
# Worker 在重启前、后分别运行
python -m creeperman.d140.spot_audit sample worker.json before.json --limit 1
python -m creeperman.d140.spot_audit sample worker.json after.json --before before.json

# Windows
python -m creeperman.d140.spot_audit received consumer.json delivered.json --before before.json --after after.json

# Frontier 主机
python -m creeperman.d140.spot_audit verify controller.json result.json --before before.json --after after.json \
  --delivery delivered.json --target target.json --stopped stopped.json --running running.json \
  --disk disk.json --operations operations.json --meters begin-bill.json end-bill.json
~~~

两次 Linux boot ID 的摘要必须不同，实例、磁盘、部署身份、版本和样本清单必须一致。核对登记历史、云停止时间、后续启动、Windows 文件摘要、物理记录数、ACK 收据和清理时间。两份累积账单要覆盖最早发放至最后清理，输出仅为该账单区间的费用差额。暂时缺账单时可省略 `--meters`，结果为 `billing_pending`。补齐后使用新的输出文件。`witnessed` 只覆盖本次抽样，不能证明所有其他包都恢复，也不代表审核结算或边际 EED。若取件早于第二次取样，按正常交付记录处理，不能补造重启后样本。`scripts/drill_d140_stop.py` 的六处进程强退仅验证同一路径上的日志恢复。

## 5. 可逆传件与冻结 B 试验

常规交付路径保留原始压缩帧。仅对物理行 CDXJ 试验下列两种附加方式，按接收端、读取端的顺序启用。所有模式最终都要重建原帧、核对原摘要、物理覆盖与原始行，运行已有证据验证器后才允许 ACK。编码库版本不匹配也可能导致还原失败，此时回退原包。未知年份、原始记录和来源线索均不因 B 命中而删除。

* **只传可还原的物理行**。消费者的 `inbox` 增加 `"allow_compact": true`，对应 Worker 文件服务的顶层增加 `"transfer": {}`。双方任一未启用时使用原交付方式。压缩能力由文件服务协商，采集和主控不查询 B。
* **选择性 B 查询**。先用独立只读副本核对 Windows 导出的 `authority`、年度文件、审计与模型。在隔离目录执行下面的准备与复测。`b.json` 包含 `data_kind, baseline, model, audit, authority, index`，可选 `limits`。`prepare` 会在指定目录按需建立精确索引，`check` 和 `serve` 不自动建索引。服务独立于主控，使用自己的 `listen.host, port, token_files, cert_file, key_file`，仅在地址与网络权限另行获准后使用。不要在运行该试验时向主控赋予 Windows 写账权限。

~~~sh
python -m creeperman.d140.probe --config b.json check
python scripts/benchmark_d140_probe.py b.json retained.cdxj comparison.json
~~~

Worker 的 `transfer` 若启用查询，则提供 `service` 对象（`origin, token_file, ca_file`）、`authority` 和按字节计算的 `overhead`。Windows 的 `inbox.probe_authority` 必须等于冻结摘要。服务端只对规范化、带年份的精确主机键查表。保存版本、范围、物理行数、命中掩码、请求及响应体字节、耗时和重建收据。查询失败、无节约或证据校验失败走原包。查询重试和未确认请求分别记录，不能按零消耗估算。Windows 仍用完整 B/A 和最新规则审核，云端命中不能改变入账结论。

对照应同时报告原包、物理行压缩、查询加混合证据三条路径。后者的总量包括请求和回包。必须在同样输入下比较，计入传输层、CPU、索引 I/O 和主控等待，不应只与最昂贵的原包比较。没有独立收益证据时保持远程查询关闭。

## 6. 快照、审批与边际收益

~~~sh
python -m creeperman.d140.portal snapshot controller.json snapshot.json --limit 512 --age 60
python -m creeperman.d140.portal render snapshot.json fleet.html
python -m creeperman.d140.portal review-request snapshot.json request.json --max-age 300
~~~

`snapshot` 只读最近有限次尝试和对应的批次，默认 512、最多 10000。配置和输入不变时在指定秒数内复用本地缓存。`--bill meter.json` 可重复附加逐节点已核实的累计账单。账单覆盖期与任务样本窗口不同，不能直接相除。`render` 可重复附加 `--experiment comparison.json`，只接受同一数据类别。离线 HTML 不含云管理接口。历史及合成快照仅用于查看。有效的现场快照只能导出单节点的试点、扩容、退出或核查申请，`review-request` 只产生待复核状态。

结算数据按[运行手册](D140_RUNBOOK.md)的 `feedback` 和 `learn` 流程导入。没有 Windows 审核回执的任务不当作零收益。计算边际收益需把以下四个不重叠窗口预先冻结，持有经独立审阅的规范计划摘要。由运行者和复核者明确成本口径、来源结构、同等供给条件和目标收益，避免将一次来源质量变化误归因于增机。

| 窗口 | 要求 |
| --- | --- |
| `control` / `trial` | 等时长，试验组只增加一个实际交付的目标节点 |
| `holdout_control` / `holdout_trial` | 更晚的第二次独立对照，保留同样的常驻机集合 |

计划对象包含 `data_kind, node_id, operator, reviewer, frozen_at, minimum_eed_per_currency, windows`。各窗口对象均含 `begin, end, nodes`。使用 D140 的 `common.fingerprint` 对规范 JSON 计算 SHA-256，由独立记录保存摘要与冻结时间。费用文件以四个窗口名为键。每个值含 `begin, end, nodes, currency, actual_micros, bill_sha256, data_kind`。节点名按字典序排列，提供全队四项已发生费用。每个窗口需要独立账单依据，缺项、未知请求、跨窗未完结租约、来源版本不一致或审核未完成时无法给出放量建议。

~~~sh
python -m creeperman.d140.portal compare controller.json plan-windows.json statements.json comparison-cost.json \
  --plan-sha256 APPROVED_DIGEST
~~~

每组以全队净 EED 差额除以全队实际费用增量。费用增量非正时不构造无穷收益率。首次与留出对照均达到事先批准的条件才建议评估再增加一台。两组都没有增益且都更贵才建议评估退出，其他可比情形维持原状。该工具不执行云操作，不会按 B 新颖率封停来源，也不会替代独立复核。

## 7. 暂停、退役与回滚

先禁止管理器重启。用登记返回的当前代数执行 `drain`，新任务不再分给该节点。保留文件服务及原凭据，让它完成在途报告与 ACK 的清理确认。核查未决尝试、节点专属任务、保管原件、未清批次和未知费用。`revoke` 仅在保管责任解除后使用，撤销不可逆，不能拿同名新实例接管原 Outbox。

~~~sh
python -m creeperman.d140.deployment drain --config controller.json --expected 1 example-worker
python -m creeperman.d140.deployment revoke --config controller.json --expected 2 example-worker
~~~

尚未撤销时可携同一实例、盘和读取身份的合格登记资料重新 `enroll`。变更地址、轮换令牌或续期时同步三方资料，使用当前代数。已经过期时先续期再交付，不要删除本地日志或重建空状态。门户与排序可独立关闭。传件试验回滚先停止 Worker 端压缩协商，再关闭 Windows 试验开关。没有动态节点工作、已确认所有新增预约和响应兼容且未发生新账本写入时，方可回切冻结的软件版本。已有新业务写入时保留新控制面读完在途记录并向前修复，不使用旧快照覆盖新收据或已发生的来源成本。

## 8. 本地复核

~~~sh
python -m pytest -q tests -k d140
python scripts/benchmark_d140_working_sets.py --output work/working-sets.json
python scripts/benchmark_d140_affinity.py --rounds 6 --pairs 6 --output work/paths.json
python scripts/benchmark_d140_supply.py --objects 2500 --confirmed
python scripts/drill_d140_stop.py --output work/recovery.json
~~~

夹具可验证可重复行为、协议和故障恢复。真实网络性能、现场持久挂载、抢占、实际费用与 Windows 权威净 EED 单独验收。保留样本、成本起止凭据和独立复核记录，避免把同一输入的不同编码结果相加。
