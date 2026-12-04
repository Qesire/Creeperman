# 原件空间、节点交接与消费恢复

> 2026-12-04 更新：已完成消费的原件默认在结果提交后释放，包括最后一份副本；不再为保留它而跨节点搬运。下文保留当时的故障与实现记录，当前保留策略以[原件消费后回收](SOURCE_RETENTION_2026-12-04.md)为准。未完成任务的空间交接仍适用。

## 依据与本次交付

本轮针对用户回报的 `d588163` 运行状态修复仓库。下列数字来自用户在生产节点的检查，本次没有登录三台机器重新测量，也没有部署、重新下载生产原件或改变权威账本。

Azure 约有 31 GB 原件缓存，磁盘仍余 18.3 GiB，但 43 个 TAR 租约几乎预约了全部剩余空间，worker 可准入空间仅约 4.3 MiB。这里的“磁盘剩余”和“可准入空间”是不同量：已承诺给在途任务的字节仍在磁盘空闲区内，却不能再分给解析工作区。仅等下载完成也不会自然释放空间；预约只是被实际落盘的原件替代。

Windows 约有 124 GiB 空闲，但报告中有 3 次 `WinError 10060`，另有 3 次标为 ARC 的响应正文实际为 HTML 占位页。Azure 已确认相似原件可取，尚未证明 Windows 失败的**同一个 URL、同一个文件版本**能在 Azure 成功取到。不能因此把 Windows 的全部失败归因于出口，也不能认定换节点必然成功。

年度证据同时存在独立缺口：7 份新 parser profile 的 10,062 条观察虽然都有日期，却全部在 1996—2001 核心年之外，其中 7,950 条还明确是引用。旧 profile 的缺失仍是未知。当前没有新增合格 host-year 或 EED，累计权威账本仍为 490 条、317.1713 EED。这里的零结算不能从“服务 active”或“原件已下载”推翻；也不能外推为整个来源族、未解析包或其他版次都无用。日期与来源范围诊断见[来源生产率说明](SOURCE_PRODUCTIVITY_2026-12-03.md)。

本次代码把“原件能在合适节点消费、空间不足能交还任务、另一节点保管确认后能释放重复副本”接成闭环。它处理真实资源阻塞，不改变年度资格或凭空提高来源的证据密度。

## 1. 按实际占用安排下载与解析

worker 上报的容量同时考虑磁盘空闲、尚未写入的预约、已经领走但尚未建立预约的原件，以及已观察到的解析工作区需求。可准入空间由这些量扣除后得到，已落盘字节通过文件系统空闲量反映，不再作为未写预约重复扣除。

下载在等待 origin 准入时主动退还未使用的预约，真正恢复写入前重新取得空间。它保留原请求标识和已有字节，不绕过 provider 节奏，也不释放其他活跃写入者的预约。本地解析受空间阻塞时，尚未开始取件、正在等 origin 的租约可以通过正常交接退出等待，使工作区和其他节点获得处理机会。

解析遇到空间不足时，按同一次解析的 reservation group 汇总所需工作区，释放自己的未写预约，并把已观察到的 `workspace_bytes` 传回队列。原件大小未知、实际取件暴露更大需求时，另存 `original_min_bytes`。后续分配同时检查原件与工作区；不会把未知大小的起始缓冲当成文件总大小，也不会在每次重试时丢掉已知空间需求。

同一节点已经持有原件时，不再预约第二份原件，只检查解析工作区。它自身的结果文件、成员暂存和其他工作区仍纳入同组预约。预取下载不能继续把这部分已知解析需求全部抢走。超出本节点可承受空间的任务返回普通 `queued`，由有实际容量及解析能力的节点领取；这次交接记为 `handed_off`，不伪装成上游来源失败，也不额外等待固定的来源失败冷却。

空间错误的类型会穿过进程池、原请求确认丢失和进程重启保存下来，包括真实文件系统满盘、SQLite `SQLITE_FULL` 和结构化 `StoragePressure`。HTTP 历史收据保持原样，恢复所需的本地错误信息保存在 worker journal 中。

## 2. 已有原件如何交给另一节点

尚待正常解析的来源通过原来的任务队列交接，继续受格式能力、文件身份与工作区准入约束。Hub 在分配时告知已有原件的内容引用。持有相同原件的 worker 直接复用本地对象；其他 worker 可以从 Hub 获准读取的本地缓存取到该原件，无需再次访问 publisher。已登记原件但目前没有可读取保管者时，状态说明 `waiting_for_original_custodian`，不会把“拿不到这份缓存”改写成“来源已耗尽”。

Hub 只服务明确配置的本地 `objects` 目录内、文件名与 SHA-256 一致的对象。任意远端 pathname 不会被当成 Hub 的本地文件。响应直接读取已有原件，Hub 不为此再暂存第二份完整大文件。请求仍需要现有 worker 身份、令牌和匹配的业务或保管租约。

对已经完成消费的原件，还有独立的保管转存。空间紧张的节点报告实际压力，其他节点按当前可用空间领取单个对象的保管任务。接收端不解析这份保管任务，也不发 publisher GET；它使用既有 Hub 连接传输。该维护动作不另设一个人为的来源总并发上限。

转存保留请求 ID、租约、对象 SHA-256、字节数及 partial。中断后通过 `Range: bytes=N-` 和匹配 SHA 的 `If-Match` 续传，校验响应区间与大小；已有 partial 只预约剩余字节。独立连接续租，不依赖大文件正文读取返回后才维持租约。过期租约不能继续写；partial 保留，重新取得同一 SHA 的有效任务后才能续传。

完整字节接收完毕后，接收端验证实际长度和 SHA-256，刷新并 `fsync`，通过本地 Journal 发布不可变对象，最后提交 `cache-complete`。保存请求后才发送、发布对象后才确认这两个顺序，使领取或完成 ACK 丢失可以重放，而不重新访问源站。已经发布但只差确认的操作在可用空间为零时仍可恢复。

**供方不会在解析尚未完成时仅因另一节点已收到字节就删除自己的副本。** 正常待解析任务先完成其消费；纯保管转存也跳过这类任务，避免把唯一可流式提供的原件转移到不能解析、或工作区不足的节点。已明确隔离的错误输入仍保留原件及定位，不能靠清缓存掩盖错误。

## 3. 释放重复副本时保留完整收据

空间释放需要另一节点的已验证持久副本。Hub 在一个事务内把供方从 `present` 改为 `releasing`，已获得删除授权的副本不能再给其他节点充当删除依据，因此两个节点同时报告压力也不能互相授权删除最后两份副本。

worker 在调度安全点处理释放：当前任务正在使用的 SHA 不删除；大文件的完整校验放到后台，安全点只核对本机已验证的文件身份。实际 `unlink` 前，在对象锁内再次调用 `cache-release-check`，确认授权仍有效、另一份副本仍可作为保管依据，并复查本机文件与当前 busy 状态。对 Hub 本地可读对象，还核对其存在与大小；旧迁移来的远端路径提示不会单独成为删除依据。

释放授权和实际删除阶段分别写入本地 journal。删除 ACK 丢失后，即使 Hub 不再返回那条授权，worker 仍从本地 pending 收据重放确认；不会再删后来重新发布的对象。`deleted_bytes` 只统计本次实际删除，ACK 重放是零。旧原件获取、HTTP、解析和共享结果收据都保留，不能用删历史记录来制造“已经释放”的数字。

若完整缓存对象校验失败，坏字节移到有明确后缀的保留位置，worker 报告绑定本节点、原路径、SHA 及原租约代际的 `cache-unavailable`，再从可用的 Hub 原件修复。接收过程中坏掉的 partial 则单独保留，不能仅据接收端坏字节判定供方也坏。

完成 ACK 丢失后若本地对象已经缺失，客户端先核对原领取是否确已提交，再持久报告这份旧对象不可用。合法释放的状态保持 `released`，新登记的有效副本不受旧代际报告影响。故障导致缺失的旧 `present` 副本不能继续成为另一节点删除原件的依据。这里确认的是历史操作完成，不重新声称本机还持有那份原件。

这些保证依赖现有 state 中的请求、对象与收据连续存在。**升级时保留各节点完整 state；不要删除 `objects`、partial、转存或释放 journal 来“解除空间卡住”。** 保管转存本来就是保留至少一份已确认原件后再释放重复字节的入口。

## 4. 本次减少了哪些重复磁盘工作

未压缩 TAR 内的 Parquet 成员现在可以作为原件内的有界可寻址视图读取。Arrow 只能看到该成员的范围，读取成员 footer 不会越界到其他成员；无需先把整个成员复制到另一份文件，也不把完整成员读进内存。

这项优化**仅适用于未压缩 TAR**。当前 47 个已列出的 `.tar.gz` 文件不能因此宣称已经消除成员暂存。外层 gzip 不能直接提供相同的随机读取能力，Parquet 仍需暂存当前一个成员，处理后移除；该空间进入真实 reservation。没有引入 `indexed_gzip`，也没有整包展开到磁盘或增加文件数、成员大小、深度的任意截断。

原件发布时保存可信的本机校验证明。首次解析复用时，必须同时匹配证明 schema、绝对路径、SHA/字节数以及设备、inode、大小、mtime、ctime 五项文件身份；不匹配就重新读取并校验。网络任务提供的普通字段不能充当这种本地证明。它避免刚完成下载哈希后，解析前又为相同未变化原件完整扫描一次，并不免除下载/转存的完整 SHA 校验，也不绕过解析器的压缩完整性检查。

## 5. HTML 占位页与连接错误分别处理

对宣告为 ARC/WARC 的已保留原件，在解析前检查一个有界前缀；gzip 前缀也只有限解码。只有明确的 HTML 签名才产生 `unexpected_html_original`，按**确切 job 与原件 SHA**进入 `input_blocked`。普通解析器仍严格处理未知、损坏或不完整的 archive，不把 HTML 默认为 ARC，也不根据域名、文件后缀或 `Content-Type` 封禁整个来源。

输入隔离保留原件和失败定位，避免同一 HTML 占位对象反复进入解析失败冷却。连接超时则保留实际异常类型、errno/winerror 与请求范围，继续按传输失败处理。它不是输入格式裁决，也不证明另一节点对同一 URL 会成功。

确认具体原件或解析策略发生变化、确需重新检查时，才显式使用：

```sh
python -m creeperman.source_queue --state SOURCE_HUB_STATE reinspect-input --job EXACT_JOB --reason "本次重查的具体依据"
```

该入口重开指定 job 的输入检查，保留历史隔离记录；它不授予年度资格，不自动修改来源格式，也不会把仍是 HTML 的字节变成可解析 archive。不要周期性重开没有任何新依据的同一对象。

## 6. 现有三节点的最短升级流程

三台机器使用同一最终确认提交；最终提交与完整 CI 数字见发布验收记录。先保全现有本地改动，沿用原节点配置、source DB、worker state、私有令牌和审核资产。排空现有受管服务后更新代码，在各节点原虚拟环境安装适用依赖：

```sh
python -m pip install -e ".[source,archive,local,transfer,parquet,media]"
python -m creeperman.local_node --config NODE_JSON service-plan
```

Azure 的节点配置若同时包含 `source_hub` 和 `source_worker`，服务计划会自动把 **该配置中 `source_worker.state` 下的 `objects`** 加入 Hub 的允许目录。不是另起一个空 worker state，也不是开放整个 state 目录。确有其他同机对象目录时才在 `source_hub.original_cache_roots` 中逐个增加。

手工启动 `source_hub` 的部署在保留所有原参数的基础上增加 `--original-cache-root`，例如：

```sh
python -m creeperman.source_hub --source-db SOURCE_DB --state SOURCE_HUB_STATE --host EXISTING_BIND_HOST --port EXISTING_PORT --token-file PRIVATE_TOKEN_FILE --original-cache-root EXISTING_SOURCE_WORKER_OBJECTS
```

先恢复升级后的 Azure Hub 与本地 worker，再恢复 AWS、Windows 消费者，沿用各自现有服务入口。Linux 仍使用既有 systemd 单元；Windows 仍使用原 `local-node.ps1` Stop/Start/Status 入口。Azure 独立 pages 单元保留。随后核对服务计划中的 cache root、worker 标识和状态路径，再按下节观察真实业务进展。

这次升级不重新执行 `configure-runtime --production`，不改变 provider 的单一预算所有者，不改变本机 optical 日预算 0，也不新开或替换 Tailscale Serve、代理端口及令牌。缓存转存走已经配置的 source Hub 连接；它不要求另外暴露 worker 的任意文件系统。

## 7. 上线后验收实际改善

先在持有 source DB 和 Hub 队列的节点运行只读现状报告。替换大写占位值，报告可保存在节点本地 `work` 中；其中的 source ID、SHA、URL 例子不需要提交公共仓库。

```sh
python -m creeperman.source_performance --source-db SOURCE_DB --queue-state SOURCE_HUB_STATE --target-eed-per-day 300000 --window 3600 --sample-limit 60
```

只需分钟聚合而不做逐来源清查时加 `--metrics-only`。该入口只读打开现有数据库，缺文件会报缺失，不创建一个空库冒充零结果。新的计数只从开始观测的时间计算速率，升级前未测时段不补成零。

用现有认证方式读取 Hub 的 `/v1/status`，再结合各 worker 的现有 heartbeat 检查以下量：

| 检查对象 | 应观察的字段或状态 | 验收含义 |
|---|---|---|
| worker 空间 | `storage_capacity.disk_free_bytes`、`available_bytes`、`reserved_remaining_by_kind`、`reservation_counts_by_kind` | 区分物理空闲、未写预约、原件、workspace、result 和 cache transfer；不能只看 43 之类的租约数 |
| 任务交接 | `stats.handed_off`、`last_claim_storage`、`storage_wait`、`waiting_for_original_custodian` | 空间不足应交回任务或指明原件可达性，不长期占着无法开始的工作 |
| Hub 保管 | `original_custody.locations`、`transfers`、`active_transfers` | 从转存到验证提交，再到供方 `released`；这里统计副本收据，不能当唯一语料或实际网络字节 |
| worker 保管 | `original_cache`、`stats.cache_transfers`、`stats.cache_released_bytes` | 观察完成确认、实际释放与失败退避；重放旧确认不能重复算已释放字节 |
| 输入错误 | `states.input_blocked`、具体原件的 validation 收据、`last_source_failure` | HTML 原件只隔离该 job/SHA，连接超时保留为另一类事实 |
| 来源消费 | `production_signals`、完成解析的文件、publisher record 首个文件完成数、解析输入字节 | 使用已观测的完成窗口；record 首个文件完成不等于其全部文件完成，请求数、心跳或队列变短也不能代替吞吐 |
| 年度供给和结算 | `supply.evidence_supply`、`supply.source_triage`、`target.measured_net_eed` | 核对核心年度证据、审核前提和权威净结算，不能把原始观察或本地可审核键当新增 EED |

有效改善应表现为：等待 origin 的未使用预约下降，实际工作区能够取得空间，适合其他节点的正常来源任务开始完成，已有原件不再因此重复访问 publisher，并在另一份持久副本确认后看到供方实际腾出字节。只有这些链路真的发生，才说明空间交接在生产部署生效；服务 ready 本身不足以验收。

## 8. 当前边界与目标

本轮直接转交的供方必须是 **Hub 本机可读取、在允许目录内的已有原件**，不是任意 remote-to-remote 文件系统。Windows 或 AWS 已经保管的对象可以在该节点再次消费；其他节点目前不能靠一个远端路径无请求反向取回这些字节。现有代理能连接 Hub，不等于 Hub 能访问远端 worker 的磁盘。

保管转存只迁移原件，不自动迁移已经生成的 parser JSONL、review-cache 或审核资产。以后显式重审时，仍须让相应原件、解析输出与绑定的审核资产在执行节点就绪；供方旧收据中的路径保留为历史事实，不能继续当作当前存在的文件。`review-export` 的 `source_locations` 会反映当前已登记的保管位置，但这不等于已经完成远端重审所需的全部材料交接。

约 182.9 GiB 的已列原件库存也不能据此宣称全部能容纳。它是清单体积，不等于新的复制量；实际部署还要容纳现有缓存、同 record 不同文件、结果、工作区和压缩包当前成员。Windows 的 124 GiB 空闲只说明有可利用的容量，不能直接证明整个库存及解析峰值都可放入。仍有容量不足时，系统应准确交接或等待，保留原件与预约依据，不静默突破磁盘限制。

本次不自动回收被强制终止后留下的所有任意临时物，也没有建立远端持久副本的全天候巡检。已观察到缺失、校验失败、租约过期或失去另一份有效副本时按相应收据处理。不要把这些范围扩大为对所有外部删除、磁盘故障和网络变化已经提供了全局保证。

30 万 EED/日要求平均 12,500 EED/小时、约 3.4722 EED/秒的**权威净新增结算**。这轮没有制造新规则、新日期或新 EED，也没有用 fixture 的传输速度声称达标。先用上述指标证明原件消费和空间流转恢复，再用同一批真实来源的核心年密度、审核通过与基线外净贡献判断供应是否足够；来源不限于光盘。

## 实现与验证入口

空间与交接逻辑见 [`source_storage_space.py`](../src/creeperman/source_storage_space.py)、[`source_worker.py`](../src/creeperman/source_worker.py)、[`source_queue.py`](../src/creeperman/source_queue.py)。保管协议及客户端见 [`source_cache.py`](../src/creeperman/source_cache.py)、[`source_cache_worker.py`](../src/creeperman/source_cache_worker.py)、[`source_hub.py`](../src/creeperman/source_hub.py)。原件类型检查、成员读取与可信本机校验分别见 [`source_input_validation.py`](../src/creeperman/source_input_validation.py)、[`source_packages.py`](../src/creeperman/source_packages.py)、[`source_execution.py`](../src/creeperman/source_execution.py)。

定向回归使用隔离的小文件、真实 SQLite 与本机 HTTP Hub，覆盖空间预约让出、工作区总需求、同原件重领、Range 断点、SHA 校验、独立续租、ACK 丢失及重启、并发删除授权、缺失/损坏副本和 HTML 格式错误。两条完整 worker 状态链还核对了“小盘交还、大盘解析、供方释放”和“HTML 隔离、显式重开、同字节再隔离”。本地验证及文件绑定见[工程验收记录](../audit/engineering/source_space_handoff_validation_20261203.json)；原生 Windows/Linux 结果以**最终 CI 的精确提交**为准。这些测试不代表生产吞吐实测。

本轮参考了 [rclone move 的官方语义](https://rclone.org/commands/rclone_move/)：不能直接移动时，先成功复制，再删除来源。完整性检查与搬移也应分别记录，[rclone check](https://rclone.org/commands/rclone_check/) 的官方接口明确比较对象大小与哈希，检查本身不修改两端。本实现沿用这一执行顺序，并接入 Creeperman 已有租约、内容引用及持久收据；未新增 rclone 运行依赖，也不建议在服务外直接搬走这些受管原件。
