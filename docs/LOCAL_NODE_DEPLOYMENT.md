# 本机 CDXJ 分片处理与 Temporal 节点

持续多来源生产、已有 Hub 迁移与消费节点启动见[多来源部署手册](STREAMING_DEPLOYMENT.md)。本页保留单次本地处理及显式 Temporal 作业的入口；它们不代表启动服务后已自动执行所有来源。当前默认 CPU 容量按机器资源计算，命令中的显式槽位仅覆盖当前节点。

## 在本机一次性处理已有分片

Linux、macOS 和 Windows 都可以直接把本地 CDXJ 分片处理到待审 JSONL。运行 `python -m pip install -e ".[local]"`，本地模式只依赖 DuckDB。单次运行直接从本地磁盘读取资料，复用服务模式的任务身份、投影、差集和持久收据。

Windows PowerShell 中，从仓库根目录运行下列命令。先将 `$baseline`、`$audit`、`$model`、`$currentReviewed` 和 `$cdxjDir` 设为本机路径，将 `$sourceId` 和 `$historicalFamily` 设为本批来源标识。原件目录可位于外接盘。`init` 只在创建节点时执行一次。

```powershell
py -3.11 -m pip install -e ".[local]"
$cfg = Join-Path $PWD 'work\node\node.json'
py -3.11 -m creeperman.local_node --config $cfg init --baseline $baseline --audit $audit --model $model --reviewed-pointer $currentReviewed --edge-workers 4
py -3.11 -m creeperman.local_node --config $cfg prepare-baseline
py -3.11 -m creeperman.local_node --config $cfg run-directory --directory $cdxjDir --source-id $sourceId --origin-family $historicalFamily --out 'work\review-output'
```

要核验本机每秒 500 条的目标，将 `$volume` 设为目标盘上已有的工作目录，再运行 `py -3.11 scripts/benchmark_static_assets.py --work-dir $volume --files 500 --check-target`。该命令验证每份原件的导出记录，分别报告首批与年度索引就绪后的耗时。将 `--files` 改为 `1` 可测单文件 500 行。

```sh
python -m creeperman.local_node --config work/node/node.json init \
  --baseline "$BASELINE" --audit "$AUDIT" --model "$MODEL" \
  --reviewed-pointer "$CURRENT_REVIEWED" --edge-workers 4
python -m creeperman.local_node --config work/node/node.json run-local \
  --source-id "$SOURCE" --origin-family "$FAMILY" --shard first.cdxj --shard second.cdxj
python -m creeperman.local_node --config work/node/node.json export \
  --workflow-id "$WORKFLOW_ID" --out pending-review.jsonl
```

`WORKFLOW_ID` 使用前一条命令返回的值。已有配置直接使用，无需重新 init。新旧配置默认最多使用 4 个逻辑 CPU，可以将配置中的 `edge_workers` 设为 1–8。服务模式在独立进程中并行解析分片，中心按每个节点同时一个活动执行差集与确认。单次运行时，程序按分片数量、配置上限和输入字节数决定并行度（总输入每满 2 MiB 可用一个进程）；单分片和小批直接在调用进程中解析。

每份完成的投影按原件 SHA-256 和解析版本保存。部分分片完成后中断、台账更新或同一字节来自另一来源时，重跑可复用原索引，同时保留每次独立的来源身份。同时提交同一原件的多个任务共享一次解析，命中缓存时校验原件和派生对象的字节摘要。已确认的整批返回原收据；恢复到新台账则重新执行年度差集。Hub 按年度选择差集路径。单年最多 512 条输入可现场建 TXT 索引；513–32,768 条可复用已就绪的索引。密集输入、缺少就绪索引的中批、超过上限的输入或仅有 Parquet 的年份按条件转入 DuckDB 扫描。具体门槛与实测见[本地流水线对照](LOCAL_PIPELINE_PERFORMANCE.md#按实际收据重放的三类负载)。相同任务可在服务和单次运行入口之间复用确认结果。

首次扫描前可运行 `python -m creeperman.local_node --config work/node/node.json prepare-baseline`，提前在节点的 `state/baseline-index` 建好本地年度 TXT 索引。默认选取本机已有 TXT 的冻结年份，指定年份可追加 `--year 1998 --year 1999`。旧节点升级后可再次运行此命令，预建按 4 KiB 原文块检索的 v2 索引。v2 使用独立文件名，同一年度并发首建共用锁。命令核对基线与审核指针的权威身份，建索引时校验年度原件的 SHA-256、排序和去重主机数。输出列出本次建设和复用的年份、为建设读取的原件字节数及总耗时，便于将这项一次性成本和后续批次的遍历耗时分别计量。

### 整目录自动分批和恢复

初始化上述配置后，选择**同一来源、同一采集家族**的一层目录，运行：

```sh
python -m creeperman.local_node --config work/node/node.json run-directory \
  --source-id "$SOURCE" --origin-family "$FAMILY" --directory "$CDXJ_DIR" --out work/review-batches
```

此命令只接收该目录直属的普通 `*.cdxj` 文件，每份最多 16 MiB。首次运行固定文件名顺序、原件内容引用、来源与审核快照，写入 `manifest.json`。同一批来源内相同字节的多个文件保留全部文件名，只处理一次。旧清单和少于 64 份不同原件的目录仍每 8 份组成一批。新目录达到 64 份时，若能减少批次数，连续的小文件（每份至多 64 KiB）每批最多合并 512 份、原件合计至多 16 MiB。其他分片每批最多 8 份，大分片跨批共享同一进程池。清单冻结批次边界，合批后每条记录仍引用各自原件与物理行号。每批立即原子发布按序号命名的待审 JSONL 和收据。全部成功后，`complete.json` 记录批次顺序及待审总行数。各批队列保留原始证据行，同一主机年度可能出现在不同批次，最终净贡献仍由审核与全局结算确定。

当目录至少有 64 个文件且每个不超过 64 KiB 时，新节点会把小原件、作业及行号索引按事务写入节点对象库中的 `small-objects.sqlite`，避免为每一件分别创建文件。导出仍逐条绑定原件摘要和行号；新版 `Store` 也支持按传统路径物化单个对象。备份时包含整个节点对象库，并停写后复制或使用 SQLite 在线备份。需要由旧版程序直接遍历 `objects/` 的新纯文件库，可在空节点上给 `run-directory` 加 `--no-pack-small-objects`。

每次命令的标准输出附带 `scan`。`parsed_rows` 统计本次解析的非空记录，等于 `indexed_rows` 与 `quarantined_rows` 之和。`parsed_source_bytes` 是这些分片的原始字节数，同源同内容的文件别名只计一次。投影复用和直接复用收据的分片数、字节数分别列出。恢复缺失投影时，实际重解析的分片计入本次吞吐。`parsed_rows_per_second` 和 `parsed_mib_per_second` 分别用已解析行数和已解析原件 MiB 除以 `wall_seconds`。有效索引行速率可用 `indexed_rows / wall_seconds` 计算。计时从进入目录命令到发布 `complete.json` 并释放锁，进程启动时间另计。全程复用时两项解析速率为 `null`。每轮耗时只在命令响应中返回，已有收据与输出仍按原内容核对。

中断后重跑同一命令。程序核对目录成员及文件属性、冻结台账和已有输出摘要，使用内容存储中已固定的字节，复用已提交收据并补齐尚未发布的队列。完整收据提交以前已经完成的分片可从索引缓存恢复。目录成员、文件属性、来源或审核快照改变时，用新输出目录建立新的清单。输出目录和节点状态目录都应保留。每次只让一个进程写同一输出目录。

恢复已确认批次时，程序验证小型任务和交付清单的 SHA，逐件核对原件、行索引、隔离记录和待审对象是否存在以及字节数，同时对已导出的 JSONL 重算整份 SHA。正常保管的大原件在此步只检查大小；首次导入、实际重新解析和恢复丢失原件时核验内容摘要。若保管的原件或任务清单被清理，从仍在目录里的文件恢复并对照冻结身份；投影及交付清单可从相同原件重建。已导出的队列可恢复丢失的单个对象或多个分片；若该导出和保管的对应队列字节均已丢失，命令报告缺件。大型待审队列及超出单对象容量的隔离 JSON 均按有序分片保管，保留整份和逐片摘要。

## 在 Windows 登录后持续发现新来源

同一节点已经启用光盘消费者时，也可用 `optical.json` 的 `source_discovery` 让该服务管理元爬虫，并持续交付来源候选。[两级流式配置](STREAMING_DEPLOYMENT.md)

若希望独立管理元爬虫，在已激活项目 Python 环境的 PowerShell 中，可将同一条 `source_watch` 命令登记到当前用户的任务计划程序。示例每天使用 24 次 DataCite 目录请求，工作目录和数据库固定，重启后可恢复。同库其他采集的尝试也计入该 UTC 日预算。以下命令在项目根目录执行一次。

```powershell
$project = (Get-Location).Path
$python = (Get-Command python -CommandType Application | Select-Object -First 1).Source
$arguments = '-m creeperman.source_watch --db work/source-frontier.sqlite --seeds config/source_frontier_seeds.json --providers datacite --daily-budget 24 --allow-public-catalog --user-agent "Creeperman/0.3 (public archive research)" --follow'
$action = New-ScheduledTaskAction -Execute $python -Argument $arguments -WorkingDirectory $project
$account = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $account
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName 'Creeperman Source Discovery' -Action $action -Trigger $trigger -Settings $settings -User $account
Start-ScheduledTask -TaskName 'Creeperman Source Discovery'
```

在同一项目目录执行 `python -m creeperman.source_frontier --db work/source-frontier.sqlite source-queue --limit 30` 可查看待查馆藏和原件。使用 `Stop-ScheduledTask -TaskName 'Creeperman Source Discovery'` 可以停止当前进程。[查询、审核与恢复命令](SOURCE_DISCOVERY_CRAWLER_WORKFLOW.md#持续发现来源)

## 在 Windows 上运行常驻中心和 Worker

本机 CDXJ 服务使用三个进程。Temporal 的 SQLite 服务监听回环地址，中心处理工作流、年度差集与回执，计算 Worker 读取固定的 CDXJ 分片。两个 Python 进程分别从不同的队列领取任务，原件、键表及待审结果由同一块本地磁盘上的内容寻址存储保管。该配置适用于单机试运行，远端节点需要另行配置可访问的存储、认证和传输通道。

在固定的项目检出或版本发布目录中运行。使用项目 Python 环境并安装 `.[worker,parquet]`，准备 Windows Temporal CLI、六个已审计年度文件，以及执行机当前审核台账的指针 JSON。指针包含 `ledger`、`sha256` 和 `authority`。服务启动参数已使用 Temporal CLI 1.10.1 验证。[Temporal 服务命令](https://docs.temporal.io/cli/server)

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path
$cfg = Join-Path $PWD 'work/local-edge-node/node.json'
python -m creeperman.local_node --config $cfg init --temporal-cli $temporalCli --baseline $baseline --audit audit/baseline_summary.json --model docs/competition/equivalent_english_domain_calculator/q2_tld_top_langs.json --reviewed-pointer $currentReviewed
.\scripts\local-node.ps1 -Action Start -Config $cfg
.\scripts\local-node.ps1 -Action Status -Config $cfg
```

`init` 创建一次配置，记录当前 Python 解释器与输入位置。默认端口为 17333，可在初始化时指定 `--port`。Start 等待服务健康、两个活动队列和工作流队列都有对应实例轮询后才报告就绪。再次 Start 会补起缺少的进程。Stop 先让两个 Worker 完成在途活动，再停止本部署拥有的服务。下次 Start 可从同一目录恢复。进程日志、SQLite 文件和对象存储都在配置旁边。保留此检出供运行中的 Worker 使用。

```powershell
.\scripts\local-node.ps1 -Action Stop -Config $cfg
```

### 让已运行的节点持续消费光盘目录

把有界光盘目录巡检配置保存在固定位置。配置里的 `roots` 限定已知光盘版次，`inputs` 指向目录 URL 和本地清单的 JSONL。路径及清单中的相对定位都以各自配置或清单所在的目录为起点。节点把该消费者的 SQLite 队列保存在 `state/optical-frontier.sqlite`。现有节点可直接启用；配置变更后再次 Start 只更新光盘消费者。

```powershell
python -m pip install -e ".[source]"
$opticalConfig = (Resolve-Path 'work/optical/crawl.json').Path
python -m creeperman.local_node --config $cfg configure-optical --optical-config $opticalConfig
.\scripts\local-node.ps1 -Action Start -Config $cfg
.\scripts\local-node.ps1 -Action Status -Config $cfg
```

第一次初始化也可在 `init` 后加 `--optical-config`。启动器为光盘目录增加独立常驻进程，即使 Hub 和 CDXJ Worker 正在运行，也会补起缺少的消费者。重复使用相同配置执行 Start 会复用同一进程。一次 Stop 会通知光盘消费者和两个 Worker 收尾，再关闭本机 Temporal 服务。再次 Start 继续读取同一队列。

Status 的 `pollers` 描述 Temporal，`optical.process_running` 核验本机 PID、启动时间和程序路径；`optical.heartbeat` 取自该实例最近一次发布的状态，含 `queue`、`last_progress_utc` 和 `next_wake_utc`。判断近期是否确有消费应查看前后两次状态中的任务计数、进展时间和队列变化。预算耗尽或队列排空时驻留进程可正常等候。首次进入运行后才有真实的消费进度，`ready` 心跳仅表示消费者已初始化。

## 领取与交付

```powershell
python -m creeperman.local_node --config $cfg submit --source-id $sourceId --origin-family $historicalFamily --shard $cdxj
python -m creeperman.local_node --config $cfg export --workflow-id $workflowId --out $newQueueFile
```

每批接收同一来源的 1–8 份未压缩 CDXJ，每份最多 16 MiB。Worker 扫一遍原件，写出行号、年度和主机名。中心从共享磁盘读取这张表，一次扣除基线和当前台账，再按行号解析命中的原件并输出待审 JSONL。每个主机年度的多条捕获全部保留。空结果直接写回执，异常行保留原始行号和原因。

默认等待结果。加 `--no-wait` 可先取得工作流 ID，稍后以相同参数和同一台账重跑命令即可附着。输入顺序不影响任务身份。成功任务复用回执；已失败任务允许重新执行。台账更新后产生新的工作流身份。若中心在确认前发现快照变化，本批报告失败，重新提交即可按最新台账选取。已经持久化的旧回执仍对应原快照，可单独导出。导出的 JSONL 属于待审材料，每项保留 `source_ref`、原始主机、捕获字段和行号。新 EED 经来源裁决及 `settle --reviewed` 另行核算。

## 初版部署实测记录

| 输入与场景 | 实测结果 |
|---|---|
| 托管平台完整本地分片 | 与既有差集逐键相符的 508 个主机年度、542 条原行。1 条日期无效，已保留原件和行号。 |
| 原站 LoC 索引 | 扣除最新台账后 32 个键、2,023 条原行，与独立差集及原件字节一致。 |
| 重启三个进程并重提托管任务 | 相同工作流 ID、相同队列摘要，中心只有一份该任务的确认记录。 |
| Worker 离线时提交新西兰分片 | 工作流在持久队列中等候，恢复 Worker 后按同一 ID 完成，回执记录 0 个残差和 0 条待审行。 |
| 分层备审 | 托管来源按平台和年份分为七个非空层，每层最多固定抽 8 项，得到 44 个键、48 条索引行。14 项带 HTTP 200 HTML、正长度和摘要，1 项有待佐证的跳转，10 项缺状态，19 项仅有错误或其他状态。 |

真实分片验收沿用 287 项、174.8722 EED 的台账，全程复用了本地材料。应用层交接已在真实 Temporal 服务上完成。同机共享磁盘会复用原件，本次没有测量广域网传输速度或云节点产出。[机器回执](../audit/local_node_acceptance_20261201.json) · [带宽对照与多机接入条件](EDGE_TRANSFER_DESIGN_2026-12-01.md)
