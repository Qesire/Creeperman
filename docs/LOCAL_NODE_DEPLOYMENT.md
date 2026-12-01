# 在一台 Windows 主机上运行中心和 Worker

本机部署使用三个进程。Temporal 的 SQLite 服务监听回环地址，中心处理工作流、年度差集与回执，计算 Worker 读取固定的 CDXJ 分片。两个 Python 进程分别从不同的队列领取任务，原件、键表及待审结果由同一块本地磁盘上的内容寻址存储保管。该配置适用于单机试运行，远端节点需要另行配置可访问的存储、认证和传输通道。

## 启动与日常管理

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

## 领取与交付

```powershell
python -m creeperman.local_node --config $cfg submit --source-id $sourceId --origin-family $historicalFamily --shard $cdxj
python -m creeperman.local_node --config $cfg export --workflow-id $workflowId --out $newQueueFile
```

每份分片为不超过 16 MiB 的未压缩 CDXJ，同一来源可在一次提交中传入 1–8 份。首次提交将原件保存到同机存储。工作流只传对象引用。中心对多个分片的主机年度求并集，各相关年份只查一次冻结基线，并扣除指定台账。Worker 回传带原始行号的索引行；中心检查分片摘要、键表、隔离行、原始行内容和数量，持久化待审队列后提交回执。某个键的多个捕获全部保留。损坏时间等解析异常留在分片对应的隔离清单，可按行号回查原件。

默认等待结果。加 `--no-wait` 可先取得工作流 ID，稍后以相同参数和同一台账重跑命令即可附着。输入顺序不影响任务身份。成功任务复用回执；已失败任务允许重新执行。台账更新后产生新的工作流身份。若中心在确认前发现快照变化，本批报告失败，重新提交即可按最新台账选取。已经持久化的旧回执仍对应原快照，可单独导出。导出的 JSONL 属于待审材料，每项保留 `source_ref`、原始主机、捕获字段和行号。新 EED 经来源裁决及 `settle --reviewed` 另行核算。

## 本机验收

| 输入与场景 | 实测结果 |
|---|---|
| 托管平台完整本地分片 | 与既有差集逐键相符的 508 个主机年度、542 条原行。1 条日期无效，已保留原件和行号。 |
| 原站 LoC 索引 | 扣除最新台账后 32 个键、2,023 条原行，与独立差集及原件字节一致。 |
| 重启三个进程并重提托管任务 | 相同工作流 ID、相同队列摘要，中心只有一份该任务的确认记录。 |
| Worker 离线时提交新西兰分片 | 工作流在持久队列中等候，恢复 Worker 后按同一 ID 完成，回执记录 0 个残差和 0 条待审行。 |
| 分层备审 | 托管来源按平台和年份分为七个非空层，每层最多固定抽 8 项，得到 44 个键、48 条索引行。14 项带 HTTP 200 HTML、正长度和摘要，1 项有待佐证的跳转，10 项缺状态，19 项仅有错误或其他状态。 |

真实分片验收沿用 287 项、174.8722 EED 的台账，全程复用了本地材料。应用层交接已在真实 Temporal 服务上完成。同机共享磁盘会复用原件，本次没有测量广域网传输速度或云节点产出。[机器回执](../audit/local_node_acceptance_20261201.json) · [带宽对照与多机接入条件](EDGE_TRANSFER_DESIGN_2026-12-01.md)
