# 2026-12-03 部署回报后的来源消费修复

本页记录 `38c8f65` 的消费链与部署入口。后续更新已加入全节点本地审核、紧凑回传、共享自动结算、批级效率指标及旧库压缩；从暂停的 `862ec1b` 可直接升级最终提交。最新配置与验收以 [本地审核和消费效率](SOURCE_LOCAL_REVIEW_2026-12-03.md) 为准，本页旧测试数字只描述当时版本。

## 目标与已知生产状态

这次修复以来源消费为优先：具体原件应尽快进入下载、解析与待审交付，Azure、AWS 和 Windows 都能领取适合自身能力的任务。光盘只是其中一种来源。代码由仓库交付，生产节点由用户部署；下述测试不代表线上吞吐或新增贡献。

依据用户对 `862ec1b` 的部署回报，DOI 注册方路由已消除部署后的错路由 404，Zenodo 没有未配置 provider 导致的搁浅，AWS 光盘上行超时已经消失。来源库有 85,350 条 observations、215 个 candidates，pages 已接收 86 页；AWS 因光盘队列耗尽等待任务。本轮生产新增合格 host-year/EED 仍为零，累计账本保持 490 / 317.1713。

决定后续优化的缺口是：`source_candidates` 中的具体文件原先没有持续的下载和解析消费者；AWS 的 `optical-consumer` 只认识光盘任务。提高馆藏请求次数会继续产生元数据，却不能填满所有机器的解析流水线。`discovery_batches` 的实际写入者是审核结算导入，因此它也不能用作下载或解析计数器。

## 当前数据流

1. `source_watch` / `source_pages` 保留馆藏响应、文件描述、页面原件和观察出处。
2. Azure 的 `source_hub` 按文件候选变化游标构建任务，新增出处、格式绑定或处置变化会重新触发检查；不会在每个循环重扫所有历史 pending。已有尺寸与声明校验和一致的原件优先复用，同一 URL/格式/字节绑定不会因后来出现文件描述而重复消费。队列保存在独立的 `source-hub/queue.sqlite3`。
3. 各节点的 `source_worker` 领取兼容格式。已有原件从 Hub 流式取出；新文件由执行节点按中心发放的请求许可直接下载，不先绕 Azure 复制整份文件。
4. 执行节点按声明的尺寸、checksum 和实测 SHA-256 校验原件，原子发布到本机内容寻址缓存。解析进程保留来源、年份语义及原始定位。
5. 解析结果分块回传 Azure。8 MiB 是单次上传帧大小，文件和结果总量没有这个上限。Hub 验证任务、原件绑定、逐行结构、SHA 和计数后提交收据。
6. `source_queue export-review` 导出已有结果及执行节点原件位置。来源资格裁决、B/A 精确差集与正式结算仍使用现有流程。

完整冻结基线允许保存在 AWS 或 Windows 的磁盘上；有基线的 CDXJ 处理继续使用 `replica_workers` 就地精查。通用下载和解析不依赖基线，也不使用 Bloom 命中丢弃观察。当前 reviewed A 的结算权威保持一致。

### 格式与真实能力边界

| 输入 | 自动选择或显式绑定 |
|---|---|
| CDXJ、WARC、mbox、HTML、TEI | 明确后缀或 manifest `format`；gzip 由实际魔数识别，缓存文件无需保留后缀 |
| hosts、urls、observations、JISC、DMOZ RDF、pages-jsonl、text-jsonl | manifest 显式声明现有解析格式；不能仅因后缀是 RDF 就推断为 DMOZ |
| usenet-zip、webkb-tar | manifest 明确声明容器类型，复用现有适配器 |
| TXT、CSV、TSV、未绑定词汇的 RDF | 文本回退只提取真实 URL/DOI，不猜列定义、不把普通引用升级为目标年份证据 |
| 未知 ZIP、Parquet、ISO、其他未绑定结构 | 显示 `parser_required`，保留候选和元数据出处；需要现有适配器的明确绑定或后续适配 |

新增自动消费不会重新打开总表中已完成的旧池、已经结束的版次或已中止的在线补证窗口。源文件仍须来自实际待处理候选，而非用一串猜测 URL 扩展任务。

### 并行与恢复

CPU 解析槽沿用进程可见的 CPU/cgroup 和内存容量。下载、上传分别按流缓冲、可用内存及文件描述符推导容量，可用 `download_slots`、`upload_slots` 覆盖。预取从小窗口开始，按下载与解析耗时、待解析/待上传积压调整；资源上限不等于启动时一次占走整条队列。同一个 source_worker 内，各下载线程对已知文件尺寸原子预留剩余磁盘空间；其他进程的实际写入仍通过磁盘剩余量反映。

每次来源 GET、robots GET 和重定向都有独立收据。中心统一处理 origin 间隔、robots、真实限速响应及 Retry-After；执行节点不自行建立第二份 provider 预算。Hub bearer 只发给配置的 Hub。来源跳转只沿实际 Location，保留每一跳，不猜镜像或轮换身份。

任务租约、下载日志、未确认 HTTP 收据和结果 outbox 都持久保存。许可请求先保存 request_id；许可回复丢失时同 ID 取回原许可并重新经过站点时钟，已完成 ID 不会再次发 GET。302 收据断线后从实际 Location 恢复。网络连接丢失可以重传结果后缀；完成确认丢失时重复提交得到相同收据。旧租约不能覆盖新拥有者；即使租约失效，真实 HTTP 回执仍能补交。已保留失败部分不会被伪装成完整原件。

当前源文件下载中断后保留 partial，再整件重试；本次没有实现源站 Range 续传。结果上行已经支持前缀续传。处理较大原件时，应将实际重下字节与成功解析字节分别观察，不能把前者计入有效消费吞吐。Worker 只声明本机实际可用的解析器；缺 WARC 的 warcio 依赖时会显示原因，不先领取大文件再失败。

## 三节点接入

下列大写路径和 URL 为占位值，替换为节点**现有**配置、私有令牌和 `tailscale serve status` 显示的地址。保留现有 source_db、worker state、台账和用户保全的本地文件。Azure 的独立 pages 单元继续使用原 `work/azure-pages/node.json` 与同一 source_db。

安装支持通用来源和 WARC 的运行依赖：

```sh
python -m pip install -e ".[source,archive,local,transfer]"
```

### Azure：协调来源并参与消费

```sh
python -m creeperman.local_node --config AZURE_NODE_JSON configure-runtime --runtime crawler --node-role controller --consume-sources --source-port 8790 --worker-id cp-edge-01 --token-file AZURE_HUB_TOKEN_FILE
python -m creeperman.local_node --config AZURE_NODE_JSON service-plan
```

计划中应同时有 `source-hub` 和 `source-consumer`；已有 catalog、optical、optical-hub 继续来自原配置。原先已启用的生产预算无需再次修改；pages 仍由其独立单元管理。`source_hub.state` 默认是节点 state 下的 `source-hub`，消费缓存默认在 `source-worker`。

确认 source-hub 的 `--source-db`、catalog/pages 的来源库、光盘配置的 `source_db` 指向 Azure 上同一份实际数据库。四条请求路径只有使用同一来源库，才能共享原子准入时钟；跨机器不共享 SQLite 文件，远端消费者经 Hub 请求许可。

新增一个独立的 tailnet HTTPS 端口，保留现有 443 光盘入口：

```sh
tailscale serve --bg --https=8443 http://127.0.0.1:8790
tailscale serve status
sudo systemctl restart creeperman-node
sudo systemctl restart creeperman-pages
```

使用 status 显示的完整 `https://实际节点名.实际tailnet.ts.net:8443` 作为下文 `AZURE_SOURCE_HTTPS_URL`。Serve 的 `--https`、回环反代和 `--bg` 持久化语义见 [Tailscale 官方说明](https://tailscale.com/docs/reference/tailscale-cli/serve)。这不是公开互联网 Funnel。

### AWS：增加通用来源消费

```sh
python -m creeperman.local_node --config AWS_NODE_JSON configure-runtime --runtime crawler --node-role consumer --consume-sources --source-hub AZURE_SOURCE_HTTPS_URL --worker-id cp-aws --token-file AWS_COPY_OF_AZURE_SOURCE_TOKEN
python -m creeperman.local_node --config AWS_NODE_JSON service-plan
sudo systemctl restart creeperman-node
```

已有 optical_worker 的地址、身份和 state 保留。新 `source-consumer` 不要求先搬完整基线；有适用基线和具体 CDXJ 原件时，可独立添加原有 `replica_workers`。

### Windows：使用本机 CPU 与磁盘消费 Azure 队列

```powershell
python -m creeperman.local_node --config WINDOWS_NODE_JSON configure-runtime --runtime crawler --node-role controller --consume-sources --source-hub AZURE_SOURCE_HTTPS_URL --worker-id windows-local --token-file LOCAL_COPY_OF_AZURE_SOURCE_TOKEN
python -m creeperman.local_node --config WINDOWS_NODE_JSON service-plan
.\scripts\local-node.ps1 -Action Stop -Config WINDOWS_NODE_JSON
.\scripts\local-node.ps1 -Action Start -Config WINDOWS_NODE_JSON
.\scripts\local-node.ps1 -Action Status -Config WINDOWS_NODE_JSON
```

这条命令不带 `--production`，本机 optical daily_budget=0 保持原值，本机 loopback optical_hub 继续使用原令牌。新增来源消费者使用的是 Azure 发放的任务及请求许可；为它提供的 Azure token 不替换本机 optical_hub token。

### 单独调整容量

配置中的 `source_worker` 可设置以下字段；null/auto 使用资源推导，显式数字用于机器已知资源分配。无需修改上游总预算：

```json
{
  "source_worker": {
    "hub": "AZURE_SOURCE_HTTPS_URL",
    "worker_id": "NODE_ID",
    "token_file": "PRIVATE_TOKEN_FILE",
    "slots": "auto",
    "download_slots": "auto",
    "upload_slots": "auto"
  }
}
```

## 共享 SQLite、组件恢复与 Zenodo

共享来源库使用 WAL。DDL 与迁移通过短 schema 锁协调，普通 HTTP、解析和结果传输不持有该锁；写入事务短暂串行，保留原持久性设置。

本地多进程测试明确复现了旧 pages 的另一条问题路径：候选 SELECT 游标尚未释放，另一连接提交后，前一连接再写会得到 SQLITE_BUSY_SNAPSHOT。现在在写入前关闭读游标。它解释了为何增加 busy timeout 不能解决所有立即 BUSY；无法仅凭部署回报断言某一条线上异常就是这条具体栈。SQLite 官方说明见 [快照隔离](https://sqlite.org/isolation.html)、[busy handler 的死锁处理](https://sqlite.org/c3ref/busy_handler.html)、[WAL 并发](https://sqlite.org/wal.html)。

supervisor 为失败的组件单独安排退避重启，健康组件继续服务；启动阶段未全 ready 时报告 degraded，长期 `run` 会继续恢复。用户拆出的 pages 单元仍有独立日志、生命周期和失败边界。

Zenodo concept record 可能返回 302 指向实际版本。新代码仅沿观察到的同站 `/api/records/<id>` Location 建任务，逐跳走原调度与收据；升级时也能利用旧 302 保留的 Location 补入队。旧 302/404 历史成本保留。发布者 ROR 的 [官方示例](https://ror.readme.io/docs/zenodo) 解释了 concept 与 version 的区别；不能把用户回报中的 41 个 302 直接计成 41 个解析成功的详情。

## 存储测量与消费验收

来源响应原件已经按 SHA 去重。来源库增长还包括 resources、observations、工作图以及各自索引；不能把 369 MB 直接全部归因于原件重复。新增修复减少明显非源附件的 artifact 工作图节点，保留原响应与观察。新通用解析结果放在独立文件，避免将所有解析行再复制进来源发现库。现有历史数据库不会因此自动缩小。

使用只读诊断分别测量表/索引、原件、重复物化层和 WAL：

```sh
python -m creeperman.source_storage --db EXISTING_SOURCE_DB --out work/source-storage-before.json
python -m creeperman.source_storage --db EXISTING_SOURCE_DB --previous work/source-storage-before.json --out work/source-storage-after.json
```

两次命令在有实际工作间隔时执行。输出包含物理 DB/WAL 大小、逻辑分配、可复用页面、各表计数、各索引分配和区间增长。诊断不 VACUUM、不清空历史、不重写失败收据。52 GB 剩余磁盘与曾出现的 1 GB/小时峰值不足以给出稳定寿命预测；应使用区间增长与各消费盘原件增长决定后续空间安排。

查看真实消费阶段：

```sh
python -m creeperman.source_queue --state AZURE_SOURCE_HUB_STATE status
python -m creeperman.node_supervisor --config NODE_JSON status
python -m creeperman.source_queue --state AZURE_SOURCE_HUB_STATE export-review --authority ACTUAL_REVIEW_AUTHORITY --out work/source-review.jsonl
```

`source_queue status` 区分排队/租出/解析提交、按格式分布、格式阻塞原因、已知待处理字节/尺寸未知任务、最老任务年龄、许可发放/HTTP 回执结束、最后提交、结果字节与待审来源。许可创建时间不能冒充源站已经收到请求的时间；恢复许可另记准入事件。Worker 心跳给出当前下载/解析/上行活动、容量和实际进展。观察行数只表示解析输出；66 条相同 hostname/2001 索引行仍只对应一个待审核键，合格贡献必须等待来源裁决及全局去重。

部署后的验收重点：

1. Azure、AWS、Windows 的实际计划均有 source-consumer，AWS 空光盘队列时仍能领取其他来源。
2. 有可消费任务时 parsed/原件字节持续增加；若未增加，状态明确指出 parser_required、缺元数据原件、真实限速或磁盘容量等原因。
3. 机器重启或上行断线后，pending HTTP/result 收据继续补交；相同任务不重复累计。
4. 现有请求成本、原件、490 条累计审核账本及本地保全文件继续存在。
5. 新 host-year/EED 只在实际审核与 settle 后报告；本次代码与离线测试没有改动生产累计数。

## 验证记录

本次增加了实际多进程共享库初始化、读快照冲突、8 进程租约竞争、双提交确认、结果发布后重开恢复、多格式解析、已有原件复用、HTTP 分块恢复、请求许可、跨机器流水线与 supervisor 组合测试。所有小型输入明确为隔离 fixture，不能当作生产吞吐、真实来源覆盖或贡献提升。

最终本地整套离线回归：**705 passed，1 skipped，64.50 秒**。跳过项仅为原生 Windows 进程身份与 PowerShell 监管测试；该项在原生 Windows CI 执行。只读 storage 诊断另以隔离库实际执行，核对 WAL、表/索引分配、前后区间及数据不变。当前环境仅有外部 AnyIO pytest 插件的弃用警告。

仓库 CI 已将新队列、许可、共享时钟、解析、HTTP 恢复、SQLite 并发与 Worker 用例加入 Windows 测试清单；Linux 执行全套离线测试，Temporal 保留既有业务协议兼容验证。原生运行结果查看本提交的 [GitHub Actions](https://github.com/Qesire/Creeperman/actions/workflows/v1-smoke.yml)，不将测试输入计入生产吞吐。
