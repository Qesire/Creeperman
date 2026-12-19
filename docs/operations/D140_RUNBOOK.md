# D140 CDXJ 隔离试点运行手册

[冻结规格](D140_ASYNC_COLLECTION_IMPLEMENTATION.md)定义目标和切换条件。这里记录本分支可执行的第一条路径。程序入口是 `python -m creeperman.d140 --config CONFIG COMMAND`，要求 Python 3.11 或更新版本。本文的命令从仓库根目录运行。配置内的相对路径以各自 JSON 所在目录为准，命令行参数中的路径以进程工作目录为准。

**当前范围**为已经准入、已知 SHA-256 和原始字节数的完整 CDXJ 文件或其中一段物理行，支持普通 UTF-8 和 gzip。优先读取原保管节点上的保留材料。经授权的 HTTPS 下载仅支持固定来源和完整对象。发现、目标时期不明时的有界 inspect、大容器、期刊和其他格式继续走原路径。完成真实验收并经用户确认后才切换权威、迁移其他格式或退役旧服务。

## 1. 在新目录演练

```sh
python -m pip install -e ".[test,source,transfer,local]"
python examples/d140_fixture.py work/d140-demo --run
python -m creeperman.d140 --config work/d140-demo/frontier.json status
python -m creeperman.d140 --config work/d140-demo/consumer.json status
python -m pytest -q tests/test_d140_frontier.py tests/test_d140_delivery.py tests/test_d140_local.py tests/test_d140_operator.py
```

脚本生成两套独立的本机状态、合成 B/A、审核策略、七条原始记录和三个仅供本次演练的随机令牌。它先在同一 B/A 上对照旧路径，随后以独立进程启动两个回环 HTTP 服务。接收进程未启动时生产四包，软水位暂停后上线拉取，完成 ACK、清理、本地并行审核、单写者发布、冷备和恢复。预期 `trial.json` 中 `acked=cleaned=4`，合成差集 2 键、1.2642 EED，`production_contribution="0"`。`audit-trial.json` 应有 6 个唯一主机、5 个定年键、4 个审核合格键、2 条待补证记录。压缩大小、版本和时间可变。这里使用本机目录模拟冷备，未测试真实 SSD 损坏、主机断电或跨云链路。

只需配置样例时去掉 `--run`。每次使用新目录。实际运行使用私有配置和独立数据卷，不能将演练输出改名后用于 recorded。保留 SQLite、令牌、原始证据和可识别来源的日志在部署侧。使用受控服务账户，限制配置、私钥和数据目录的读写权限。

## 2. 配置三种角色

各机使用同一提交。以源码安装，Windows 保留仓库中的 TLD 文件、审核规格和冻结模型。Frontier 可只安装 `python -m pip install -e .`，轻量 Worker 安装 `python -m pip install -e ".[d140]"`，接收端按上节安装。统一配置 `data_kind`、线协议限制和 CDXJ 解析器版本。每种角色、每台机器和每次独立试点各用新状态目录。录入前核对硬盘实际余量、内存、系统保留量和冷备占用。

下面是只读保留材料试点的配置骨架。示例的主机名及证书文件均为占位符。服务仅向指定的受控网络地址绑定，配置 tailnet ACL。除本机回环外必须使用 TLS。各令牌使用独立随机值，例如以 `secrets.token_hex(32)` 生成并存入仅本机可读的文件。客户端指定固定 origin，不能通过任务指定接收端拉取地址。注意 Worker 访问控制服务和接收端访问 Worker 文件服务使用不同令牌。

**Frontier** 在 GCP 只保留任务、授权、批次目录和收据。

```json
{
  "role": "frontier",
  "state": "state/frontier",
  "data_kind": "recorded",
  "isolation": "retained_only",
  "frontier": {
    "workers": {"one": ["cdxj"]},
    "consumer_id": "pc",
    "lease_seconds": 300,
    "idle_seconds": 45
  },
  "listen": {
    "host": "control.internal.invalid",
    "port": 8443,
    "cert_file": "private/server.crt",
    "key_file": "private/server.key",
    "token_files": {"one": "private/one.token", "pc": "private/pc.token"}
  }
}
```

**Worker** 在每个采集节点启动同一程序。示例以字节指定软上限、硬上限和必须留空的系统空间。一个调度进程同一时刻领取一项任务，独立只读进程发送已登记的包。小内存节点先设 `limits.connections=1`。按文件 SHA-256 小写十六进制命名保留输入，放在 `inputs` 目录，由保管方管理其生命周期。下载暂存与 Outbox 使用同一卷。

```json
{
  "role": "worker",
  "node_id": "one",
  "data_kind": "recorded",
  "state": "state/worker",
  "inputs": "retained",
  "outbox": {"soft": 367001600, "hard": 524288000, "reserve": 2147483648},
  "memory_reserve": 268435456,
  "limits": {"connections": 1},
  "control": {
    "origin": "https://control.internal.invalid:8443",
    "token_file": "private/one.token",
    "ca_file": "private/ca.crt"
  },
  "listen": {
    "host": "one.internal.invalid",
    "port": 8444,
    "cert_file": "private/server.crt",
    "key_file": "private/server.key",
    "token_files": {"pc": "private/reader.token"}
  }
}
```

**接收与结算端** 在 Windows 上分进程拉取和消费。示例保留前台内存 4 GiB，冷备目录须由部署方事先挂载为独立、可持久同步与原子发布的受控存储。初始化前验证实际远端身份、余量、文件锁和同卷发布语义。不要在挂载失联时重新初始化本地同名目录。

```json
{
  "role": "consumer",
  "consumer_id": "pc",
  "data_kind": "recorded",
  "isolation": "retained_only",
  "state": "state/pilot",
  "control": {
    "origin": "https://control.internal.invalid:8443",
    "token_file": "private/pc.token",
    "ca_file": "private/ca.crt"
  },
  "readers": {
    "one": {
      "origin": "https://one.internal.invalid:8444",
      "token_file": "private/reader.token",
      "ca_file": "private/ca.crt"
    }
  },
  "inbox": {"disk_reserve": 10737418240, "backlog_bytes": 4294967296, "memory_reserve": 4294967296},
  "consume": {"processes": 2, "limit": 16},
  "review_config": "private/review.json",
  "vault": {"root": "cold-mount/pilot", "vault_id": "pilot-a", "reserve": 4294967296, "quota": 8589934592}
}
```

`review_config` 引用现有节点的 `baseline`、`audit`、`model`、`reviewed_pointer`、`data_kind` 和 `source_review`。其中 `source_review` 必须明确 `data_kind`、`rule_version` 与适用规则。旧配置中的数据库、缓存和服务写路径不会继承。审核规则按原来的来源、真实路径、时间语义和版本绑定。每包保留原件摘要和实际物理行，审核输入的摘要对应接收的压缩包。仅绑定完整原件 `input_sha256` 的旧规则不能自动套用到分包。此种情况需保留缺口，用原件或经正式审核的规则处理，不能扩大信任范围来通过对照。

所有角色均可设置 `limits`。默认压缩 16 MiB、解压 64 MiB、单行 1 MiB、2,000 条、60 秒、RPC 1 MiB、每页 64 项、超时 30 秒、连接数 4。秒数按记录边界检查。压缩帧带校验和，记录数包含拒收行。接收端按包上限保留空间，单节点串行、跨节点按连接和内存上限并行。内存不足或达到水位时暂停领取或拉取。接收端只有完成本机持久化并核对文件与收据后才发 ACK。对不可重取的证据设置 `offsite-durable`，还需先验证异地副本。

## 3. 历史冻结与对照

1. 在各保管端制作只读清单。在当地配置中加 `inventory`，例如 `{"databases":{"queue":"old/queue.sqlite3","authority":"old/source.sqlite"},"assets":{"pointer":"old/current-reviewed.json","ledger":"old/reviewed.jsonl"}}`。数据库使用 SQLite 在线备份，普通文件只传入已停止变化的版本。不要直接复制活跃 WAL 主文件。每台保管端可独立列出实际存在的文件。保管人需另外保存对应 results、已接受证据和旧版本程序，记录归档位置和恢复方法。
2. 输出目录必须是新目录。检查 `inventory.json` 中的 `files` 和 `missing`，不要把缺失表视为零成本或任务完成。对历史缺口使用 [D124 workplan](D124_EVIDENCE_WORKPLAN.md) 中已有的 `--queue-state` 或 `--worker-state` 命令，按实存的 parser、sidecar 和原件定位处理。
3. 先用历史正例原有的 B、累计 A 指针、规则和保留原件运行 `replay`。输入为下节格式的单条 JSON，限定 `retained`、完整对象和 `local-durable`。它独立运行旧 `parse_to_file`、`review_to_file`、`settle --reviewed` 和 D140，逐项比对合格键、原始见证位置、累计集合和十进制净 EED。一致才生成 `comparison.json`。检查实际对照是否确为历史正收益样本。两条路径结果均为零只证明该样本相符。此目录和结果不能导入生产。
4. 真正试点前，改用试点当时完整的最新 A 及版本。先执行 `init-vault`、`freeze` 和无新包的首次 `consume`，再在全新目录试恢复。冻结时用既有 BaselineIndex 核验 B 并检查 A 不与 B 重叠，复核权重和数据身份。供应旧结算库时还会比较逐键集合并保留已存结算回执和见证。记录 `authority/frozen.json` 中旧版本、缺件、隔离方式、累计键数和 EED。新试点独立编号，旧发布指针保持不变。

```sh
python -m creeperman.d140 --config custodian.json inventory work/history
python -m creeperman.d140 --config historical-pc.json replay work/check-positive --admission private/positive.json --original private/positive.cdxj.gz
python -m creeperman.d140 --config pc.json init-vault
python -m creeperman.d140 --config pc.json freeze --prior-db work/history/authority.sqlite
python -m creeperman.d140 --config pc.json consume
python -m creeperman.d140 --config pc.json restore work/check-initial
```

`--prior-db` 应指定与当前完整指针对应的来源结算库。只持有完整、非空、带 `host_years` 的可信 recorded 发布时可以省略，未提供的历史数据库会进入缺件清单。禁止用最近的 delta、历史报告里的汇总数或合成账本代替真实 A。若模型、匹配的规则版本、基线或账本无法核实，先补齐并在新目录冻结。

## 4. 导入确切任务

从已获准的来源描述生成每行一个对象的 UTF-8 JSONL。可直接参照演练目录 `admissions.jsonl` 的结构。以下字段构成一条任务。

| 字段 | 取值与约束 |
| --- | --- |
| `source` | 既有来源描述，含 `source_id`、`origin_family`、`source_url`、`format="cdxj"`、`source_role="original"`、`input={"sha256":…,"bytes":…}`、具体来源语义或可核验的来源关系 |
| `provider`、`contract` | 服务预算归属及来源合同版本。与旧系统完整 CDXJ 合同一致时用 `source-execution-v1` |
| `transport` | `retained` 从指定保管端读取，`https` 仅限明确批准的完整原件 |
| `node_id` | 只在一个节点保管的原件应指定该节点 |
| `start`、`end` | 物理行从 1 起，左闭右开，省略 end 或传 null 表示到经验证的 EOF |
| `output_max_bytes` | 每次尝试的实际压缩输出总上限，必须能容纳至少一个独立帧，不能大于 Worker 的硬水位 |
| `priority`、`not_before` | 可选整数优先级、UTC 的 Unix 秒数。默认均为 0 |
| `durability` | 默认 `local-durable`，或使用 `offsite-durable` |
| `requests_max`、`bytes_max` | 仅 HTTPS 设置，包含 robots、重定向和可能的 EOF 检查。保留材料为 0 |

调用原有 `source_queue_relevance.evaluate`。只有允许完整消费的描述能入队。范围据实取自来源本身或具体成员的证据。旧任务原样保留，不能用书名、上传年或臆造的时间范围绕过准入。查询不加 200 或 HTML 前筛。保留原始日期、状态、MIME、摘要和物理行，审核层才决定年度资格。日期冲突和缺年留待补证，www 与不带 www 的主机独立。排除 Common Crawl。

```sh
python -m creeperman.d140 --config frontier.json enqueue private/admissions.jsonl --history work/history
```

逐行提交，可重复导入。优先在旧库的保管节点核对历史，不要把大型旧库或正文复制到 GCP。`--history` 指向可在本地或只读挂载中校验的一致清单。清单及来源库中已声明的数据类型必须匹配。`queue` 对应任务回执和服务授权，`source` 对应来源关系，未单列 `source` 时查 `authority`。带 `candidate_id` 或 `source_document_id` 的任务需要相应的来源快照，历史重放也可加同一选项。导入时验证清单摘要，只匹配同一完整对象、来源、URL、合同和可复核解析器版本，要求已提交租约及匹配的结果摘要。部分、拒收、条件不明、不同版次或不兼容范围保留复查。已确认历史范围记入新库的 `TERMINAL/historical_scope_complete`，重复导入不会重领。无历史库时省略该选项，输入须由保管方先行筛选。输入原件以 `inputs/<sha256>` 命名，跨节点传递的只有任务描述和授权。

### 授权联网的额外条件

默认使用 `isolation="retained_only"`，配置中不放 providers。真实试点需要服务方允许，明确旧系统已经暂停该提供方或另有独立合法配额，再分别记录 `old_provider_paused` 或 `separate_quota`。前者的 HTTPS 导入必须带 `--history`，首次发放前导入旧请求、字节和冷却。旧网络账本缺失时停止该项联网迁移。未知结果和存在重发歧义的旧授权保守占用当期额度。若多个旧库分别使用同一服务，还应先由保管人对齐总额，只提供已扣除其他开销的可用额度。没有显式隔离时不要运行并行采集。

在 `frontier.providers` 中按同一真实服务配置唯一预算所有者。以下数字仅说明字段，不代表授权。

```json
{
  "provider-id": {
    "hosts": ["archive.example.org"],
    "window_seconds": 3600,
    "interval_s": 10,
    "requests": 2,
    "bytes": 2097152
  }
}
```

服务主机名使用规范小写值。每个服务同一时刻只发一张授权，按 UTC 固定窗口预留，实际消耗只按原授权核销。不要把滚动窗口、日限、跨账号限额直接等同于这个固定窗口。若无法给出满足全部政策的保守上限，维持离线模式。配置真实、稳定且带联系信息的 Worker `agent`。使用仓库的 robots 规则、受控公网 HTTPS 和限流反馈。只允许同源的 robots 跳转，原件跳转或版本改变需人工复核。正文和临时原件不会发往 Frontier。

每张授权按一个完整输入预留临时空间。分页或输出预算用尽后，仅按完整物理行推进游标。续读 gzip 可能从头扫描，HTTPS 续做可能重新获取完整对象，必须重新申请额度。优先选小分片、保留原件或足以一次容纳整个对象的预算。不可对昂贵容器套用此路径。

## 5. 分开运行、暂停和恢复

每行是一个独立前台进程，交给现有服务管理器运行。先启动控制服务和文件服务，再启动采集。接收和结算可以晚些启动。命令不带 `--continuous` 时只做一轮。不同进程可设置各自的停止或暂停文件，路径按本机环境填写。

```sh
python -m creeperman.d140 --config frontier.json serve
python -m creeperman.d140 --config one.json serve
python -m creeperman.d140 --config one.json work --continuous --pause-file work/pause --stop-file work/stop-worker
python -m creeperman.d140 --config pc.json pull --continuous --stop-file work/stop-pull
python -m creeperman.d140 --config pc.json consume --continuous --stop-file work/stop-consume
```

- Worker 先恢复领取、执行或报告日志。丢响应后重放同一请求，过期结果保留 late 标记，不改后继所有权。调度按优先级、可执行时间和排队顺序分配。暂停、软上限或内存压力下继续 `limit=0` 领取清理许可和上报 cleaned。空闲时默认 45 秒再加抖动，服务退避更长时遵守退避。
- 文件服务仅提供已登记包的 `GET/HEAD /v1/batches/<batch_id>`。接收端直接向保管节点读取，先写同卷 part，验证 SHA-256、单一完整 zstd 帧、大小、记录数、任务头和逐条原文解释，刷盘再发布。中断后重拉不完整的包，正式文件若冲突则保留并报错。GCP 的 `RECEIVED` 仅表示已接收。
- 接收端在拉取前预留 `backlog_bytes`。`FETCHING` 包括传输中、已发布但尚未核对收据或冷备的包，`RECEIVED` 和 `ACKED` 继续计入积压。未留下完整文件的传输失败进入 `RETRY` 并释放预留。收到匹配的 ACK 后才能开始审核。持续结算只在启动和有待处理工作时打开权威账本。
- 只有 Worker 能删除自己收到匹配授权的文件。读取进行中会延后。文件消失、摘要冲突或 404 时先核对收据、节点和本机磁盘。不要直接删库、删锁或手工改状态。
- 审核进程只生成可校验的 parser 和 sidecar。结算进程独占本机写锁，按当前累计 A 在同一事务中复核边际增量，合并发布。中断时先用原版本策略完成未发布的一组。重复收据在本次输出显示 `idempotent=true`、净增为零，原值保留在 `receipt_count` 和 `receipt_eed`。已经进入证据目录的包可重审，审核策略内容改变会产生新版本。改变权威、计分模型或账本规则版本需单独对账迁移。
- 软水位只阻止新领取。要完全停机，先暂停新任务并排清在途报告、ACK 和 cleaned，再停止循环和服务。保持状态目录，恢复时以同一节点身份启动。升级解析器或调整包大小前先排清旧版本在途交付，保留可读旧证据的程序版本。

| 人工处置 | 命令及结果 |
| --- | --- |
| 修复缺失原件、增加单任务预算 | `python -m creeperman.d140 --config frontier.json resume TASK_ID --reason repaired --output-max-bytes 16777216`。仅对同版本 BLOCKED 有效，保留原游标和冷却 |
| 确认 PENDING 已不可找回 | `python -m creeperman.d140 --config frontier.json lost BATCH_ID --reason verified_disk_loss --recover`。保留诊断，另排该包确切行范围。不可补采时省略 `--recover` 并记录原因 |
| 规则更新后重审 | `python -m creeperman.d140 --config pc.json rereview BATCH_ID` 后运行 `consume`。不重新访问来源 |
| 从已审核包找回原文 | `python -m creeperman.d140 --config pc.json evidence PAYLOAD_SHA256 --line 17` 使用裁决的 `source_ref.sha256` 和 `record_locator` 中的物理行号。验证整包后返回当前相对位置和该条原文，省略行号只输出定位。输出含敏感原文，保留在受控节点 |
| 汇总现有证据缺口 | `python -m creeperman.d140 --config pc.json workplan work/gaps`。沿用既有补证工作单，不自动发起查询 |
| 恢复账本 | 先停写。执行 `python -m creeperman.d140 --config pc.json restore work/restored`，可用 `--version SHA256` 固定历史版本。只允许新目录，先核验整链、当前 A、增量、模型、证据、审核和结算收据 |
| 找回异地已收妥的未结算包 | 核验后将接收端私有配置的 state 指向恢复目录。执行 `python -m creeperman.d140 --config restored-pc.json recover-received`，可加 `--batch BATCH_ID`。每次最多处理一页，随后用 `pull` 对账原始 ACK，再 `consume` |

冷备每个版本包含完整权威 SQLite 一致快照、当前累计 A、指针与增量、模型、审核身份、处理过的 Inbox 状态以及新增证据和回执。大于等于 16 KiB 的未压缩文件在本机逐个流式尝试 zstd，变小才采用。压缩对象同时绑定原始和存储字节的摘要、大小。已封装的证据包保持字节不变。文件按内容去重，最后发布版本清单和 HEAD。默认只存 B 的逐年摘要与身份，另从原竞赛包恢复并校验 B。定期在独立目录恢复，核对 `verified.json`。恢复旧版本只用于演练或明确对账，不能直接回退当前写者。备份需要本机 SQLite 快照和最大待压缩文件的临时空间。每轮完整 SQLite 快照会占用空间，须监测实际冷备增长和余额。达到配额时暂停对应备份和新增消费，保留待备份记录并在恢复空间后重试。没有依据删除历史版本。

本机 `status` 的 `checkpoint.version` 应与冷备最新版本一致。`checkpoint.unfinished` 表示本机还有写入待核对。若在发布 HEAD 后中断，重启 `consume` 会核对上一个版本、本次请求、账本摘要和修订号，再补记同一版本。出现 `cold checkpoint diverged` 时停止结算，核对挂载、恢复点、唯一写者和 HEAD。不要手工移动指针或重置接收库。版本核对不能替代正式切换时的停写。

**数据丢失窗口**随策略变化。`local-durable` 的云端副本可能已经清理，在下次成功冷备前发生本机磁盘丢失，仍需从来源补取并核对已确认的批次。`offsite-durable` 将包和接收收据先存入异地，失联或空间不足时不发 ACK。正常断网不等同于磁盘损坏。不要把一次目录恢复演练当成真实的恢复点承诺。

## 6. 可核验的指标与上线条件

```sh
python -m creeperman.d140 --config frontier.json status
python -m creeperman.d140 --config one.json status
python -m creeperman.d140 --config pc.json status
python -m creeperman.d140 --config frontier.json attempts work/attempts.jsonl
python -m creeperman.d140 --config pc.json funnel work/funnel.jsonl
```

结束一次隔离试点后暂停新领取，排完报告、交付和结算，暂时停止接收和结算循环。在 Frontier 导出 `attempts` 后，将 `attempts.jsonl` 和同目录的 `attempts.jsonl.receipt.json` 通过受控通道带到接收端。回执绑定同一快照的任务状态、去重操作次数、文件长度、行数和摘要。摘要用于检查传输完整性，文件和回执的来源仍须可信。以下命令做一次全量核对，需要本机临时 SQLite 空间。

```sh
python -m creeperman.d140 --config pc.json trial-report work/trial-audit.json --attempts work/attempts.jsonl
```

报告覆盖这一套隔离库的完整历史。只在确知同一试点完整历时和接收端在线时间时附加 `--elapsed-seconds`、`--online-seconds`。每包只取当前审核版本。按来源原件和物理行身份去重观察，再按精确主机和年份合并审核键。核对各版收据、累计 A 的每个键和模型权重，以当前 A 中有本机结算收据的非历史键计算本轮净值。历史保留键、审核合格键与净新增分开报告。时间未提供、分母为零或尚有未对账项时，相应比率为空。响应体 GiB 与通过摘要校验的输入 GiB 分列，后者包含按原件重复校验的字节，不代表物理磁盘吞吐。试点结果不自动并入生产。

- `status` 是显式巡检。控制端给出任务、退避、授权、晚报、积压和冲突，`handler_before_commit` 是提交前处理时间。配置 `rpc_events=true` 可在 Worker 和接收进程的标准输出记录含重试的客户端耗时。用该值求真正的 RPC P50/P95。按同一窗口分别采集服务 PID 的磁盘读写、RSS 峰值和系统压力，不能用巡检进程的 RSS 替代服务占用。
- `attempts` 每次尝试一行，含确切范围、实际读取、重复扫过的前缀、授权、成本确定性和各包转移时间。HTTP 字节为应用实际读取的响应体，未知响应保持预留。没有持久化结果的请求不能按零计。接收端的传输计数独立于来源成本。
- `funnel` 每包每个已处理审核版本一行。用 `task_id`、`attempt_id`、`batch_id` 和版本连接两份导出。按物理行身份核对重复读取，跨包唯一主机、定年键和合格键用 `trial-report` 核对，不能直接相加。来源请求是尝试级成本，避免按批次重复累计。分别报告未定年、证据缺口、B 命中、A 命中和权威新增。合成或历史重放永远不计入生产分子。
- 真实验收固定同一输入、时间窗、配额和 B/A 版本。与 D139 对比每个完成任务的 RPC、写事务和磁盘压力。只对已对齐的净 EED 和实际分母计算每日、每次请求、每读取 GiB 或每在线小时收益。分母为零或不明时留空。跨机耗时只在确认时钟同步后解释。

**现场还需验证**正式历史正例、新来源未消费范围、Windows 实际离线再上线、Azure 同时采集与发送及冷备时的内存峰值、真实存储持久性、冷备滞后和完整恢复。实测零收益应追到具体解析、年份、B/A 命中或规则缺口，再决定下一范围。没有实测不报告云端提升倍数或生产净 EED。

**正式切换和回退**按[规格第 11 节](D140_ASYNC_COLLECTION_IMPLEMENTATION.md#11-实施顺序先点火再切换)执行。先确认旧领取和触发器停止，完成在途预算与交付对账，停旧写者并防止自动重启，再用最终累计 A 重做冻结和恢复校验。试点证据在最终 A 上重审结算。任何时刻仅保留一名生产写者。若回退，先停新写者，保全最新累计 A、回执和未交付状态，完成反向对账。未经用户确认不切换、删除旧运行目录或退役服务。
