# D140 CDXJ 隔离试点运行手册

[冻结规格](D140_ASYNC_COLLECTION_IMPLEMENTATION.md)定义目标和切换条件。这里记录本分支可执行的第一条路径。程序入口是 `python -m creeperman.d140 --config CONFIG COMMAND`，要求 Python 3.11 或更新版本。本文的命令从仓库根目录运行。配置内的相对路径以各自 JSON 所在目录为准，命令行参数中的路径以进程工作目录为准。

**当前范围**为已经准入、已知 SHA-256 和原始字节数的完整 CDXJ 文件或其中一段物理行，支持普通 UTF-8 和 gzip。优先读取原保管节点上的保留材料。经授权的 HTTPS 下载仅支持固定来源和完整对象。发现、目标时期不明时的有界 inspect、大容器、期刊和其他格式继续走原路径。完成真实验收并经用户确认后才切换权威、迁移其他格式或退役旧服务。

## 1. 在新目录演练

```sh
python -m pip install -e ".[test,source,transfer,local]"
python examples/d140_fixture.py work/d140-demo --run
python -m creeperman.d140 --config work/d140-demo/frontier.json status
python -m creeperman.d140 --config work/d140-demo/consumer.json status
python -m pytest -q tests/test_d140_frontier.py tests/test_d140_delivery.py tests/test_d140_local.py tests/test_d140_operator.py tests/test_d140_pipeline.py tests/test_d140_supply.py tests/test_d140_learning.py
```

脚本生成隔离的本机状态、合成 B/A、审核策略、七条原始记录和三个仅供本次演练的随机令牌。它先在同一 B/A 上对照旧路径，随后以独立进程启动两个回环 HTTP 服务。接收进程未启动时生产四包，软水位暂停后上线拉取，完成 ACK、清理、本地并行审核、单写者发布、冷备和恢复。预期 `trial.json` 中 `acked=cleaned=4`，合成差集 2 键、1.2642 EED，`production_contribution="0"`。`audit-trial.json` 应有 6 个唯一主机、5 个定年键、4 个审核合格键、2 条待补证记录。`deduplicated_submissions=2` 表示一次整件重复和一次子范围重复都被拦截。该原件尚有缺口，`training_keys=0`。`agent-plan.json` 给出后续工作单。压缩大小、版本和时间可变。这里使用本机目录模拟冷备，未测试真实 SSD 损坏、主机断电或跨云链路。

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

每次新下载都要给完整输入预留临时空间。分页或输出预算用尽后，仅按完整物理行推进游标。普通文件在流式核验 SHA-256 时定位续读行，识别 CR、LF、CRLF 和无换行的末行。每次尝试仍校验全件，gzip 续读可能从头解压。HTTPS 续做可短期复用同一节点的已校验临时原件。若需要重新下载，必须重新申请额度。优先选小分片、保留原件或足以一次容纳整个对象的预算。不可对昂贵容器套用此路径。

## 5. 分开运行、暂停和恢复

每行是一个独立前台进程，交给现有服务管理器运行。先启动控制服务和文件服务，再启动采集。接收和结算可以晚些启动。命令不带 `--continuous` 时只做一轮。不同进程可设置各自的停止或暂停文件，路径按本机环境填写。

```sh
python -m creeperman.d140 --config frontier.json serve
python -m creeperman.d140 --config one.json serve
python -m creeperman.d140 --config one.json work --continuous --pause-file work/pause --stop-file work/stop-worker
python -m creeperman.d140 --config pc.json pull --continuous --stop-file work/stop-pull
python -m creeperman.d140 --config pc.json consume --continuous --stop-file work/stop-consume
```

- Worker 先恢复领取、执行或报告日志。丢响应后重放同一请求，过期结果保留 late 标记，不改后继所有权。调度遵守显式优先级。默认按可执行时间和排队顺序选择，同级优先复用已校验原件。导入结算反馈后按第 8 节排序。暂停、软上限或内存压力下继续 `limit=0` 领取清理许可和上报 cleaned。空闲时默认 45 秒再加抖动，服务退避更长时遵守退避。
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


## 7. 多节点分工与来源补给

各采集节点必须共享同一套 Frontier 状态和 provider 账本。每个 Worker 使用自己的节点身份和 Outbox。一次原件下载始终由一个节点负责。任务登记、预算预留、报告和交付均沿用原有四接口，以下补给与学习命令都是保管端本地操作。

可用 `python -m pytest -q tests/test_d140_learning.py -k three_nodes` 验证跨轮调度。三个本机 Worker 共享一个调度库，每轮从封存清单读取 6 个原件的分段、整件和整件重投。预期两轮合计只读取 24 行，确认并清理 24 包，得到 12 个整件样本。第二轮第一次选择优先处理上一轮单位字节净收益更高的组。

### 登记重叠范围

按来源 ID、来源族、规范 URL、原始 SHA-256、解析器版本、合同、数据类型和出处绑定保留物理行范围。`[start,end)` 从第 1 行开始，`end=null` 延伸到 EOF。同一绑定下，提交 `[5,11)` 和 `[13,18)` 后再提交整件，只新增 `[1,5)`、`[11,13)`、`[18,EOF)`。不同节点、预算、入队时间或切分方式都不能制造新范围。不同证据关系会保留各自的见证。

- `created` 和 `existing` 是新建任务和之前保留的任务。`PARTITIONED` 表示只领未保留的部分。`ALREADY_RESERVED` 只证明已经有任务。查 `status` 核实该任务处于等待、阻塞、生产完成还是已接收状态。
- 升级前备份控制库，排空在途工作。同版本启动后自动补建索引。旧库中从未领取过的重叠任务会保留原登记，并按已有范围拆分缺口。`TERMINAL/replaced_unstarted_overlap` 指向替代任务，不能当作完成收据。已有尝试出现冲突时，程序保留原租约和成本，阻止冲突任务自动再次派发。遇到 `BLOCKED/legacy_overlap` 先逐一核对旧覆盖和在途回报。只有明确需要重做当前游标之后的完整范围时才用 `resume`，理由写清重做依据。
- 优先把保留材料用 `node_id` 指派给实际保管方。未指定节点的任务若发现本地缺少原件，可以由其他兼容节点接手。确认缺件的节点不会反复领取同一任务。全部缺件或指定节点缺件时进入阻塞，恢复文件后用 `resume`。摘要错误仍需诊断。
- 租约到期前，Worker 有新进展才用 `claim_batch(limit=0)` 续处理时间。续租不增加网络额度，也不延长原有发请求期限。暂时失联、租约到期、部分写入和显式丢失修复仍可能导致物理重试。晚报单独记账，不能覆盖继任节点的游标。跨尝试按来源记录和最终精确主机年核对重复。
- `frontier.input_hold_seconds` 默认 300，设 0 可关闭复用。仅在同 provider、URL、输入摘要、字节数、数据类型一致且有可接续任务时，暂留一个已验证对象。续用授权为 0 请求、0 下载字节，复用前重新验件。超期或接管后允许按新授权下载。节点重连后自动释放不再持有的临时文件。可用 `attempts` 的 `reused_from`、`expires`、`lease_until` 和 `renewals` 对账。
- 接收端按节点并发、节点内串行传件。任何节点完成一组或约一秒到时，单个 ACK 写者确认已持久化的包。一次节点连接失败或服务要求退避，释放未请求文件的预留，并保存节点重试时间。接收、本机审核和后续采集可以重叠。连续审核只在并发度不变的相邻轮次复用子进程，每轮重新获取审核快照。空闲、暂停、缩容和退出时释放进程池。


### 持续补给

把 `supply` 作为 `frontier.json` 的顶层字段。以下示例的数值只控制就绪工作量和单轮检查行数，不限制每日来源总量。没有历史依赖时省略 `history`。

```json
{
  "supply": {
    "directory": "private/approved",
    "history": "private/history",
    "low": 2,
    "high": 6,
    "page": 32,
    "max_pending": 128
  }
}
```

`low`、`high` 按兼容 Worker 计。共享任务只占一个名额，已绑定任务只抵扣对应节点的缺口。低于低水位后补到高水位再停止。未到执行时间、提供方冷却或额度不足的任务不计入可用余量。`max_pending` 约束 READY 和 DEFERRED 的总积压，默认是高水位乘节点数再乘 8。每条输入作为整体提交，遇到多段缺口可一次越过水位。领取时还会实时核对内存和磁盘。水位按任务数估计，实际足够运行多久要结合来源耗时和交付压力测量。

1. 来源保管人把第 4 节格式的获准任务写入新的私有 JSONL。完成写入后用 `seal-sources` 发布同名 `.receipt.json`。也可从冻结 D139 队列执行 `export-sources`，它已封存输出。只能选一种生成方式。
2. 用可信通道先传清单、后传回执到 `directory`，同一文件名只使用一次。文件和回执都必须来自受控目录。摘要检查防止截断和误改，不能鉴别提交人身份。不同来源按独立文件提交，补给器按文件轮转。
3. 在 Frontier 运行 `supply`。每行重新检查来源准入。登记任务、行摘要、处理结果和文件游标在同一个事务中提交。重启续读，不重置授权或旧任务。`--pause-file` 和 `--stop-file` 控制补给进程。

```sh
python -m creeperman.d140 --config frontier.json seal-sources private/approved/catalog-001.jsonl
python -m creeperman.d140 --config one.json export-sources work/retained-001.jsonl --history work/history --inputs inputs --node one --provider archives --output-max-bytes 16777216
python -m creeperman.d140 --config frontier.json supply --continuous --pause-file work/pause-supply --stop-file work/stop-supply
python -m creeperman.d140 --config frontier.json status
```

导出前隔离旧系统的对应任务，防止旧 Worker 同时领取。`export-sources` 只读快照，只导出未尝试、无租约、无旧结果、已绑定摘要且保管节点有匹配原件的获准 CDXJ。保留原优先级和最早执行时间。未绑定、缺件、需其他格式或已绑定竞赛操作的条目单独统计。导出命令不修改或停止旧队列。带候选或文档身份的任务仍需要对应发现快照，禁止剥离出处绕过准入。已有 v2 操作仍由 `competition_cycle next` 预留和 `finish` 回写。

| 看到的状态 | 核查动作 |
| --- | --- |
| `buffered` | 已有足够工作量。按 `queue_by_worker` 查看每个节点能领取哪些任务 |
| `replenishing` | 本页完成，继续读取下一页。单次命令只处理一页 |
| `sources_exhausted` | 当前没有未读清单。用 `agent-plan` 检查具体来源缺口，补充有新见证的清单 |
| `backpressure` | 待执行积压达到上限。分别检查 `provider_wait`、`not_due`、`original_missing`、节点实际运行情况和接收积压 |
| `REJECTED` / `QUARANTINED` | 查看 `supply.rejections`、`supply_files` 和 `supply_receipts` 的行号及校验值。错误行不阻塞后续行。更正后以新文件名封存，已登记范围照常去重 |
| `upgrade_pending` | 只读巡检发现旧版库。备份并停妥旧服务后，用同一提交的 Frontier 启动补建索引 |

## 8. 把审核结果回传给调度器

在本机完成结算和冷备后显式导出一份全量反馈。命令会取得结算锁、复核保留证据、各版侧车、结算收据和最新累计 A。宜在审核轮次之间运行。反馈没有主机年明细、URL、证据正文或 B/A 文件。通过受控通道带回 JSONL 与回执，从可信的导出输出独立核对 `receipt_sha256`，再在 Frontier 导入。

```sh
python -m creeperman.d140 --config pc.json feedback work/feedback-001.jsonl
python -m creeperman.d140 --config frontier.json learn private/feedback-001.jsonl --receipt-sha256 RECEIPT_SHA256
python -m creeperman.d140 --config frontier.json agent-plan work/agent-001.json
```

- 用本机 `discovery_seen` 中非历史键的首次结算记录分配净收益，以万分之一 EED 的整数单位计量。重审不能再次加分。按实际请求、响应体字节、原始字节和采集加审核的活跃毫秒分别记录成本。活跃毫秒不等于跨机墙钟时间。
- 导入时核对消费者、数据类型、原始冻结、发布修订、批次及接收回执。重放同一份反馈幂等。新快照必须包含之前的审核历史。缺记录、旧版、跨库或摘要不符时停止导入。操作只更新调度特征，不写回结算账本。
- 同一原始 SHA-256 最多贡献一个样本。要求同一证据关系从第 1 行连续覆盖到 EOF，全部尝试已知、正常收妥、同一最新审核版本并完成结算。分段跨 provider 或混用保留件与 HTTPS 时标记为 `mixed_acquisition`，保留各段的实耗和结算，整件不参与排序学习。独立见证混合、晚报、失件、未定年、未审核、解析拒收、缺口或只做过局部范围都保留诊断。已裁决但在 B 或当前 A 中的零净增与未知结果分开处理。
- 学习组按来源族、解析器版本、合同、传输模式和 provider 隔离。`frontier.decision_window` 默认 16，可设 1 至 64。排序只在相同显式优先级的合格窗口内比较，优先已核验原件及续做。默认每组至少两个成熟原件，按净 EED 与输入字节之比排序。默认每 5 次选择安排一次探索，优先尝试样本较少的组。每逢第 10 次则保留原排队顺序。没有可用正收益也能继续工作。无永久来源封禁。
- `status.strategy` 给出当前策略、模型和待反馈数。`choices` 保存当时真实可见的窗口、特征、节点容量、策略和派发身份。程序不会补造过去的决策、随机概率或 v2 预留。仅在实际导入反馈后开始记录学习决策。


## 9. Agent 如何交付可复用成果

`agent-plan` 由保管人显式生成，本地保留。每张工作单绑定具体任务、批次或输入行摘要、观测值和当前实现指纹。Agent 读取工作单，通过下列路径交付。服务没有远程代码执行或自动部署入口。

| 工作单 | 交付及验收 |
| --- | --- |
| `source_supply`、`rejected_source` | 查清来源、关系、目标时代、原件身份和尚未消费的范围。提交可封存的新清单。来源发现与目录提取沿用[既有 Agent 合同](../PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)。缺少见证时保留研究状态 |
| `interpretation` | 在接收端用 `workplan` 定位证据缺口。经独立验证的审核策略可走 `rereview`，保留每版结果。不能由 Agent 自行填写新增键或费用 |
| `blocked_source`、`lease_expiry`、`repeated_prefix` | 先用确切范围和故障条件复现。提交常规分支代码、固定回归和同输入对照。先核实上游退避，禁止用改节点、令牌或 User-Agent 处理限流 |
| `strategy_replay` | 提交限定字段的排序规则，经过登记、留出重放、独立复核和采用收据。只影响后续领取 |

### 代码改动的固定对照

分别在基准和候选检出目录安装对应源码，使用相同测试环境和未修改的评测脚本。输出目录须为新目录。示例路径相对于各自的工作目录，`BASE_RUN` 指向保管方留存的基准输出目录。

```sh
python scripts/benchmark_d140_pipeline.py work/before
python scripts/benchmark_d140_pipeline.py work/after --compare BASE_RUN --agent pipeline-maintainer
```

当前脚本针对 `repeated_prefix`。它核对输入、有效证据和页数，要求实际解码行数下降、物理请求不增加，并执行固定的调度、交付和故障测试。通过后输出 `review.json` 和测试日志，供独立复核。该流程不合并代码、不修改采集授权、不执行工作单携带的命令。复现实例可用基准提交 `5032a9b` 和候选提交 `8526b28`。参见[合成验证记录](../../audit/engineering/d140_pipeline_20261219.json)。

### 排序规则的登记、确认和回滚

从 `agent-plan.json` 的 `context` 原样复制前三个字段，替换提案人和规则。`revision` 是当时实际修订号。`basis` 只能为 `input_bytes`、`network_bytes`、`requests`、`active_ms` 或 `originals`。`min_originals` 为 2 至 64，`explore_every` 为 2 至 10。下例只是候选，分母为零时不能比较。

```json
{
  "incumbent": "CURRENT_RULE_SHA256",
  "revision": 0,
  "feedback": "CURRENT_FEEDBACK_RECEIPT_SHA256",
  "agent": "source-research",
  "rule": {"basis": "active_ms", "min_originals": 3, "explore_every": 5}
}
```

```sh
python -m creeperman.d140 --config frontier.json propose-policy private/proposal.json
python -m creeperman.d140 --config frontier.json evaluate-policy PROPOSAL_ID
python -m creeperman.d140 --config frontier.json adopt-policy PROPOSAL_ID --evaluation EVALUATION_SHA256 --reviewer independent-qa
python -m creeperman.d140 --config frontier.json rollback-policy PROPOSAL_ID --reviewer steward --reason "holdout no longer representative"
```

1. 先运行现行策略、完成审核、导入反馈，积累足够的决策和后续结果，再登记提案。`training.passed=false` 时保留原策略。每次选择只使用当时记录的特征，收益和成本来自随后实际完成的结算。
2. 训练比较通过后，保持原策略和该版反馈，继续接纳登记之后的独立原件。留出范围排除登记前所有来源主机和对象摘要。等这批任务全部审核后导出并导入下一次反馈，再运行 `evaluate-policy`。提前更新模型会结束原模型的留出窗口，样本不足时应重新登记。比较仅使用可独立归因的整件任务，同一原件不在多个比较中重复计入。
3. 两个阶段各要求至少 3 组互不重复且选择不同的完整对照。候选的净收益须严格增加，网络请求和字节不得增加，双方各自的单位成本收益都不能下降。未解决的确认对照不得通过。这些数字只描述已观测候选之间的配对结果，不能推断未来的因果增益或全局最优。
4. 独立复核者核实提案、对照集、收益和费用后，才能用评估输出中的 `evaluation` 采用。程序要求不同的操作者标识，真实身份和权限由部署侧账户控制。回滚仅针对当前采用，写入新修订并保留历史。旧请求继续得到原收据。此流程不改共享策略内核，不替代竞赛 v2 的封存、`improve` 与确认合同。
