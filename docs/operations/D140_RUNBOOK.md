# D140 双链采集与离线结算试点运行手册

[冻结规格](D140_ASYNC_COLLECTION_IMPLEMENTATION.md)定义目标和切换条件。发现、迁移边界和现场验收依照[双链迁移清单](D140_META_DISCOVERY_MIGRATION.md)。程序入口是 `python -m creeperman.d140 --config CONFIG COMMAND`，要求 Python 3.11 或更新版本。本文的命令从仓库根目录运行。配置内的相对路径以各自 JSON 所在目录为准，命令行参数中的路径以进程工作目录为准。

**当前范围**包括原有 CDXJ 物理行、Catalog / Pages、固定 D112 期刊生成器和多格式原件。第 2 至 5 节可单独演练保留件。第 7 节接通双链发现、共用预算和分机传件。第 8 至 9 节说明实测回流与独立验收。测试使用合成服务响应，现场必须先核验数据、历史、权限和成本。旧待审不迁入，不删除原库，成熟路径在同类真实验收和部署确认后才可退役。

[弹性节点与 STOP 试点](D140_ELASTIC.md)补充可信登记、资源画像、动态取件、软亲和、同盘恢复、可逆传件和成本核查。切换前请核对实际角色配置、持久卷与发布摘要。

[生产链路核查与升级](D140_PRODUCTION_WIRING_20261226.md)说明只读健康检查、派发与回传积压定位、发布切换和 D139 固定版本的离线对照。

[私有留存件回放与故障复验](D140_RETAINED_WORKLOAD_20261227.md)给出真实 HTML 和已完成任务的回放步骤、各层验收数字、多槽状态及恢复条件。

[单个 Worker 的并行领取](D140_WORKER_PARALLEL_20261227.md)说明双端配置、按需开槽、限流、降槽恢复和队列积压时的实测吞吐。

[下载等待期间的持续派发](D140_DOWNLOAD_PIPELINE_20261227.md)说明单个 Worker 如何领取晚到的新件、发现端如何并行下载和继续补件，以及实网启动间隔与最后签收时间的区别。

[按实测下载延迟调窗和跨来源补件](D140_MULTI_ORIGIN_20261227.md)给出三源目录配置、真实请求重叠、受控限流和复查步骤。

[按任务书扩展历史来源池](D140_RULE_POOL_20261227.md)列出 12 个新增入口、共用站点额度的配置、逐条复核办法和真实签收结果。

[1998 和 2000 年的来源补充](D140_ANNUAL_REVIEW_20261227.md)包括四站补件对照、Webby 与 D-Lib 目录识别、封存 B/A 的只读比对方法。

[动态目录库存和实网空转核查](D140_LIVE_STOCK_20261227.md)说明 25 个入口的合并配置、逐站库存计算、实网额度耗尽与受控断供试验。

[完整小时实测与连续供给配置](D140_CONTINUOUS_SOURCES_20261227.md)记录 23 个授权站、按实际消耗和可用余量提前补源、429/503 接替情况以及单站尾段空转。持续模式使用[当前配置](D140_CONTINUOUS_CONFIG_20261227.json)。旧样例中的 20、24 或 40 次请求仅用于复现实验，有明确约定的服务继续按约定执行。

[从已签收原件扩展目录](D140_DIRECTORY_GROWTH_20261227.md)说明学习文件、并发补件、限流合并、一小时实测和专题导航复核，附 [36 组服务示例](D140_DIRECTORY_GROWTH_CONFIG_20261227.json)。

## 1. 在新目录演练

```sh
python -m pip install -e ".[test,source,d140,linear,local]"
python examples/d140_fixture.py work/d140-demo --run
python -m creeperman.d140 --config work/d140-demo/frontier.json status
python -m creeperman.d140 --config work/d140-demo/consumer.json status
python -B -m pytest -q scripts/d139/autosupply61 tests/test_d140_periodical.py
python -m pytest -q tests/test_d140_dual_pipeline.py tests/test_d140_discovery.py tests/test_d140_documents.py tests/test_d140_local.py
```

脚本生成隔离的本机状态、合成 B/A、审核策略、七条原始记录和三个仅供本次演练的随机令牌。它先在同一 B/A 上对照旧路径，随后以独立进程启动两个回环 HTTP 服务。接收进程未启动时生产四包，软水位暂停后上线拉取，完成 ACK、清理、本地并行审核、单写者发布、冷备和恢复。预期 `trial.json` 中 `acked=cleaned=4`，合成差集 2 键、1.2642 EED，`production_contribution="0"`。`audit-trial.json` 应有 6 个唯一主机、5 个定年键、4 个审核合格键、2 条待补证记录。`deduplicated_submissions=2` 表示一次整件重复和一次子范围重复都被拦截。第七行的 `copyright-1999` 不能定年，`replay/comparison.json` 应报告 `retained_undated_references=1`。该原件尚有缺口，`training_keys=0`。`agent-plan.json` 给出后续工作单。压缩大小、版本和时间可变。这里使用本机目录模拟冷备，未测试真实 SSD 损坏、主机断电或跨云链路。

双链回归运行同一程序的三个 Worker，使用独立令牌和回环 HTTP，分别演练共享目录和分机拉取。接收端未启动时，目录和期刊各自主发布一件。两份重命名重投只增加见证，对照 CDXJ 与两件新发现合计产生三个任务、四包。重启各角色后接收、清理、审核、冷备再恢复。两条引用缺网站年度见证，合成的两键来自 CDXJ。此测试不能证明真实期刊收益或云端供给规模。

可单独运行 `python -m pytest -q tests/test_d140_dual_pipeline.py -k restart`。该例令 Windows 保持离线，发现端从一页 96 版期刊和一页含 20 个文件的目录分批补货，中途重启期刊发现端、Supply 和三个 Worker，再改名重投全部清单。预期只登记 116 个原生对象，另有一个保留索引对照。每份原件只读取一次，含 robots 和元数据在内共 332 次模拟请求。Windows 上线前重新打开控制库和各节点 Outbox，118 包全部确认、清理和审核。24 版为空，另外 72 版和 20 份馆藏文件的引用缺少网站年度见证。只有索引对照提供合成差集，冷备恢复后不会重复结算。

只需配置样例时去掉 `--run`。每次使用新目录。实际运行使用私有配置和独立数据卷，不能将演练输出改名后用于 recorded。保留 SQLite、令牌、原始证据和可识别来源的日志在部署侧。使用受控服务账户，限制配置、私钥和数据目录的读写权限。

## 2. 配置控制、采集与接收角色

各机使用同一提交或从该提交构建的同一 wheel。Windows 保留 TLD 文件、审核规格和冻结模型。安装 wheel 时保留发行包自带的 `share/creeperman` 和 `.dist-info/RECORD`。期刊识别和默认审核从同一安装位置读取 IANA 快照并分别验证摘要。模型、B、累计 A 和私有授权仍由现场提供。仅运行 CDXJ 保留件的 Frontier 可安装 `python -m pip install -e .`，对应 Worker 安装 `python -m pip install -e ".[d140]"`。双链节点按上节安装，版本、校验资产和可用依赖保持一致。统一配置 `data_kind`、线协议限制与兼容的适配器版本。每种角色、每台机器和每次独立试点各用新状态目录。录入前核对硬盘实际余量、内存、系统保留量和冷备占用。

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
  "reuse_http": true,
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

本例通过 `reuse_http` 复用本槽已核销、仍有效的 robots 内容，每个路径继续单独判断。旧配置省略此项时保持关闭。每次重新启动后从空缓存开始。查看[发现到下载的分段实测和配额回放](D140_DISCOVERY_DOWNLOAD_20261227.md)了解何时能减少请求。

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

`review_config` 引用现有节点的 `baseline`、`audit`、`model`、`reviewed_pointer`、`data_kind` 和 `source_review`。其中 `source_review` 必须明确 `data_kind`、`rule_version` 与适用规则。旧配置中的数据库、缓存和服务写路径不会继承。审核规则按原来的来源、真实路径、时间语义和版本绑定。CDXJ v1 每包保留原件摘要和实际物理行，审核输入的摘要对应接收的压缩包。仅绑定完整原件 `input_sha256` 的旧规则不能自动套用到分包。此种情况需保留缺口，用原件或经正式审核的规则处理，不能扩大信任范围来通过对照。v2 另行核验原件、原生解析结果和压缩包的身份、范围和校验值。接收端持有证据包，原件仍由获取方见证。需要读取整原件的规则须有可验证材料才能执行。

所有角色均可设置 `limits`。默认压缩 16 MiB、解压 64 MiB、单行 1 MiB、2,000 条、60 秒、RPC 1 MiB、每页 64 项、超时 30 秒、连接数 4。秒数按记录边界检查。压缩帧带校验和，记录数包含拒收行。接收端按包上限保留空间，单节点串行、跨节点按连接和内存上限并行。内存不足或达到水位时暂停领取或拉取。接收端只有完成本机持久化并核对文件与收据后才发 ACK。对不可重取的证据设置 `offsite-durable`，还需先验证异地副本。

## 3. 历史冻结与对照

1. 在各保管端制作只读清单。在当地配置中加 `inventory`，例如 `{"databases":{"queue":"old/queue.sqlite3","authority":"old/source.sqlite"},"assets":{"pointer":"old/current-reviewed.json","ledger":"old/reviewed.jsonl"}}`。数据库使用 SQLite 在线备份，普通文件只传入已停止变化的版本。不要直接复制活跃 WAL 主文件。每台保管端可独立列出实际存在的文件。保管人需另外保存对应 results、已接受证据和旧版本程序，记录归档位置和恢复方法。
2. 输出目录必须是新目录。检查 `inventory.json` 中的 `files` 和 `missing`，不要把缺失表视为零成本或任务完成。保留已结算账本、已接受证据、完成范围、查询历史、来源关系、现行退避和未决成本。旧待审退出本次迁移，不启动补抓或批量重审。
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

从已获准的来源描述生成每行一个对象的 UTF-8 JSONL。单次 `enqueue` 默认沿用 `supply.history` 的一致快照，显式 `--history` 指定本次快照。馆藏来源用同一 `catalog_db` 或 `catalog_key_file` 核验。带 `query_attempt` 的在线期刊须在当前 Frontier 中查到匹配的查询 URL 和已核销响应摘要。查询尚未上报时，单次导入停止，连续 Supply 暂缓该文件。完成对账后可安全重投。已有完整元数据和 OCR 原件的 `retained` 回放可保留原查询编号。此时核对封存页、版次和两份输入摘要，不跨库使用原查询授权，不计入在线选源样本。下表描述 CDXJ v1 保留件。可直接参照演练目录 `admissions.jsonl` 的结构。以下字段构成一条任务。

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

调用原有 `source_queue_relevance.evaluate`。v1 需要允许完整消费的描述，v2 还可使用有真实历史用途见证的有界试读。范围据实取自来源本身或具体成员的证据。旧任务原样保留，不能用书名、上传年或臆造的时间范围绕过准入。查询不加 200 或 HTML 前筛。保留原始日期、状态、MIME、摘要和物理行，审核层才决定年度资格。日期冲突和缺年留待补证，www 与不带 www 的主机独立。排除 Common Crawl。

```sh
python -m creeperman.d140 --config frontier.json enqueue private/admissions.jsonl --history work/history
```

逐行提交，可重复导入。对于同一获准馆藏文件，目录定位、解析器发布或下载上限的变化不会重新发放任务。已有原件校验声明时，许可描述变化也只补充见证。缺校验声明时继续按原准入规则区分不确定版本。首个任务的预算和耐久性不被新清单改写。冲突的交付要求会被拒绝，需对账。不同实际版本、记录范围或提取合同分别核验。

优先在旧库的保管节点核对历史，不要把大型旧库或正文复制到 GCP。`--history` 指向可在本地或只读挂载中校验的一致清单。清单及来源库中已声明的数据类型必须匹配。`queue` 对应任务回执和服务授权，`source` 对应来源关系，未单列 `source` 时查 `authority`。带 `candidate_id` 或 `source_document_id` 的任务需要相应的来源快照，历史重放也可加同一选项。导入时验证清单摘要，只匹配同一完整对象、来源、URL、合同和可复核解析器版本，要求已提交租约及匹配的结果摘要。部分、拒收、条件不明、不同版次或不兼容范围保留复查。已确认历史范围记入新库的 `TERMINAL/historical_scope_complete`，重复导入不会重领。无历史库时省略该选项，输入须由保管方先行筛选。输入原件以 `inputs/<sha256>` 命名，跨节点传递的只有任务描述和授权。

### 新发现原件与原生证据

- 复用 `source_execution` 的 `text`、`html`、`tei`、`json-metadata`、`cdx`、`cdxj`、`urls`、`hosts`。`periodical` 只取 IA 元数据和 DjVuTXT。保留 D139 的字面结果，另记可逆的点号周围空白修复。修复项保留原字节位置，仅作线索。目录和元数据刊期一致时绑定出版年份，不能直接生成网站年份。
- `member-range-v1` 单独登记一个成员。将载体 URL、强 ETag 及 `acquisition_qualifiers.container` 的 `format`（`iso9660` 或 `archive-zip`）、`bytes`、`path` 写入来源。外层 `format`、`expected_bytes`、摘要指成员，可选 TXT、HTML、TEI 和最多 2 MiB 的 PDF。逐次按实际传输量扣费。只接受同版本 206。未签发成员授权时不得整件下载。不能用成员完成回执核销整盘。离线 `retained-iso9660-view-v1` 只比较保留原件的 ISO9660 视图，须保留其他视图和成员缺口。
- 在线 ARC/WARC 只接受 `independent-collection-v1`，每件最多 128 MiB，展开最多 512 MiB。安装 warcio。按候选 ID 登记在服务的 `independent_archives`，字段见 `captures.approved`。审核人须核验独立馆藏、Wayback 主索引和 B 对照的原始回执，登记摘要、1996–2001 抓取范围、比对规模及 B 外千分比下限。程序核对登记内容，不代查主索引。零命中仅覆盖已核对的抓取。缺任一凭据时不投放。抓取日期只表示当次观察。
- HTTPS 允许没有 `source.input`，保留可验证的 `expected_bytes`、`checksums`、`etag` 和获取限定。保留件须有已核实的 `input`。新格式按整件准入，省略 `start/end`。新发现 CDXJ 也可走 v2。旧版有完整摘要的普通 CDXJ 仍按物理行工作。
- 普通小对象上限 16 MiB，试读上限 8 MiB。HTTPS 已知大小超过 8 MiB 且不超过 16 MiB 的试读要求强 ETag、至少三次请求额度和精确 206。先读前缀，命中范围后才用同一验证器读余段。校验两个区间与全件后才完成。前缀未命中不算整件空产出。`input_max_bytes` 可以进一步收紧。期刊另核验至多 2 MiB 的元数据和 D139 规定大小的 OCR 文件。为 robots、跳转和未知长度 EOF 留出额度。
- `d140.evidence.v2` 按原件范围 `[1,2)` 记覆盖，观察、链接和拒收数独立。零记录也有收据。多帧共享原件身份，最后一帧才推进输入游标。OCR 的出版日、原生位置和字面 URL 一并保存，出版日不能作为被引用网站的年度证据。
- CDXJ `replay` 逐行比较原始字节、定位与旧解析。旧解析因无效时间戳拒收而新版保留了准确 URL 时，独立复验旧拒收原因、行号和新版完整未定年记录，单列 `retained_undated_references`。它不授予年份。丢失有效解释、凭空定年、合格键或结算差集不一致都不能通过。
- 期刊 `replay` 使用真实搜索页目录和查询回执。保留件准入行附加 `source.input` 与 `source.metadata` 两个完整摘要和长度。使用非默认 OCR 标签时同步指定 `labels_sha256` 及 `--ocr-labels`。原生目录候选需 `--history` 指向可核验的对应来源快照。比较结果包括逐条原生解析内容及定位、审核键与净 EED。

```sh
python -m creeperman.d140 --config historical-pc.json replay work/check-issue --admission private/issue.json --original private/issue_djvu.txt --metadata private/item.json --periodical-pages private/pages
```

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

服务主机名使用规范小写值。每个服务同一时刻只发一张授权，按 UTC 固定窗口预留，实际消耗只按原授权核销。不要把滚动窗口、日限、跨账号限额直接等同于这个固定窗口。若无法给出满足全部政策的保守上限，维持离线模式。配置真实、稳定且带联系信息的 Worker `agent`。使用仓库的 robots 规则、受控公网 HTTPS 和限流反馈。只允许同源的 robots 跳转。v1 不接受原件跳转。v2 每跳均核对授权主机并按新来源检查 robots。期刊可在 IA 唯一预算下显式设置 `ia_item_servers=true`，允许该版次元数据列出的 archive.org 存储节点提供相同 item 和文件。默认关闭。打开后交接历史时同一服务还要扣除旧 archive.org 存储节点的授权、字节和退避。已列入主机表的节点只计算一次。受限馆藏、非预期内容和版本变化停止消费。正文和临时原件不会发往 Frontier。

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

- Worker 先恢复领取、执行或报告日志。丢响应后重放同一请求，过期结果保留 late 标记，不改后继所有权。调度遵守显式优先级。默认按可执行时间和排队顺序选择，同级优先复用已校验原件。导入结算反馈后按第 8 节排序。暂停、软上限或内存压力下继续 `limit=0` 领取清理许可和上报 cleaned。空闲时默认 45 秒再加抖动，服务退避更长时遵守退避。成功核销后若仅剩短暂冷却，且到期有满足配额、版本和空间条件的待领任务，最近完成的 Worker 会收到 `provider_cooldown` 提示。最近取得有效响应的目录或期刊发现通道也可收到 `cooldown` 提示。到期后加少量抖动重新申请，无预留权。未决请求、暂停和空闲节点保持普通等待。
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
| 汇总现有证据缺口 | `python -m creeperman.d140 --config pc.json workplan work/gaps`。沿用补证工作单，按原件跨包行号索引。期刊只将核验过的字面 URL 作为查询线索，保留版次与查询行出处。没有真实 URL 的域名保留缺口。重审批次使用 Windows 上的 `rereview`。不自动查询或加分 |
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

`by_source` 由实际任务见证分为 `catalog`（含 Pages）、`periodical` 和 `other`。`known_requests/known_bytes` 记录获取，`discovery_*` 单列目录开销，`active_ms` 合计发现、获取和历次审核用时。`native_objects` 只统计收妥并已审核的整件，非空和未决可以同时成立。`qualified_weight` 是最新合格 B 外并集的权重，包含已经在 A 的键。跨组不能相加，查 `source_union` 的并集和重叠。`net_eed` 按实际首次结算收据归属，所有组之和须与累计账本净增一致。未完成、未知成本或未决证据会使相应分组的效率为空。全试点效率描述当期已入账产出，不能据此推算未决样本或策略胜负。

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

`low`、`high` 按兼容 Worker 计。共享任务只占一个名额，已绑定任务只抵扣对应节点的缺口。低于低水位后补到高水位再停止。连续模式用只读连接每秒检查本机 SQLite 的变更标记。数据库变更后，有待处理的封存余量或正在等候的查询回执到达时才复查队列水位。回执唤醒只读本机数据库，不向发现端轮询。满足补货条件后由正常写入流程复核，探查本身不改租约或调度状态。未到执行时间、提供方冷却或额度不足的任务不计入可用余量。`max_pending` 约束 READY 和 DEFERRED 的总积压，默认是高水位乘节点数再乘 8。每条输入作为整体提交，遇到多段缺口可一次越过水位。领取时还会实时核对内存和磁盘。水位按任务数估计，实际足够运行多久要结合来源耗时和交付压力测量。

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

### 双链发现与跨机封存

发现端运行一个身份，供期刊、Catalog、Pages 三条循环使用。它可以和某台 Worker 同机，身份、令牌和目录必须独立。它只申请目录请求和发布有见证的清单。GCP 上唯一的 Frontier 负责所有服务额度、任务、租约和交付目录。Windows 不参加云端发现水位。下面取一个已获独立配额的隔离试点说明配置。主机、联系信息、额度、空间、证书均为占位，不能用这些数值推定实际授权。先按第 3、4 节对齐已完成范围、原库未决请求和真实服务许可。

**控制端示例**包含三台统一 Worker、一个发现身份和一个消费者。`providers` 的每项覆盖该服务的全部采集与发现，`discovery.providers` 只限定单次发现授权，额度仍从前者扣除。期刊、IA 目录与实际文件都归 `ia`。若没有独立配额，使用 `old_provider_paused` 和 `supply.history`，先核对旧端停发与成本导入。

```json
{
  "role": "frontier",
  "data_kind": "recorded",
  "state": "state/control",
  "isolation": "separate_quota",
  "frontier": {
    "consumer_id": "pc",
    "workers": {
      "azure": ["cdxj","periodical","text","html","json-metadata","tei","cdx","urls","hosts","iso9660","arc","warc","pdf"],
      "aws-1": ["cdxj","periodical","text","html","json-metadata","tei","cdx","urls","hosts","iso9660","arc","warc","pdf"],
      "sy2": ["cdxj","periodical","text","html","json-metadata","tei","cdx","urls","hosts","iso9660","arc","warc","pdf"],
      "seeder": ["discovery"]
    },
    "providers": {
      "ia": {"hosts":["archive.org"],"window_seconds":3600,"requests":40,"bytes":67108864,"interval_s":10,"ia_item_servers":true},
      "library": {"hosts":["library.example.org"],"window_seconds":3600,"requests":20,"bytes":67108864,"interval_s":10}
    },
    "discovery": {
      "node": "seeder", "low": 2, "high": 4, "online_s": 600,
      "providers": {
        "ia": {"requests_max":3,"bytes_max":3145728},
        "library": {"requests_max":1,"bytes_max":3145728}
      }
    }
  },
  "supply": {
    "directory": "private/approved", "periodical_pages": "private/pages",
    "low": 2, "high": 4, "page": 32, "max_pending": 128,
    "catalog_key_file": "private/catalog.hex",
    "source_reader": {"origin":"https://seed.internal.invalid:8445","token_file":"private/control.reader","ca_file":"private/ca.crt"}
  },
  "listen": {
    "host": "control.internal.invalid", "port": 8443,
    "cert_file": "private/server.crt", "key_file": "private/server.key",
    "token_files": {
      "azure": "private/azure.token", "aws-1": "private/aws.token", "sy2": "private/sy2.token",
      "seeder": "private/seeder.token", "pc": "private/pc.token"
    }
  }
}
```

**发现端示例**使用固定发布 [f6fd207](https://github.com/Qesire/Creeperman/commit/f6fd20784e3adf3bd469507e64550204d7b5fbd9) 的选择与解析逻辑。只使用 D140 入口。`periodical.seed`、`reserved` 和可选 `history` 的契约见[迁移清单第 4.1 节](D140_META_DISCOVERY_MIGRATION.md#41-两条自主发现链分别迁移)。若要交接冻结队列，`inventory.databases` 中登记 `d112` 和 `registry`，执行 `inventory` 后让 `periodical.history` 指向输出目录。缺少旧未分配暂存的原始页时按摘要补齐，不能拿今天的查询结果替代。

```json
{
  "role": "discovery", "node_id": "seeder", "data_kind": "recorded",
  "state": "state/discovery", "directory": "private/sealed", "page": 128,
  "agent": "Creeperman-D140 (contact@example.invalid)",
  "control": {"origin":"https://control.internal.invalid:8443","token_file":"private/seeder.token","ca_file":"private/ca.crt"},
  "listen": {
    "host": "seed.internal.invalid", "port": 8445,
    "cert_file": "private/seed.crt", "key_file": "private/seed.key",
    "token_files": {"control":"private/control.reader"}
  },
  "periodical": {
    "seed": "private/seed.json", "reserved": "private/reserved.gz",
    "options": {
      "provider": "ia", "contract": "source-execution-v1", "transport": "https",
      "requests_max": 6, "bytes_max": 12582912, "output_max_bytes": 8388608
    }
  },
  "catalog": {
    "seeds": "private/source_frontier_seeds.json", "scopes": "private/source_page_scopes.json",
    "providers": ["ia"], "detail_providers": ["ia"],
    "user_agent": "Creeperman-D140 (contact@example.invalid)",
    "catalog_key_file": "private/catalog.hex",
    "routes": {
      "archive.org": {"provider":"ia","contract":"source-execution-v1","requests_max":6,"bytes_max":20971520,"output_max_bytes":8388608},
      "library.example.org": {"provider":"library","contract":"source-execution-v1","requests_max":3,"bytes_max":20971520,"output_max_bytes":8388608}
    }
  }
}
```

- `catalog.seeds/scopes` 使用仓库对应的 JSON 格式，按实际保留馆藏、研究范围和允许的 API 恢复。目录接口和原件主机都要有明确服务归属。`routes` 按原件精确主机配置。示例只展示 IA 与单个馆藏，不能代替原生产配置。
- `catalog_key_file` 是发现端与 Frontier 私下分发的独立 32 字节密钥，文件存 64 位十六进制。它认证准入、见证、来源与路由。控制端凭独立的 `control.reader` 读取封存文件、D112 查询页和回执。不得复用 Worker 令牌。接收文件保存在 `supply.directory/received`，`source_reserve` 默认保留 256 MiB。原始 OCR 和正文不会经 GCP 转发。
- 受控共享目录模式可以省略 `source_reader` 和发现端 `listen/serve`，让 `supply.directory`、`periodical_pages` 分别指向封存目录及 `state/discovery/periodical/pages`。如果控制端可只读核验同一 Catalog 快照，可移除两边的 `catalog_key_file` 并配置 `supply.catalog_db` 指向 `state/discovery/catalog/discovery.sqlite`。不能同时配置两种准入方式。
- 三台 Worker 分别套用第 2 节配置，替换 `node_id`、令牌、服务证书、联系信息和空间限制。顶层 `capabilities` 对应上述各自列表，省略时仅声明 CDXJ。Windows 的 `readers` 只登记三台 Worker。每个 Worker 使用一致的 OCR 标签文件，默认随发行包提供。使用自定义 `ocr_labels` 时，发现端 `periodical.options.labels_sha256` 也须绑定该版本。

先启动控制端、Worker 文件服务、Worker 采集与发现文件服务，再按机器启动以下独立循环。接收和审核沿用第 5 节。例中配置分别保存为 `cloud.json` 和 `discovery.json`。

```sh
python -m creeperman.d140 --config cloud.json serve
python -m creeperman.d140 --config discovery.json serve
python -m creeperman.d140 --config cloud.json supply --continuous --pause-file work/pause-supply
python -m creeperman.d140 --config discovery.json discover --lane periodical --continuous --pause-file work/pause-discovery
python -m creeperman.d140 --config discovery.json discover --lane catalog --continuous --pause-file work/pause-discovery
python -m creeperman.d140 --config discovery.json discover --lane pages --continuous --pause-file work/pause-discovery
python -m creeperman.d140 --config discovery.json status
python -m creeperman.d140 --config cloud.json status
```

发现端 `status` 显示原生查询状态、待发版次、历史处置、馆目与页面任务和未核销日志。`no_online_capacity` 先查 Worker 实际版本、最近领取和可用空间，`awaiting_supply` 查上一份清单，`transfer_unavailable` 查文件服务和余量，`awaiting_witness` 查查询页、授权回报或原生快照。缺见证时游标保留，其他清单可继续。`provider_wait` 保留现行限额和冷却。若出现崩溃，按相同目录、相同提交恢复，禁止清空请求日志或用其他身份重新请求。

同一 IA item 可有多个查询见证，保留其出处并共享消费任务。普通原件按相同获取声明和合同核对。变更解析器不会自动重读已登记 v2 原件。不同原生身份可能指向同一内容，无法仅凭 URL 在下载前完全识别。任务、物理请求、成功覆盖和净新增分别对账。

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


### 向两个生产器回流

经 Windows 和 Frontier 完成上述两次核对后，导出供发现端使用的回执。下例中 `cloud.json` 是第 7 节的控制端配置。保留导出目录内文件名和相对结构。每份回执的摘要从可信的导出结果单独传递。

```sh
python -m creeperman.d140 --config cloud.json selection-feedback work/selection-001.jsonl
python -m creeperman.d140 --config discovery.json catalog-feedback private/selection-001.jsonl --receipt-sha256 SELECTION_RECEIPT_SHA256
python -m creeperman.d140 --config pc.json export-links work/links --limit 32
python -m creeperman.d140 --config discovery.json import-links private/links/ATTEMPT.receipt.json --receipt-sha256 LINK_RECEIPT_SHA256 --max-records 1024
```

- Catalog 复核候选、来源见证和结算事实，按事件去重回写实耗。链接另由 Windows 从完整已处理的原生解析序列重组，核验全件输出摘要后导出。按每个 `attempt` 带回该回执及对应 `results/*.jsonl`。含原始证据的材料留在受控节点。链接仅作为后续发现线索。
- D112 默认运行固定的 10 组 `REFERENCE112`。仅在独立批准后给 `periodical` 加 `"measured":{"path":"private/selection-001.jsonl","receipt_sha256":"SELECTION_RECEIPT_SHA256"}`，同一发现库重新打开时复核本地搜索页、查询与尝试身份。该模式只使用已核实的新样本，不混入旧单位。每组按首次尝试顺序分两半，仍用原稳定性与探索限制。未消费、未裁决、重复、晚报、缺成本、混合版本或尚未发完的页不能充当完整正负样本。全链开销另查 `trial-report`。
- `periodical-stock` 只读导出当前 READY 和 LEASED 版次按系列计数，使用与发现授权相同的上限。目录快照和库存需来自同一决策边界，记录导出的 `at` 与摘要。应等候暂存页全部发布，冻结发现状态后比较。

```sh
python -m creeperman.d140 --config cloud.json periodical-stock work/stock.json
python -m creeperman.d140 --config discovery.json compare-discovery work/control.json --stock private/stock.json --at EPOCH
python -m creeperman.d140 --config discovery.json compare-discovery work/arms.json --stock private/stock.json --at EPOCH --measured private/selection-001.jsonl --receipt-sha256 SELECTION_RECEIPT_SHA256 --agent-trace private/trace.json --trace-sha256 TRACE_SHA256 --asset private/selection.txt
```

`compare-discovery` 在同一只读快照计算原始 D112、仅实测续页、仅 Agent 查询及两者组合的下一次选择。原始查询文件须保留完整检索式或 URL 所在行和另行记载的选择依据。`d140.query-trace.v1` 对应字段和可运行合成例见 [test_d140_query_replay.py](../../tests/test_d140_query_replay.py)。每份最多 64 条，区分 `subagent`、`agent_selected`、`agent_script`，核对原文摘要、行号、系列、年份和独立复核人。仅已存在的 D106 探索机会可被替换。没有证据的组显示 `unavailable`，没有请求、胜者或反事实 EED。不得据此将候选查询自动上线。

## 9. Agent 如何交付可复用成果

`agent-plan` 由保管人显式生成，本地保留。每张工作单绑定具体任务、批次或输入行摘要、观测值和当前实现指纹。Agent 读取工作单，通过下列路径交付。服务没有远程代码执行或自动部署入口。

| 工作单 | 交付及验收 |
| --- | --- |
| `source_supply`、`rejected_source` | 查清来源、关系、目标时代、原件身份和尚未消费的范围。提交可封存的新清单。来源发现与目录提取沿用[既有 Agent 合同](../PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md)。缺少见证时保留研究状态 |
| `interpretation` | 在接收端用 `workplan` 定位证据缺口。经独立验证的审核策略可走 `rereview`，保留每版结果。不能由 Agent 自行填写新增键或费用 |
| `blocked_source`、`lease_expiry`、`repeated_prefix` | 先用确切范围和故障条件复现。提交常规分支代码、固定回归和同输入对照。先核实上游退避，禁止用改节点、令牌或 User-Agent 处理限流 |
| `zero_marginal_yield` | 达到当前最少成熟样本且净权重合计为零的组。区分合法空、结算后无新增和有新增但权重为零。按真实成本和保留范围研究新策略，未决样本不参与，不自动禁用整组 |
| `strategy_replay` | 提交限定字段的排序规则，经过登记、留出重放、独立复核和采用收据。只影响后续领取 |

### 正文规则采用

`parser_factory` 工作单只从已核验的文本提取缺口或拒收产生。按[正文规则工厂](../TEXT_RULE_FACTORY_REPAIR_2026-12-10.md)与现有 RSIforme 固定入口准备训练、独立留出和 RE2 规则。工作单不能替代留出。作者和审核者须分离。

```sh
python -m creeperman.d140 --config cloud.json approve-text-rule work/release.json --plan private/agent-001.json --ticket TICKET_SHA256 --spec private/rule.json --train private/train.json --holdout private/holdout.json --author parser-author --reviewer independent-qa
```

也可从同一张工作单进入已有 RSIforme 流程。在独立 POSIX 研究环境按[既有研究入口](../PARSER_FACTORY_AGENT_HANDOFF_2026-12-07.md#5-交给已有-rsi-研究执行器)准备固定参考 `1f3790a92b830afa62f332b0565835494eaeb38c` 和含明确 `worker.argv` 的私有 `program.json`。仅准备环节使用的配置只需 `role`、`data_kind`、`state`，不会访问 Frontier、读取留出集、调用模型或启动研究 Worker。训练集须含与工作单匹配的真实原件和独立标签，缺件时保持未准备状态。需要执行研究时由保管人按实际授权运行既有控制器，沿用原有存储和预算。

```sh
python -m creeperman.d140 --config research.json prepare-text-research work/research --plan private/agent-001.json --ticket TICKET_SHA256 --spec private/baseline.json --train private/train.json --program private/program.json --rsiforme-root work/rsiforme-reference
rsiforme research-run --store work/research/store
rsiforme research-finalize --store work/research/store
python -m creeperman.d140 --config cloud.json approve-text-rule work/release-rsi.json --plan private/agent-001.json --ticket TICKET_SHA256 --spec work/research/store/research/confirmed-source/candidate_rule.json --train private/train.json --holdout private/holdout.json --author parser-author --reviewer independent-qa --rsi-store work/research/store --rsiforme-root work/rsiforme-reference
```

研究验收在受控 POSIX 环境使用对应控制端快照、工作单及同一实现版本。程序复核训练摘要、归档规则、搜索和独立确认两次执行的证据，再运行正式 QA。通过后只将受控发布包和摘要交给 Frontier。训练分数及 RSI 选中记录均不能授予发布资格或竞赛收益。[离线回归](../../tests/test_d140_text_release.py)使用脚本 Worker 和人工标记的合成样本。

验收会复查工作单、实现版本、诊断原件隔离及独立 QA。经保管方批准后，将 `"text_releases":[{"path":"private/release.json","sha256":"RELEASE_SHA256"}]` 放入控制端 `frontier`。只有后续新任务的服务、主机、来源族、合同、字符集和记录定位都匹配，且节点具备同版 RE2 执行能力才会采用。清单不能直接注入规则。升级前对账并排空旧包，撤回只影响新任务。HTML 及其他解析器维护仍走原规则工厂、独立回归与固定版本发布。

### 代码改动的固定对照

分别在基准和候选检出目录安装对应源码，使用相同测试环境和未修改的评测脚本。输出目录须为新目录。示例路径相对于各自的工作目录，`BASE_RUN` 指向保管方留存的基准输出目录。

```sh
python scripts/benchmark_d140_discovery_download.py --count 8 --size 65536 --lag-ms 10
python scripts/benchmark_d140_supply.py --objects 2500 --page 32
python scripts/benchmark_d140_supply.py --objects 2500 --page 32 --confirmed
python scripts/benchmark_d140_pipeline.py work/before
python scripts/benchmark_d140_pipeline.py work/after --compare BASE_RUN --agent pipeline-maintainer
```

`benchmark_d140_discovery_download.py` 从两路发现开始，走带认证的 HTTP 回环、清单接收、实际派发与下载，直到 Worker 收到成功报告确认。查看[对照与复现方法](D140_DISCOVERY_DOWNLOAD_20261227.md)。这个脚本默认直接输出 JSON。

`benchmark_d140_supply.py` 只计时封存版次登记和本机写锁。`--confirmed` 在计时前让三台模拟 Worker 申报容量，使用本地响应完成发现授权和核销。计时后逐项核对任务、授权及响应摘要。两种模式的 `tasks_sha256` 应相同，带授权的 `confirmed_tasks` 应等于输入数，`discovery_requests` 应为 2。没有原件领取、联网或结算。对照版本、提交数和各轮计时见[离线工程实测](../../audit/engineering/d140_dual_20261220.json)。

`benchmark_d140_pipeline.py` 针对 `repeated_prefix`。它核对输入、有效证据和页数，要求实际解码行数下降、物理请求不增加，并执行固定的调度、交付和故障测试。通过后输出 `review.json` 和测试日志，供独立复核。该流程不合并代码、不修改采集授权、不执行工作单携带的命令。复现实例可用基准提交 `5032a9b` 和候选提交 `8526b28`。参见[合成验证记录](../../audit/engineering/d140_pipeline_20261219.json)。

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

## 基于实测响应的调度

在单个 provider 中设置 `adaptive.initial_s` 可启用自适应。它是首次运行时的估计值。`interval_s` 仍表示明确要求的最小间隔。只有在确认没有该项外部或运营额度时，才可在自适应模式下把 `requests` 或 `bytes` 分别设为 null。小时统计、单任务授权、资源预留、真实服务的限额和冷却继续生效。未启用自适应的配置沿用原行为。

- 每次请求从连接开始计时至收到响应头。仅在响应体成功接收后记入样本，排除正文长度、解析、磁盘写入和主动等待。Worker 在授权内按新旧样本各半平滑，控制端在核销时按同样办法合入本批均值。失败和无法核实的请求不能降低间隔。服务压力会增加延时，后续成功可逐步恢复。服务返回的速率、robots 规则和 Retry-After 独立生效。
- 服务共用同一网络时钟和费用账本。默认每个提供方同时只有一个网络持有者，跨服务可以并行。显式允许并发的自适应提供方按共用授权窗口运行，见[下载流水线](D140_DOWNLOAD_PIPELINE_20261227.md#供给端接线)。进入本地校验或解析后，若持续时间已超过估计的请求间隔，在下一次进度报告时提前交还网络使用权。最终报告仍独立核对成本并且只核销一次。过期、丢失或不确定的请求不能视为未发生。
- Worker 等待时参考已测任务时间和实际容量，醒来后重新检查资格。同一服务内按最近派发顺序轮换可执行的任务类型，类型内继续按原件优先级排序。不同提供方之间保留原有顺序。已领取范围不重派。
- `status` 的 `feedback` 给出各服务的延时估计、站方速率、robots 间隔、样本数、连续失败和任务耗时估计。分开观察 HTTP 完成、Windows 审核与净新增。同一组任务应按请求数、载体和节点分组比较。
- 切换配置先等在途授权明确核销，再核对 SQLite 的 providers 和配置文件一致。保留 window、requests、bytes、next_epoch、未决费用和已接收结果。回退至旧客户端前先停止新领取并完成早交还任务的最终核销，恢复原正整数配额配置和对应的数据库策略，禁止回放旧账本覆盖新增工作。
