# D124：将权威 Hub 与 SQLite 迁往 GCP

本轮提供仓库工具和可执行切换步骤。没有连接或修改生产机器，没有生成生产快照，
没有迁库、强制结束租约或变更检查并发。本文中的路径和地址占位符均在实际部署时
由当前配置读取；生成的 plan、bundle 和配置含私有路径、令牌或证据，保存在私有运维目录。

## 1. 迁移单元由写入关系决定

| 数据或角色 | 实际关系 | 切换安排 |
|---|---|---|
| `source_hub.state/queue.sqlite3` | 租约、许可、成本、检查点身份、恢复回执、D122 todo/outbox、缓存保管关系 | 保留整个数据库中的历史与当前状态 |
| `source_db` | 来源 frontier、共享 provider 时钟、发现策略、全局已审键和结算发布状态 | 与 queue 同时停止写入并快照 |
| Hub state 文件 | `results`、审核侧车、部分 `uploads` 等被数据库引用 | 与数据库一起保留，保持绝对路径 |
| `source-settlement` | 直接读写 queue/source_db；拥有结算收据、先前 A 和发布恢复状态 | 迁移其 state、审核资产、当前 reviewed pointer、ledger 与 delta |
| `source-evidence` | 直接连接 queue/source_db；含补证状态、IA/Arquivo 账本和 Store | 已启用时迁移完整 state；原 provider 状态继续使用 |
| Catalog / Pages / Optical 生产者 | 部分角色直接写 `source_db`，不能通过复制库形成两套入口 | Azure 上先停；GCP 上按混合负载逐项恢复 |
| Worker journals / 原件检查点 | 绑定 worker、原件和确切 Hub URL | 保留在原工作机，不随权威数据库批量搬运 |
| D122 bridge | 直接经 SSH 核验/确认 queue 状态 | 暂停桥接，切换其 Hub SSH 目标和 authority edge，再恢复 |

`source_hub` 的网络许可器同时访问 queue/source_db。`source-settlement` 和
`source-evidence` 也遵守本机数据库事务边界。因此第一阶段将这些权威状态放在同一台
GCP 主机，下载、OCR 和通用解析继续留在 Worker。SQLite WAL 需要同主机共享内存；
网络挂载同一个活跃 SQLite 文件不属于本方案。[SQLite WAL 官方说明](https://www.sqlite.org/wal.html)

GCP 的可用内存与共享 CPU 分开判断。新增约 3 GiB 内存余量支持更好的页缓存，但
其持续计算约束仍存在。Azure 整机负载含 Hub 之外的进程，迁移前需按进程 RSS、CPU、
读取/写入和换页归因。初次切换保留 8 个检查槽、1 个大结果校验槽，暂缓恢复全部生产者，
用实际混合负载决定后续参数。

## 2. 保留 Worker 的 Hub 身份

`source_worker.Journal` 将完整 Hub URL 写入 `binding.json`，启动时会拒绝不一致的
Hub/worker 组合。直接修改配置中的 Hub URL 会使旧 journal 无法继续使用；删除绑定
也不能证明待确认 claim、许可和完成回执属于新 authority。

首轮迁移保持 Worker 当前 URL：**Azure 仅保留 TCP 转发，唯一 Hub 进程及数据库写者
在 GCP**。Azure 旧 Hub 先停止，随后同端口由 `systemd-socket-proxyd` 接收并转发到 GCP。
Bearer token、请求体、流式数据和旧 journal 均保留。该工具支持 socket activation 和远端
TCP 目的地址；模板使用 `Accept=no`。[systemd 官方文档](https://www.freedesktop.org/software/systemd/man/latest/systemd-socket-proxyd.html)

这会保留 Azure 到 GCP 的额外网络一段，真实 RPC P50/P95 和代理 RSS/CPU 必须在验收中
测量。此阶段仍依赖 Azure 的网络入口；以后如需去掉该入口，应另行实现并验证持久状态的
Hub 身份迁移。Tailscale 节点 IP 不能因更换机器而直接视为可移植地址。

若另有 optical-hub 或 replica 客户端，逐个列出其已绑定 URL。未完成各自转发或身份切换
的角色继续保持暂停，避免只恢复 source-hub 就声称全部控制角色已迁移。

## 3. 在停机前完成依赖盘点和目标准备

```sh
python -m creeperman.hub_migration inventory \
  --config /PRIVATE/PATH/current-node.json \
  --out /PRIVATE/PATH/hub-plan.json
```

`inventory` 只读配置。它列出常见配置引用、应停止的写者、当前 publication 文件以及
本机原件保管目录，不启动项目服务或打开可写的项目数据库。顶层 `state` 要使用当前部署的
绝对路径，避免不同启动 cwd 带来的歧义。`source_settlement: {}` 与 `source_evidence: {}`
在当前 runtime 中都表示启用；工具会包含已经存在的默认 state。默认 `baseline-index`
若存在也纳入盘点；不存在时只报告缺项，不生成或重建索引。

完成 plan 中 `review_required` 的实际闭包核对：

1. 补入嵌套 optical/replica 配置引用、历史 review/ledger 的 `source_path`、外部 sidecar 和
   私有规则资产；生产数据库中已持久化的绝对路径必须能在目标机找到对应内容。
2. 原件 `custody_roots` 单独处理。它们通常是 Azure 本地 Worker 的缓存，属于
   `source_cache_locations` 记录的保管者。先按现有协议交接或完成并释放；若必须移动该
   保管者，则其 worker_id、完整 journal、检查点和对象要作为另一项明确迁移。
   复制对象目录本身不构成保管转移。其他三台云机和本机缓存继续原地保留。
   仅保留 Azure Worker 也不会让原绝对路径变成 GCP Hub 可读的本地缓存；跨工作机原件
   传输必须先完成对应保管关系的处理。工具拒绝任何与 `custody_roots` 相交的递归 root，
   防止自定义 Hub state 恰为 Worker 缓存祖先时把未完成原件一并打包；先拆分所选 roots。
3. 已在 GCP 存在的不可变基线文件可将对应 root 的 `mode` 从 `copy` 改成 `existing`。
   工具记录其逐文件大小和 SHA-256，安装后仍验证一致；SQLite 文件始终使用快照。
4. 检查 GCP 上原 authority 绝对路径可创建，且不与其现有 Worker state、数据库、inbox
   或其他服务重叠。首次部署保持真实目录路径，不批量改写历史回执中的路径。
5. 根据 plan 所选 roots 估算源快照、传输包、GCP stage、最终数据与临时 WAL 的磁盘空间。
   保留中的原件与当前快照不是可以先删除来腾空间的内容。
6. 准备相同固定代码提交、角色补丁、依赖、私有 token 和审核资产；目标 GCP authority
   使用独立 supervisor state。配置中的 Python/release 路径指向 GCP 实际环境。
   **不能只修改顶层 `state` 或 `node_role`**：前者会改变多项权威数据的默认路径，
   后者不会禁用 `source_worker`。使用下一节的 `target-config` 固定数据路径并移除消费者。

工具接受人为补充的命名 root，例如：

```json
{"extra_bound_sidecars":{"path":"/PRIVATE/ABSOLUTE/SIDECAR/DIRECTORY","mode":"copy"}}
```

把条目加入 plan 的 `roots`。`mode=existing` 仅用于验证后可复用的静态文件；正在更新的
ledger、队列、许可和补证状态使用 `copy`。

## 4. 停止写者并生成一致快照

先在原机保留可恢复的服务配置与自动启动设置，然后按当前部署入口操作：

1. 暂停 D122 桥接，等待已开始的投影 ACK/交接退出；保留 SQS、DynamoDB 和 inbox。
   Lambda 提示不会授予业务租约，队列中的旧提示会在恢复时按当前代次核验。
2. 让 Worker 按既有 stop/drain 方式停止领取并落盘在途 intent/outbox/checkpoint。
   卡死预算回执应先用 D124 恢复修复闭合，保持已读字节与未知成本的真实记录。
3. 停止 Azure 全部相关 controller 写者以及它们的自动恢复入口：Hub、catalog、pages、
   optical、settlement、evidence、replica admission、手工导入/维护任务和 bridge ACK。
   可用现有 `node_supervisor --config NODE_JSON stop` 停止该配置管理的角色；还须处理
   对应 systemd 服务/定时器，防止它们在快照后重新拉起旧 Hub。
4. 确认所有写者均停止后执行：

```sh
python -m creeperman.hub_migration snapshot \
  --plan /PRIVATE/PATH/hub-plan.json \
  --out /PRIVATE/PATH/hub-bundle \
  --writers-stopped --dependencies-reviewed
python -m creeperman.hub_migration verify --bundle /PRIVATE/PATH/hub-bundle
```

两个开关记录已经完成的停写与闭包核对；命令不会停止远端进程，也不会将开关当成
实际进程检查结果。工具按稳定顺序对所有发现的 SQLite 数据库取得 `BEGIN IMMEDIATE`
写入围栏，持有全部围栏期间从独立只读连接执行 `backup()`，再复制引用文件。对已提交
WAL 内容使用 SQLite 备份接口，不用单独 `cp database.sqlite` 代替。
之后检查文件集合/大小/修改时间、逐文件 SHA-256 和数据库 `quick_check`。
发现并发写入或损坏则不发布 bundle。[SQLite 备份接口](https://www.sqlite.org/backup.html)

这些围栏覆盖所选数据库，不能阻止独立进程写旁文件，因此前面的停写步骤仍是跨文件
一致性的前提。生成结果是私有目录，包含敏感配置和证据；只通过已授权私有运维通道传输。

## 5. 在 GCP 验证并暂存

```sh
python -m creeperman.hub_migration verify --bundle /PRIVATE/PATH/hub-bundle
python -m creeperman.hub_migration stage \
  --bundle /PRIVATE/PATH/hub-bundle --out /PRIVATE/PATH/hub-stage
```

`stage` 创建一个新的文件系统镜像目录；例如原 `/a/b/queue.sqlite3` 对应
`hub-stage/a/b/queue.sqlite3`。它拒绝覆盖已存在的 stage，不安装到 live 路径、不启动服务。

在安装窗口用现有部署方式把镜像内容放到原绝对路径；目标 authority 路径必须是空的、
尚未启动的独立目录。`mode=existing` 的文件在 GCP 预置到配置所需位置。保留相应服务
账户所有权和私有权限后，对最终路径验证：

```sh
python -m creeperman.hub_migration verify \
  --bundle /PRIVATE/PATH/hub-bundle --installed-root /
```

该验证必须在第一次启动任何新写者之前完成；启动后，活跃数据库和文件会合法变化。
快照的旧 SHA 不再是在线文件必须保持不变的要求。

### 生成独立管理目录的目标配置

在 GCP 已安装代码和私有资产后，保持原配置文件不变，在**同一个原配置目录**生成新文件：

```sh
python -m creeperman.hub_migration target-config \
  --config /PRIVATE/ORIGINAL/CONFIG/DIRECTORY/node.json \
  --out /PRIVATE/ORIGINAL/CONFIG/DIRECTORY/gcp-authority.json \
  --supervisor-state /PRIVATE/NEW/GCP/AUTHORITY/SUPERVISOR \
  --hub-host GCP_TAILSCALE_IP \
  --python /ACTUAL/GCP/VENV/bin/python \
  --release-root /ACTUAL/GCP/FIXED/RELEASE \
  --report /PRIVATE/PATH/target-config-review.json
```

`--hub-host` 使用实际已核对的本机 IP；`--python` 和 `--release-root` 明确指定当前固定代码
及解释器。若省略后两项，保持原配置中的选择，但仍须满足 GCP 上可用的路径。统一指定
release 时，所有保留组件必须在该版本包含相应入口，不能混入未经核对的旧组件版本。

命令先按原配置和原顶层 state 解析并固定 `source_db`、`optical_db`、`source_hub.state`、
settlement/evidence 的 state、settlement 的 queue state 和默认 `baseline_index`，然后才
更换管理 state。`baseline_index` 只固定原路径；不会替缺失的基线、索引或其他动态资产编造
新文件。新管理目录须独立且为空，不能与已迁移权威数据或原件目录重叠。

命令显式移除 `source_worker`、optical/replica consumer 配置，并移除它们对应的
`component_release_roots` 项，生成的 `runtime_plan` 必须不含消费者。它逐项验证
Hub、settlement 和 evidence 的 `--source-db`、`--state`/`--queue-state` 仍指向原权威路径。
输出报告保留全部 runtime argv，供在首次启动前与安装后的 bundle 路径核对。
没有调用服务、打开业务数据库或修改原配置。当前 GCP Worker 继续使用其原有独立
配置、supervisor state 和 journal；不能把原 Azure worker_id 带入新 authority 服务。

目标配置不能换目录，因引用文件内部也可能有相对路径；相同目录保留这层语义，
不以猜测所有 JSON 字段都是路径的方式批量改写。嵌入 source Hub 的 replica 审核器如未
指定 `replica_config`，命令将其绑定到未修改的原配置，保留其中的 state/journal 身份；
盘点时还须覆盖该 reviewer 的 `replica-stream`、`replica-review` 和 `store` 闭包。
独立 `replica_hub` 的 journal 和 Store 直接绑定顶层 state，当前命令遇到它会拒绝生成。
这类角色须先拆出保留原 state 的专用审核配置，按第 2 节保持暂停直到单独核对完成。
不要删除该角色的历史配置来把受阻的迁移伪装成完整迁移。

以后对 GCP authority 的 start/recover 操作必须显式使用新 `gcp-authority.json`，并确认
系统服务不会同时按旧 `node.json` 启动原角色。原配置是已保留的依赖和回退资料。

## 6. 切换稳定入口和 AWS 桥接

先离线生成转发单元，使用实际的旧监听 IP、GCP Tailscale 目标和已查到的本机可执行路径：

```sh
python -m creeperman.hub_migration proxy-units \
  --listen-url http://OLD_AZURE_TAILSCALE_IP:8790 \
  --target-url http://GCP_TAILSCALE_IP:8790 \
  --executable /ACTUAL/PATH/systemd-socket-proxyd \
  --out /PRIVATE/PATH/hub-forward-units
```

`--listen-url` 需要实际 IP 字面值，示例占位符应替换后使用。生成器拒绝自转发、含额外
路径/凭据的地址及 systemd 特殊字符。它输出 `creeperman-hub-forward.socket` 和
`creeperman-hub-forward.service`；确认旧 Hub 已停止后才安装并启用 socket。
使用 TCP 原样转发，不加入 Hub 不支持的 PROXY protocol 前缀。

逐个核对所有 `binding.json`。Azure 原本机 Worker 可能绑定 `http://127.0.0.1:8790`
或 `http://[::1]:8790`，仅监听 Tailscale IP 无法承接这些 journal。对实际仍要恢复的
本机绑定，在生成命令中分别加 `--additional-listen-url http://127.0.0.1:8790` 或
`--additional-listen-url 'http://[::1]:8790'`，生成同一转发器的额外 `ListenStream`。
不改 Worker 的 URL，也不添加没有业务需要的通配监听。

socket 使用 `FreeBind=yes`，允许在开机时 Tailscale IP 尚未配置前完成绑定，避免
`sockets.target` 先于接口启动导致端口永久失败；实际通信仍须网络就绪。
[systemd socket 官方说明](https://www.freedesktop.org/software/systemd/man/latest/systemd.socket.html)

切换时依次执行：

1. 确认 Azure 自动启动入口不会恢复旧权威写者；在 GCP 启动唯一 Hub，先验证本机及
   Tailscale 端口的认证状态请求、现有租约和待确认回执。保留配置的实际并发预算。
   初次仅启动这一角色：

   ```sh
   python -m creeperman.node_supervisor \
     --config /PRIVATE/ORIGINAL/CONFIG/DIRECTORY/gcp-authority.json \
     restart-role --role source-hub
   ```

   目标 runtime plan 仍保留待逐项恢复的生产者。此时不能执行整组 `start`、`restart` 或
   `run`，也不能启用会自动恢复全部组件的 systemd 入口；这些入口会把尚未验收的角色一起
   启动。逐项验收期间由操作窗口监视服务，角色退出后仍用该角色入口恢复。
2. 在 Azure 安装生成的两个单元，执行 `systemctl daemon-reload`，再
   `systemctl enable --now creeperman-hub-forward.socket`。由 Worker 当前 URL 检查路由。
3. 每次恢复一个 Worker，核对同一 worker_id、同一 journal 的旧 intent/outbox 重放、
   到期任务重领和原件缓存复用。迁移耗时可能使真实租约到期；按现有恢复协议处理，
   保留真实 deadline，不为了让旧 token 存活而改时间。
4. 桥接设置 `CREEPERMAN_BRIDGE_HUB_NODE=gcp` 与
   `CREEPERMAN_BRIDGE_HUB_EDGE=/PRIVATE/ABSOLUTE/GCP/AUTHORITY/EDGE`，指向已迁移的
   `source-hub/queue.sqlite3` 所在 authority edge。这个目录须提供桥接远端使用的 venv。
   原 AWS/SY2/GCP worker 的交接路由保持各自 worker edge。先执行桥接 check，再恢复
   唯一桥接所有者，验证投影 revision 与后继租约；保留既有 AWS control mode。
5. 在 GCP 逐项启动 settlement/evidence 和确需本地 source_db 的生产者。每恢复一项都记录
   控制延迟、进程 RSS/CPU 和 I/O，再决定下一项；使用同一 `restart-role --role ROLE`
   入口。全部拟运行角色通过验收后，再开启对应整组监督入口；批量解析和 OCR 继续在 Worker。

## 7. 验收和回退

先按同一批任务核对租约、许可、恢复 todo、D122 outbox、parser/review 引用、结算状态和
当前 A 身份。总量一致之外，还要选择实际丢 ACK、已延期和有检查点的任务验证重放。
新增授权、实际读取、累计花费和幂等回执分别记录。

性能比较至少保留两类窗口：低负载的旧 URL→新 Hub RPC 基线，以及恢复 Worker 后的
真实混合负载窗口。记录每个节点的领取/许可/续租/ACK P50/P95、服务端写锁等待、
有效槽秒、GCP 页缓存/换页、Azure 转发进程 CPU/RSS/网络，以及净 EED。附上样本数和
窗口分母；单个 ACK 不计算可靠 P95。代理的连接上限和跨区一段也计入测试。

若 GCP 尚未启动任何写者，撤销转发并恢复 Azure 原状态仍属于首次切换前回退。
**一旦 GCP 启动并写入状态，就以 GCP 为最新事实源。** 回退时先停新写者、暂停桥接和
Worker，再从 GCP 对同一依赖闭包生成新的一致快照，验证后回迁 Azure。不得用旧 Azure
备份覆盖 GCP 已确认的许可、回执、deadline 或新增结算。

Azure 和 GCP 在整个过程中只保留一套活跃权威写者。转发开关与数据库写者开关分别记录。
相同包的两个在线 SQLite 副本不构成高可用复制。

## 工具验收

`python -m pytest -q tests/test_hub_migration.py`：23 项通过。覆盖已提交 WAL 内容、同时
持有两个数据库写入围栏、旁文件变化检测、外部静态资产校验、损坏包拒绝、暂存不覆盖、
空对象启用角色的盘点、默认与显式权威路径固定、真正移除 controller 消费者、发布包入口
核验、原件保管目录重叠拒绝，以及 Tailscale/loopback 转发配置。测试全部使用隔离构造
文件；没有读写生产数据库。
