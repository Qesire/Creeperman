# 存储、网络、处理和来源调度的联合优化

本轮优化实际调用路径：来源调度、原件保管、空间计账、Hub 原件传输和完整解析。工程对照使用隔离 fixture 和本地 HTTP；没有访问生产节点、下载 47 个生产包、修改审核规则或生成新生产 EED。用户部署后才有新的生产吞吐结果。已知累计仍为 **490 host-year / 317.1713 EED**。

## 1. 来源调度不再每次重算历史请求

`Frontier.choose` 原先在每个选择动作中执行三组历史聚合：按 family 计请求、按 provider 求最近请求、联结 tasks 按 provider/action 求最近请求。Pages 也在每次选择时重新按 scope 统计全部请求。已有的 discovery policy 选择计数优化没有覆盖这两条 HTTP 调度路径。

新增 `source_scheduler_stats`，在实际请求收据的 INSERT、明确身份/时间更正、DELETE 所在事务内更新小型聚合。普通响应完成的 status/headers 更新不重复维护它们。provider/action 时钟继续对应原查询的实际 task 联结，迟到任务、更正和回滚均保留原语义。历史 HTTP 200/404、失败和中断收据没有重写。

旧库首次启动按真实收据回填一次，并把触发器和完成标记放在同一写事务；后续启动只查标记。正常选择不再读取 `attempts` / `page_requests` 历史来计算公平性与请求时钟。每个请求仍服从真实限速、共享 host clock、Retry-After、显式 scope 和配置预算。

未安装显式策略时，catalog 原有 128 个候选的排名窗口现在同时传给 SQL `LIMIT`，让数据库不必为只读取少量前缀而保存完整排序输出。每五次的探索仍选择最早可执行任务；显式策略继续看到所有符合条件的候选。该窗口是一次选择的计算颗粒，不限制总任务数和持续消费量。Pages 在 Python 侧还需排除不可访问路径，因此不在过滤前硬截断其 SQL 候选，避免前 128 条不可执行而挡住后续来源。

有 100,000 条历史请求、128 个相同待选任务的对照，旧 catalog 选择中位耗时 91.14 ms，旧 pages SQL 选择流 5.43 ms。增量聚合版本分别为 2.896 ms 和 0.238 ms；最终精确数值与 VM 步数见[前测](../audit/engineering/source_scheduler_before_20261204.json)和[后测](../audit/engineering/source_scheduler_after_20261204.json)。SQLite authorizer 另行确认新选择路径没有读取历史收据；选中的任务/URL 与旧版一致。固定 seed 的 1,000 步混合变更逐步对照旧 COUNT/MAX/JOIN 查询，覆盖维护语义。

增量维护需要额外写入。工程样本一次插入 catalog/page 各 100,000 条历史收据的事务从约 1.11 s 增至约 2.96 s；该数字包含 fixture task 插入和提交。这个成本换掉的是之后每次选择的全历史汇总，不能把读取加速写成无代价。预算的日期范围计数、实际待选队列过滤及显式全局策略仍有自己的成本，本次没有宣称整个 watch tick 成为常数时间。

## 2. 原件维护按索引继续，不让 busy 项堵住回收

原件保管按 SHA 查询 task 引用，原有 `(job, sha)` 主键不能覆盖这个方向。新增反向覆盖索引及与库存选择顺序一致的索引，维护按上次 `(bytes, sha)` 位置继续读取，选够本次授权即停。原先最早 128 个授权都 busy 时，尾部已获准原件不会被返回；现已修复，128 只约束返回数量。

同一 fixture 有 20,000 历史 job 和 1,024 个原件、每件两份副本，三次中位维护时间从 **1.070553 s 降至 0.015887 s**；SQL VM 工作量约从 **61,514,000 步降至 33,000 步**。返回 128 个授权的 SHA 顺序摘要相同。Python 峰值分配从 633,839 B 降到 173,120 B，不包含 SQLite/native 内存。

反向索引使该样本数据库增加 **2,117,632 B**。原件字节没有复制到索引；回收仍要求另一份有效保管副本和删除前的安全确认。详见[存储实现、空间代价和回归](SOURCE_STORAGE_EFFICIENCY_2026-12-04.md)。

## 3. 空间计账保留连接，每次更新仍独立提交

此前每次 `reservation.consume` 都打开和关闭 SQLite；只有这一条连接时，会反复触发末连接的 WAL checkpoint/清理。现在每个活动 reservation 保留一条连接，现有锁串行化 `ensure/consume/trim/close`；不持数据库事务跨下载、解析或等待。

512 次空间更新及其进入/退出从 **514 次打开连接变为 1 次**，同机三次中位耗时从 **0.073506 s 降至 0.003893 s**。FULL synchronous 和自动 checkpoint 保持；Python 已消费字节只在数据库提交成功后更新。正常退出、准入失败及异常都关闭连接。

末连接 checkpoint 的机制由 SQLite 官方文档核实；本环境不允许 `strace` 的 PTRACE_TRACEME，没有测得 fsync/checkpoint 调用次数。连接数、WAL 生命周期、VM 步数和耗时有实际测量，不能把文档推断写成系统调用计数。

## 4. Hub 小响应延迟与大原件续传

### Catalog / Pages 的 TCP 与 TLS 复用

旧 `http_fetcher` 虽缓存 urllib opener，标准库仍为每次请求使用 `Connection: close`。现在直接使用成熟的 urllib3 `PoolManager` / `ProxyManager`，保留原请求收据和上层调度：不自动重试、不自动跟随重定向、不自动解压。完整读完才复用连接，失败或达到显式 cap 时关闭未读连接；不为了复用而额外下载剩余正文。

从 `1eda240` 加载旧工厂，与新版向同一本地 HTTP/1.1 服务发送 20 个相同请求：**TCP 连接从 20 条降至 1 条**，两侧均为 20 次 HTTP、900 B entity，响应正文逐次相同。代理认证/no_proxy、系统 CA、TLS hostname 校验、条件请求及旧 chunked/partial 收据均有回归；service 退出先排空已发请求，再关闭池。连接缓存参数只约束空闲缓存，持续消费与源站准入仍由原调度器负责。

详见[HTTP 连接池、验证和部署依赖](SOURCE_HTTP_POOL_2026-12-04.md)及[实测](../audit/engineering/source_http_pool_20261204.json)。本地连接数的变化不能直接当作公网吞吐倍数。

### 控制请求

标准 `socketserver` 的 Nagle 默认会使小 JSON 的 header/body 分开发送与对端 delayed ACK 相互等待。SourceHandler 使用标准 `disable_nagle_algorithm=True`，启用 TCP_NODELAY。三组交错对照，每组 30 个真实 loopback renew 请求：旧组中位约 **47.9 ms**，新组约 **3.1–3.2 ms**。

这是持久连接上的控制请求延迟；不是公网文件吞吐或 RTT 的保证，也没有调整源站限速。

### 不可变原件

Hub 已支持 Range/ETag，但普通解析消费者此前每次创建随机 partial 并从 0 读取。现在传输绑定 Hub、worker、SHA-256 和完整字节数，跨新租约复用前缀，验证 Content-Range、ETag、长度及表示编码。旧前缀与新收到的后缀在一次哈希流程中校验，所有声明摘要仍须满足后才能发布。

仅未完成对象进入本地前缀索引，提示按实际 stat 和对象锁恢复；它们不成为完整保管证明。领取任务时仅对完全匹配的原件身份扣除当前节点已经落盘的前缀，仍为剩余输入和解析工作区保留空间；下载端再次执行真实磁盘准入。旧节点不发送前缀提示时保持原行为。

每次实际 Hub GET 有独立传输收据。`received_body_bytes` 计本次 HTTP read 返回的新正文；复用前缀单列。它不是 TCP/TLS 线缆总流量，也不使用 accepted input 总大小冒充新传输。

16 MiB 原件在 12 MiB + 137 B 处中断的对照：旧路径实际读取正文 **29,360,265 B**，新路径 **16,777,216 B**；最终 SHA 一致。成功后的遗留 partial 从 **12,583,049 B 降至 0 B**。完整前缀的零 GET 恢复仍在发布前同步原件；另一路已取得同一完整原件时，也核对并回收对应的重复前缀。

这次续传覆盖已取得、身份确定的 Hub 原件。公开 publisher GET 沿用现有获取路径，旧版本的随机 partial 不自动按文件名猜测归属或清除。错误对象、错误范围和声明摘要冲突仍保留明确失败，不强行拼接。

## 5. 完整解析减少重复计算，输出逐字节一致

既有 Parquet 列投影、有界批读、TAR 单成员工作区均已存在。本轮测出并移除的是 AUK 同一行重复 URL 解析、八位日期的慢解析、每条结果重复编码不变 provenance，以及未实际发送进度时的字典复制/计时。

使用 Python 原生 ISO 日期解析；坏日期保留旧诊断。固定 JSON 片段仍由既有 canonical encoder 生成，动态 record 使用同一编码器；没有替换成另一套浮点、非 ASCII、NaN 或键排序语义。

最终三个 100,000 行 fixture 的完整 `parse_to_file` 耗时中位数分别为：AUK 短正文 **3.3700 → 2.5336 s**，AUK 长正文 **5.4360 → 4.3883 s**，Parquet **2.7180 → 2.2155 s**。计时含原件校验、解析、序列化、写入和 fsync。所有轮次完整结果 SHA、字节数、记录统计和日期 profile 相同。工程日期和来源均为 fixture，不进入真实审核/结算。

远端同时新增 `1eda240` 的 AUK tuple framing 修复，本轮合并保留，以上最终测量以该提交为基线重新执行；新 tuple 分支仍进入同一行校验和日期转换。精确代码身份、重跑与局限见[处理实现和实测](SOURCE_PROCESSING_EFFICIENCY_2026-12-04.md)。

## 6. 部署与生产验收

三个节点更新同一版本，在各节点现有运行环境安装更新后的 `.[source]`（新增 `urllib3>=2.2,<3`）。按既有流程排空/停止后，先升级并启动 Azure 的 Source Hub，再启动 AWS 与本机消费者。新版消费者的前缀容量提示需要新版 Hub 识别；新 Hub 仍兼容没有该提示的旧消费者。Hub、catalog、pages 首次打开旧库会建立对应索引和派生计数；不需要重采、重解析、清空收据或重建源库正文。保留现有审核资产、规则、显式日预算和节点角色；本机 optical 的 0 预算继续有效。这里只修改仓库，未操作服务。

部署后在相同有效墙钟窗口查看：

1. **供应：**可领取的具体原件、新 publisher record / 文件分别计数、core-year 内容命中及真实 reviewed keys；catalog HTTP 任务不能充当 parser 队列数量。
2. **网络：**新传输正文、复用前缀、中断与成功、等待 origin 的时长；保存真实限流和 Retry-After。
3. **存储：**实际空闲、尚未落盘承诺、解析工作区、有效保管副本与已释放字节；声明库存大小不能算已落盘。
4. **处理与结算：**来源完成率、输入/输出字节、完整记录数、profile 覆盖、净 EED 按各自实际分母报告。进程 uptime 不能代替跨重启指标窗口。

这些修复减少实际开销并消除已复现的阻塞，但不能把工程速度比相乘，或由原来零净产率推导已经达到 300,000 EED/日。来源的实际核心年度内容、现有基线外差集和规则裁决依然决定净产出。

## 7. 成熟实现和复现入口

- [SQLite query planning](https://www.sqlite.org/queryplanner.html)、[位置续取](https://www.sqlite.org/rowvalue.html)、[事务触发器](https://www.sqlite.org/lang_createtrigger.html)、[WAL](https://www.sqlite.org/wal.html)：按访问方向建立索引，原事务内维护派生状态，连接复用保持短事务。
- [curl TCP_NODELAY 和断点续传](https://curl.se/docs/manpage.html)、[CPython socketserver](https://github.com/python/cpython/blob/main/Lib/socketserver.py)、[HTTP 条件请求和范围规范](https://www.rfc-editor.org/rfc/rfc9110.html)：复用标准开关与协议，不用无限重传或忽略实体身份代替恢复。
- [urllib3 连接池与流式响应](https://urllib3.readthedocs.io/en/stable/advanced-usage.html)：直接使用成熟实现管理连接、代理和池化；关闭自动 retry/redirect/decode，让预算、原件和失败收据保持明确的上层所有权。
- [Python ISO 日期解析](https://docs.python.org/3/library/datetime.html#datetime.date.fromisoformat)、[orjson Fragment](https://github.com/ijl/orjson#fragment)：采用原生日期处理和固定片段复用思路，输出仍由原 canonical encoder 产生，没有新增 orjson 依赖。

可重放脚本：`scripts/benchmark_source_scheduler.py`、`scripts/benchmark_source_storage.py`、`scripts/benchmark_source_network.py`、`scripts/benchmark_source_processing.py`、`scripts/benchmark_source_http_pool.py`。各报告标明 fixture、基线、计时边界、样本量、代码身份和未测项目；最终合并回归收据见 `audit/engineering/pipeline_efficiency_validation_20261204.json`。
