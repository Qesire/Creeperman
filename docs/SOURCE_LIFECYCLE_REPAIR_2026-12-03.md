# 来源生命周期、日期供给与 Windows 续修

本轮只修改仓库，由用户部署。没有访问三节点生产数据库、修改服务启停、重新下载生产原件或增加合格 host-year / EED。既有累计仍为 490 项 / 317.1713 EED。

## 1. 生产事实与解释范围

用户本轮只读诊断：152 个来源；保留审核结果的逐来源总计为 293,264 条 `undated_records`、0 个 `unique_host_years`。145 个来源同时命中 `empty_review_rules` 和 `no_core_year_host_keys_in_retained_review`，另有 7 个未解析。来源族主要为 historical-media-inventory、internet-scout-publisher、dmoz-manifest 和 iipc-finding-aids。

这些是用户提供的生产结果，本轮未独立读取其存体。两个 blocker 按来源重叠计数，不能相加成 290 个来源，也不能说成 145 个来源只差审核配置。已经取得的清单、查找辅助和元数据不会因为规则变成非空而自动成为年度网站证据。

仍须区分三个位置：原件包含的日期；parser 输出中的 `observed_year`；review 认可给目标网站使用的年份。带日期的普通引用可能被 review 正确地移除目标年份；确有证据的 `dated_directory` 也可以通过绑定原件 SHA 的版次规则确定年份。因此，保留审核结果全部 undated 不能单独证明全部原件没有日期。要判断缺原件还是漏传字段，应检查具体 parser 记录和原件定位。

用户报告的 Hub 状态为 0 queued、6 个由 Azure 租用、147 已解析，AWS 历史 83 份结果保留。这个状态下 AWS 等待任务符合队列状态。增加解析槽不能自行产生新的来源或合格年份。

## 2. 12 个任务为何只提交 11 个

已由用户现场诊断和隔离故障注入共同确认的路径：

1. parser 向 `progress.json` 发布临时文件，使用 `os.replace` 原子替换。
2. 心跳线程同时用普通文件读取该 JSON；Windows 普通只读句柄可以阻止删除共享。
3. 替换抛出 `PermissionError / WinError 5`，旧代码把它传播为整个来源的解析失败。
4. Hub 保留失败收据，将来源重新 queued 并延迟 300 秒。
5. 两个一次性 drain worker 在当前可领取工作耗尽后退出，测试看到 5 + 6 = 11。第 12 项仍在队列中。

修复前强制单次进度发布冲突，可以确定性得到这条结果；正常 Linux 测试连续通过不能排除 Windows 共享句柄竞争。原有事件等待只协调测试启动，未消除这次文件替换竞争。

### 修复后的状态变化

Windows 控制 JSON 读写按本进程、同一路径短时互斥：读取到字节并关闭句柄后才允许该路径的最终 `os.replace`。临时文件写入、fsync、JSON 解码和网络都不占这把锁，不同路径可以并行。锁用弱引用管理，已经没有调用者的历史任务不会永久留在锁表中；其他平台无需这层互斥。原件的防改写/防删除保护保持原有语义。

一项明确被原生 CI 证伪的中间方案是：给 Windows 读句柄加 `FILE_SHARE_DELETE`，便假设 `os.replace` 能覆盖仍打开的目标。持句柄测试实际返回 WinError 5；该方案已移除。微软将“替换有打开句柄的目标且旧句柄继续可用”列为额外的 `FILE_RENAME_POSIX_SEMANTICS` 语义，不能仅从删除共享标志推出。[官方重命名语义](https://learn.microsoft.com/en-us/windows-hardware/drivers/ddi/ntifs/ns-ntifs-_file_rename_information)。最终实现通过短时协调关闭自家读句柄，未引入另一套未经实测的底层重命名 API。

进度和心跳属于可重新生成的快照。其临时 I/O 失败记录到 `progress_io`、`progress_write_errors`、`progress_read_errors`、`heartbeat_write_errors`，不再把来源送入失败队列。热路径没有新增 sleep 或无限重试。原件、parser 结果、审核 sidecar、恢复 checkpoint、job journal 和 outbox 仍必须成功写入才能推进。

`retry_scheduled` 表示已被 Hub 确认的延迟重试；`last_source_failure` 保留 phase、异常类型、errno 和 winerror；`stop_reason=no_claimable_work` 表示本次已经没有当前可领取工作，不代表全局来源全部成功。测试另保存完整 `worker-lifecycle-diagnostics.json`，包含每项任务、租约、ACK、失败和 outbox。

Hub 同时返回 `next_queued_available_epoch` 和 `queued_ready_by_time`。如果 queued 来源都还处于延迟时间内，状态为 `waiting_for_source_retry`，不会因为 queued 非零就报 `ready_to_dispatch`；这个判断只读现有索引的首项，不扫描历史任务。

### 失败 ACK 的两个顺序边界

Hub 已写失败收据、重新 queued 后，ACK 可以丢失。`SourceQueue.fail` 现在对同一 token、phase、reason 和原始 retry delay 返回同一个 `retry_scheduled / next_epoch`。冲突内容拒绝；即使来源后来已由另一租约接管，重放也不改变新所有者或重试时间。

如果这期间 renew 已把旧 lease 标为 stale，worker 仍会重放已经持久化的 fail 控制回执，由 Hub 确认原重试。该例外只适用于已有 fail outbox；过期的原件获取、结果上传和 complete 仍保持原有保护。

## 3. ConPTY 断言修正

微软文档明确说明，pseudoconsole 中 `GetConsoleWindow` 可以返回仅用于消息队列的 HWND；这个值不代表本地显示了控制台。`IsWindowVisible` 判断窗口样式，也不能独自证明实际显示面积。[GetConsoleWindow](https://learn.microsoft.com/en-us/windows/console/getconsolewindow) · [IsWindowVisible](https://learn.microsoft.com/en-us/windows/win32/api/winuser/nf-winuser-iswindowvisible)

父进程原生测试现在在建池前后记录 HWND、窗口类、可见样式、最小化状态和窗口矩形。允许无 HWND，或确认为 `PseudoConsoleWindow` 且隐藏、最小化或零显示面积；普通控制台和未知类仍失败。worker 要求仍是每个 HWND 严格为 0，且 12 个真实计算结果来自恰好 4 个 worker。没有因为父进程的伪控制台例外放宽 worker 判据。

这验证的是具体运行会话。CI 的 Windows runner 不能替代用户 ConPTY 现场复测，也不能声称已经验证真实无人登录桌面会话。

## 4. 解析发现的新来源恢复回流

确认了一个独立缺口：HTML、TEI、text 等解析器输出的 typed `source_link` 原先仅保存和计数，Hub 没有把它交回 frontier。远程原件中实际存在的文件、目录或 DOI 链接可以因此在 parser committed 后停止推进。

这不能解释全部现有无日期观察。已经通过 `source_pages` 或 `import_document_bytes` 索引的确切 HTML/TEI/text 原件本来就做过链接发现；新回流会复用该索引，避免再次复制大量导航和元数据。

当前机制：

- parser complete 的原事务只写一个小型 `source_link_outbox` 引用；完整 JSONL 的读取不占队列写锁。
- Hub 独立线程分片读取已提交结果，保留 source/input 绑定、原件 SHA 和位置、parser SHA 和准确行号。
- 现有 classifier/router 接受的真实链接先暂存；全文件 SHA、字节数、记录计数和顺序验证完毕后，才发布到 frontier。
- 每批发布与 cursor 同事务提交，允许重启继续；ACK 重放不重复发现。扫描中断只重新校验这一个未完成结果，不重新下载或解析原件。
- 完成后删除临时 staging。普通 observation 不复制到这个暂存表；普通外链和 Common Crawl 沿用既有过滤。
- 有效新候选经原 intake 接入所有兼容消费者；实际 HTTP 仍使用原采集调度、provider 所有权和真实限速。

这里的 1,024 记录/8 MiB 只界定一次本地工作片段，不限制总来源、总字节、总链接或运行时长。队列有活时连续排空，空队列才等待。状态会显示 `source_link_handoff.states`、`last_source_link_handoff` 和 `source_link_error`。

远端原件和 Hub parser 是两个不同物件。新 witness 如实保留远端 worker/path 和 SHA，不能因为 Hub 持有解析输出就假称 Hub `bodies` 持有原件。测试中的 finding aid 文字写 1997，真正 child CDXJ 捕获时间写 1999，后续 parser 得到 1999；没有把发现页文字年份传给目标网站。

已关闭对象仍按原来的具体候选版本和任务身份处理。新链接中的未知版本不自动等于旧版本，也不是已验证的新版本；本次没有扩大旧关闭范围，更没有宣称已重开生产中关闭的来源。

## 5. 低开销指标与显式诊断

parser 在已有输出循环中增加顶层 `observation_profile`，六个计数为：

| 字段 | 记录语义 |
|---|---|
| `with_observed_year` / `without_observed_year` | parser 是否携带年份 |
| `core_year_records` / `outside_core_year_records` | 已携带年份是否属于核心年 |
| `explicit_reference_only_records` | 明确标成不提供目标年份证据的记录 |
| `dated_reference_only_records` | 上一类中本身携带年份的记录 |

它们包含重复记录，没有 hostname-year 去重，也不是合格贡献。旧 manifest 未提供 profile 时是 unknown，不把旧数据补成零日期。

队列新增两张小型聚合表，由现有业务事务维护。状态读取只读聚合行，不扫描来源历史或正文。`review_readiness_by_state` 分开显示 with/without/unknown core-year keys、空/无效规则、缺 authority、缺 rule version、缺 hostname semantics 以及有键但未合格等维度。`known_policy_blocked` 对已知政策阻塞取并集，但与无年度键统计可以重叠。

`review_waiting_policy_sources` 不再等于全部 `review_pending`；`review_pending_without_core_year_keys_sources` 单独显示内容条件。settlement 心跳在确有待准备的旧审核时显示 `waiting_for_review_readiness`，同时提供各维度，不再暗示只有补规则这一件事。

默认只读诊断继续不扫描正文。需要分析现有旧结果时，在持有 parser 文件的机器上显式执行：

```bash
python -m creeperman.source_review_status \
  --queue-state <existing-hub-state> \
  --inspect-parser \
  --summary-only
```

消费者本地可改用 `--worker-state <existing-consumer-state>`。完整 SHA/bytes 验证通过后才给原始 kind/year 计数；验证失败不输出未验证派生数字；远端路径不冒充本地检查。结果位于 `parser_inspection`，不改写旧 manifest 或审核收据。仅看到零年度键时不执行无意义的全量重审；确定具体原件、字段或可信版次依据后再重审相应版本。

## 6. 升级、验证与参考实现

升级复用现有 source DB、Hub state 和 worker state。队列 schema v8 一次性补齐旧 full parser 结果的回流任务和聚合指标，保留原请求、失败、解析与审核收据。缺失 parser 物件产生可见错误和延迟重试；不会把损坏文件链接发布成新候选。三节点仍由用户部署，本轮不改 enabled 状态或转发器。

新的 Windows 测试包含真实占用 `progress.json` 读句柄期间完成 parse + review，以及控制 JSON 读句柄存活时写者只在最终发布处等待、其他路径仍能读写、读者关闭后成功替换 64 KiB 内容、旧/新读者各得完整版本和句柄关闭检查。同一路径协调合同另有跨平台确定性回归。公平性测试继续严格要求 12 个任务、12 个 committed 租约、12 个 committed ACK，没有通过增加超时或减少工作来过测。

原生 CI 另发现并发首次创建本地 Store 时，目录尚未存在就 `resolve()` 可能先后得到带/不带 `\\?\` 的不同 Windows 路径，导致同一 packet 首次与重放 ACK 的 `packet_path` 字符串不同。修复顺序为先建立对象目录，再严格解析已存在的 root；原有收据内容不改写，也不靠改临时目录长度绕过该问题。

后续 Windows CI 的旧基线测试还暴露了另一处实际缺口：BaselineIndex 普通读取句柄允许年度原件被原地改写，退出时仅比较 stat 不能保证检测到每次同长度快速修改。现在 Windows 在每个年度文件打开前接入已用于来源解析的原件 guard，保护覆盖索引整个生命周期，允许其他读者并拒绝写入/替换；异常或部分初始化失败也释放 guard。`contains()` 不变，不增加逐次查询哈希或文件访问。

该 guard 只冻结打开期间。关闭期间保留 stat 的改写仍可能让热缓存被选中，不能声称每次打开都重验了未访问全文；缓存绑定既有审核 B，首次读取任何改动块都必须匹配原有块 SHA，否则失败。新增固定 `_identity` 的隔离测试验证这一层，不靠 sleep 或修改测试时间戳过关。真实替换文件身份则触发缓存重验。这里记录的是 CI 夹具发现的漏洞，本轮没有发现或修改任何生产基线数据。

本地全量回归 904 passed / 11 Windows-only skipped（105.59 秒）；随后补充 queued 重试时间状态后，相关七组集成回归 113 passed / 3 Windows-only skipped（40.53 秒）。原生 Windows 验证由同一代码提交的 GitHub Actions 执行，结果附在提交上并单独报告。完整本地记录见[工程验证](../audit/engineering/source_lifecycle_repair_20261203.json)。所有测试使用隔离夹具；其来源数、记录数、耗时和年份不能当作生产吞吐或 EED。

本轮参考成熟实现中的两个明确机制：Scrapy 把解析回调产生的后续请求重新交给 scheduler，并区分暂时无 ready request 与全部无 pending request；其持久作业保存队列和去重状态，统计使用小型计数接口。这里保留 Creeperman 已有 SQLite/租约/审核协议，修复对应的来源回流、持久 ACK 和低开销统计。

- [Scrapy Scheduler](https://docs.scrapy.org/en/latest/topics/scheduler.html)
- [Scrapy Jobs](https://docs.scrapy.org/en/latest/topics/jobs.html)
- [Scrapy Stats Collection](https://docs.scrapy.org/en/latest/topics/stats.html)
