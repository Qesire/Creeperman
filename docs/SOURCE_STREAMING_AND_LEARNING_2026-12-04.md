# 同一来源的下载解析重叠与在线选源学习

本轮基于 `c6ebfee`。只修改仓库，由用户部署；没有获取生产原件、读取三节点运行状态或改变权威账本。已有 490 host-year / 317.1713 EED 不计作本轮贡献。

## 1. 下载期间已经开始解析

原 worker 可以并行处理不同来源，但同一来源必须先下载完、写入 `raw_cache` 才能进解析池。本轮接通同一来源的流水线：下载器保留原件一次，独立解析进程读取这同一个正在增长的文件，并使用已有解析器生成私有结果。

采用 Python `tarfile` 的顺序流模式、`gzip`、warcio `ArchiveIterator`、已有 ijson 与 Arrow 适配器。没有重写 WARC、TAR 或 Parquet 格式。warcio 本身以记录流为接口，`tarfile` 的 `r|*` 不要求随机寻址。[R1][R2]

下载文件暂时没有更多字节时，reader 等待，不把它误判成 EOF。只有下载器完成声明长度与摘要校验、fsync、原件发布和 job 保存，才写成功终态。解析器还要核对自己消费的全部原始字节、gzip 尾部、声明 MD5/SHA 与完成对象身份，才能发布最终 JSONL。随后复用原来的本地粗筛、明确规则审核、差集和 Hub ACK 路径。

因此下载过程中可见的是解析进度，不是已完成来源，也不是 EED。失败校验、截断、停止和生产者退出不能把临时结果送入审核或结算。

### 格式能力

| 输入 | 下载期间的实际工作 | 完成条件 |
|---|---|---|
| CDX/CDXJ、URL/观察行、文本/CSV 类顺序格式 | 到达完整记录后解析 | 完整原件验证后发布 |
| WARC/ARC、MBOX/WebKB 等 | 复用原生记录流解析 | 仍验证完整输入和尾部 |
| TAR.GZ 内 AUK、文本、可顺序解析成员 | 下载、解压、逐成员解析重叠 | 不解出整份 TAR 副本 |
| TAR 内 Parquet | 当前成员到齐后交给 Arrow；其后成员仍可下载 | 当前成员需要 footer 和可寻址暂存 |
| HTML | 随到达进行标记解析 | 文档后部的 `base` 可能改变链接解析，最终输出等待文档结束 |
| 独立 Parquet、ISO、ZIP | 自动采用已完成原件解析路径 | 本版不为这些格式额外发 Range 请求 |

Parquet 的列块位置保存在文件尾部元数据，正常 reader 先读该元数据；不能保证一个巨大单成员 Parquet 在成员尾部到达前产出行。[R3] 本次支持 19 个顺序格式；ISO、独立 Parquet 和 ZIP 三种保留完整文件路径。格式可顺序读不等于所有 schema 都会立即产生观察。

### 解析槽与网络槽

流式解析和完整文件解析共用已有进程池及同一解析槽信号量。只有真实源文件请求获准、响应正文开始、且有空闲解析槽时才启动流式 reader。等待 robots、origin pacing、Retry-After 的任务不占解析槽。

若解析槽已满，当前下载继续，完成后按原路径排队解析。没有把下载缓冲排进一个已经占满的解析池。Hub 保留原件传输也接通相同路径，并保留已有 Range 续传；已缓存的完整原件直接复用。

Windows 原件 reader 使用允许读、写、删除共享的句柄，使 producer 可在 reader 存活时完成原件的发布重命名。对于已有控制文件，写端另外使用 LLVM 已验证的 `ReplaceFileW` 路线：仅共享删除并不足以使 Python 的 `os.replace` 替换仍被读取的目标。reader 的空闲轮询从 20 ms 逐步退避到 250 ms，读到真实字节立即复位。停止信号与原件/租约失败区分；生产者失败会终止并等待 child，之后才能移交租约。已经成功取得原件但 parser 工作区不足时，原件仍可走现有保管和交接；这不表示会立即中止已经获准的 HTTP 下载。

## 2. 控制空间和重复 I/O

原件仍必须保留，以便校验、重审、移交和取证。解析器直接读取 downloader 的同一原件，不另写一份输入，也不通过进程队列复制正文。

| 可用身份 | 私有结果方式 | 额外结果级临时文件 |
|---|---|---|
| 已知输入 SHA-256 与长度 | 直接写最终规范格式，等待完整验证后原子发布 | 无 |
| 已知长度、SHA-256 未知（如只有 MD5） | 一次写规范格式；验证原件后就地补入每行固定 64 字节的输入摘要，计算最终结果摘要 | 无 |
| 长度与 SHA-256 均未知 | 保存已编码记录片段，最终身份已知后顺序绑定 | 有一份临时记录文件，完成/失败后删除 |

第二种方式只在私有原子暂存文件使用摘要占位；它不会成为来源声明、manifest、job 原件身份或已发布输出。已知长度保证规范 JSON 中长度字段不需改宽度。最终绑定按约 4 MiB、满足平台对齐的 mmap 窗口处理，不建立全体行偏移数组、不逐行 seek/write、不重新 JSON 解码。窗口允许一个前缀的少量交叠，覆盖摘要跨窗口；每段最终字节只参与一次结果散列。映射刷新后再 fsync，最后原子发布。[R4][R5]

真实空间预留仍覆盖结果和当前 Parquet 成员。已知长度分支有“磁盘仅够一份结果”的测试，确认不存在第二份记录暂存和预留。未知长度分支保留明确的额外空间成本。

## 3. 来源发现确实根据反馈改变选择

原系统已有在线反馈，本轮修复的是实际计分与样本口径缺陷：未归一化的正负词计数会偏好常见平台词和较长路径；来源族的正负支持没有进入目标估计；同一 record 的衍生物或重新审核会放大训练支持。

现在默认 Catalog / Pages 的下一次选择使用轻量增量模型，保留三个独立目标：

| 目标 | 已观察监督 | 不自动推出 |
|---|---|---|
| `source_located` | 实际原件已解析并被 Hub 接纳 | 年代合适、可计分 |
| `core_year_content` | 具覆盖信息的 profile 中出现非引用核心年内容；已知完整观察范围可提供对应负例 | 全集合已覆盖、每条记录合格 |
| `evidence_bearing` | 明确规则和 authority 下产生可审核键 | 已扣除权威基线和累计贡献 |

原件成功与 EED 分开。未知年份、未知历史 profile、规则为空、审核未决和 HTTP 失败不伪装成核心年负例。真实净 EED 仍由独立结算产生，按真实成本进入既有优先级。

路径模型在有正负类时采用 L1 归一化词向量的增量 Multinomial Naive Bayes；只有单类时用与该类中心的 cosine 相似度，避免冷启动全体同分。来源族/年/操作维护 Beta(1,1) 平滑计数。模型输出用于排序，不宣称已校准的现实成功概率。实际反馈、路径学习与后续 frontier 重排沿用 ACHE 的成熟结构；实现公式与本地实际安装的 scikit-learn 数值对照一致。[R6][R7]

训练优先按明确的 Zenodo **版本 record** 分组，再退回原件 SHA，最后才用来源节点。同 record 的 AUK/Parquet、重复解析、重新审核不制造独立样本。之后出现真实正例会撤回该单元旧负贡献并替换为一个正贡献，不把未观察成员推定为负面。历史回放分批执行，选择阶段读取索引汇总，避免扫描全部 outcome。

本轮 106 个训练单元、128 个待选任务的合成工程样本中，完整 `Frontier.choose` 的 30 次中位为 4.395 ms；训练 106 scope 约 15.2 ms。批量节点解析将开发前测的 137 次 SQL 降到 10 次（这个对比不是旧提交整机速度）。偏差负对照和真实 Frontier 测试验证了反馈能改变下一个选择并跨重启保留，未测量生产检索精度或 EED 提升。详见[学习模型与验收](SOURCE_ONLINE_LEARNING_2026-12-04.md)和[工程收据](../audit/engineering/source_learning_20261204.json)。

## 4. 验证与匹配基准

最终执行命令、结果和代码 SHA 记录在[本轮验证收据](../audit/engineering/source_streaming_learning_validation_20261204.json)。事件门控测试使用真实本地 HTTP、实际 Hub 与真正 spawn 子进程，服务器扣住尾部期间已观察到解析记录，同时断言最终原件、结果、审核和完成 ACK 均未出现。释放尾部后输出与普通解析逐字节相同。

核心实现 `3c7f596` 的本地完整离线回归 **1,737 passed / 16 skipped**，耗时 133.66 s；当时的真实 worker 与 transport 专项 **29 passed**，耗时 14.92 s。专项与全量有重叠，不能相加。另有 parser/既有格式 265 passed / 8 skipped、学习相关 142 passed 的针对性运行。首次全量发现 `checksums: null` 的旧调度缺陷（1 failed / 1,736 passed / 16 skipped），修复后上述全量通过。故障测试另固定了 ENOSPC 后的容量前提，避免其他测试释放磁盘使第二个租约合法完成而被误报为泄漏。

该提交远端 Linux 为 1,728 passed / 19 skipped，Temporal 为 5 passed；原生 Windows 为 **1 failed / 1,734 passed / 12 skipped**，失败是持有共享读句柄时替换 terminal 的正例。这揭示真实跨进程控制文件竞争，不作 flaky 排除。续修使用 LLVM 的 `ReplaceFileW` 方案，目标确实不存在时才普通 rename；外部短时锁仅有界退避，可能已有部分路径变化的 1175/1176/1177 及磁盘错误立即传播。[R8][R9] 新原生正例全程持有兼容 reader；负例全程持有不允许 DELETE sharing 的 reader，要求保留旧文件并明确失败。修正后 worker、transport、既有流水线与原件传输的本地组合回归为 **105 passed / 3 skipped，55.18 s**；原生 Windows 仍须对应提交 CI 确认。代码身份、针对性回归与新匹配基准见[Windows 控制文件续修收据](../audit/engineering/source_streaming_windows_validation_20261204.json)。

核心测试覆盖 19 个顺序格式、已知/未知身份、每次只到一个字节、gzip 拼接与尾部、空结果、mmap 边界、长行、取消、坏校验和、空间预留和最终规范结果等价。worker 集成覆盖 HTTP 中断、HTML 假 ARC、解析池占满、origin 冷却、停止、下载后日志 ENOSPC、子进程池故障与 `checksums: null` 的兼容性。

匹配基准由 `scripts/benchmark_source_streaming.py` 重放：每组只改变 `stream_parse`；使用新的隔离状态、相同输入，交替执行顺序，并覆盖下载、解析、本地粗筛和 Hub 完成 ACK。下表使用 Windows 终态发布修正后的冻结代码重新测量，完整收据见[修正后的同输入工程对照](../audit/engineering/source_streaming_windows_corrected_20261204.json)；[修正前对照](../audit/engineering/source_streaming_20261204.json)原样保留。两次没有与本地回归并行运行。本地 HTTP publisher 的带宽是人为设定的测试条件，不是 Zenodo 或生产网络实测。

本轮输入为 **100,000 行合成 AUK、16,235,169 B TAR.GZ**，publisher 设置为 **2 MiB/s**。每个身份/模式组合重复 3 次；两种身份共 12 次完整 worker 运行。各组最终 JSONL、原件身份、日期 profile 与统计完全相同，每次仅一个 publisher GET、相同输入字节。

| 输入声明 | 下载完再解析，中位墙钟 | 下载同时解析，中位墙钟 | 墙钟缩短 | 速比 |
|---|---:|---:|---:|---:|
| 已知 SHA-256 与长度 | 13.592 s | 10.704 s | 21.2% | 1.270× |
| 只有 MD5 与长度 | 13.119 s | 10.784 s | 17.8% | 1.217× |

两组流式模式的额外记录 spool 均为 **0 B**。MD5 分支最终结果为 84,182,313 B，绑定阶段遍历同等字节，并修改 6,400,000 B 摘要字段；没有第二份 84 MB 结果拷贝。这个结果说明本轮流式路径无需以额外结果级暂存换取重叠，不表示相较原有串行路径减少了最终证据文件，也不代表生产磁盘峰值或实际物理写入量。

## 5. 部署和观察

升级 source-consumer 所在节点即可启用：`source_worker.stream_parse` 默认为 `true`，不需增加进程池、日预算或下载权限。可显式配置：

```json
{
  "source_worker": {
    "stream_parse": true
  }
}
```

这是现有 node JSON 的字段片段，不是完整节点配置。CLI 可用 `--stream-parse` / `--no-stream-parse` 做同配置对照。

默认未配置显式选源策略的 Catalog / Pages 自动使用新学习路径。历史已保存的自定义策略保持原排序；需要使用模型字段时，显式应用 `config/discovery_policy_source_learning.json` 到现有来源库，命令见[学习文档](SOURCE_ONLINE_LEARNING_2026-12-04.md#启用)。

可观察字段：

- worker：`stream_parse_enabled`、`streaming_started`、`streaming_parsed`、`downloading_and_parsing`。
- parser manifest：`timings.input_wait_seconds`、扣除等待后的 `active_seconds`、`cpu_seconds`、`streaming.mode`。
- 空间/I/O：`streaming_provisional_bytes_written` 是累计临时记录写入量；`streaming_final_binding_bytes_processed` 是最终绑定遍历字节；`streaming_input_sha256_bytes_patched` 是替换的摘要字段字节。它们都不是当前磁盘占用或操作系统实际写回量。
- 学习：`discovery_feedback.learning` 的正负训练单元、`path_model`、`backfill_pending`、目标状态和样本定义。

下载和解析的阶段时间现在可能重叠；它们之和不是整机墙钟时间。整条链路的速度对照使用相同的端到端墙钟区间，输入等待与进程 CPU 时间另列。

部署后的成效应观察相同墙钟窗口中完成来源、下载/解析重叠、核心年内容来源、可审核唯一 host-year 与最终净 EED。解析更快不能赋予无日期或核心年外资料资格；本轮没有据工程基准推算或承诺 300,000 EED/日。

## 一手参考

- [R1] [warcio：记录流、WARC/ARC 与 HTTP 示例](https://github.com/webrecorder/warcio)。
- [R2] [Python tarfile：顺序流模式](https://docs.python.org/3/library/tarfile.html)。
- [R3] [Apache Parquet 文件布局与尾部元数据](https://parquet.apache.org/docs/file-format/)。
- [R4] [Python mmap：可写映射、对齐与缓冲刷新](https://docs.python.org/3/library/mmap.html)。
- [R5] [Microsoft FlushViewOfFile：映射与文件刷新顺序](https://learn.microsoft.com/en-us/windows/win32/api/memoryapi/nf-memoryapi-flushviewoffile)。
- [R6] [Barbosa 与 Freire，An Adaptive Crawler for Locating Hidden-Web Entry Points，WWW 2007](https://archives.iw3c2.org/www2007/papers/paper429.pdf)。
- [R7] [scikit-learn Naive Bayes：增量统计与概率局限](https://scikit-learn.org/stable/modules/naive_bayes.html)。
- [R8] [LLVM D13647：开放读句柄下采用 ReplaceFileW 发布文件](https://reviews.llvm.org/D13647)。
- [R9] [Microsoft ReplaceFileW：共享模式及可能部分完成的错误语义](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-replacefilew)。
