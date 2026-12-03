# 来源生产率：先区分资源阻塞与年度证据供给

## 本轮依据与结论范围

本说明针对用户报告的 `d588163` 生产状态。Azure 已保留约 31 GB 原件，剩余 18.3 GiB 空间几乎全部被 43 个 TAR 租约预约；Windows 仍有约 124 GiB 空间，但部分 URL 连接超时，另有标为 ARC 的响应实际为 HTML。这些是用户提供的节点观测，本次仓库修改没有登录节点、重跑下载或重新验证远端磁盘。

同时，7 份新 parser profile 的 10,062 条观察都有年份，全部在 1996—2001 核心年之外，其中 7,950 条显式标为引用；151 份旧 profile 未知。158 个 `review_pending` 来源都没有保留的核心年 hostname-year 键，也都缺审核规则。这些维度重叠，不能相加成不同来源数。权威结算没有新增 EED。

因此存在三条不同的处理路径：

| 问题 | 对消费速度的影响 | 可以确认的下一步 |
|---|---|---|
| 原件缓存、待解析任务和预约挤占单节点空间 | 下载与解析相互等待，其他节点可能空闲 | 让原件交接、校验、接收确认和安全释放组成闭环；按真实空间与工作进度分配任务 |
| URL 超时或响应类型与格式不符 | 空间充足的节点仍可能无法得到可解析输入 | 按确切 URL 和响应收据处理传输错误与格式错误，保留原始响应及失败原因 |
| 已解析范围没有核心年度证据 | 即使前两项加速，这部分当前结果仍不能进入核心年度净结算 | 检查具体原件的日期语义、成员 schema 和证据角色，继续寻找或恢复明确未消费的核心年度原件 |

后两行不能归结为“再加解析槽”或“填一条通用审核规则”。上述结果也不能关闭整个 Archives Unleashed 来源族，更不能代表未解析包或没有 profile 的旧结果。

## 已增加的只读诊断

`source_performance` 继续读取现有分钟聚合；`source_supply` 在显式调用时检查队列与小 manifest。本轮没有给 worker 心跳增加历史扫描，没有重读原件或 parser 正文，也没有增加逐观察 SQLite 写入。

### 1. `supply.evidence_supply`：日期与引用的真实关系

此节复用固定行的 `source_parser_profile_totals` 和 `source_review_readiness_totals`，报告：

- 已知／未知 profile 来源数及覆盖比例。
- 有日期、无日期、核心年、核心年外和显式引用记录数。
- 未显式标为引用的核心年记录的上下界。
- 当前待审来源的核心年度键与审核前提，保留原有重叠关系。

profile 是**当前解析结果存量**，不是最近一小时的完成事件，也不是随机抽样。不能将其记录数除以性能报告的窗口长度，伪造每秒证据产量。旧 profile 缺失时，其记录不进入日期比例的分子或分母。

设 `C` 为核心年记录，`O` 为核心年外记录，`D` 为带日期的显式引用。旧 profile 没有保存核心年与引用的交叉计数。未显式标为引用的核心年记录数 `N` 只能确定为：

```text
max(0, C − D) ≤ N ≤ min(C, C + O − D)
```

只有两端相同时才报告 `exact: true`。这个统计描述的是记录上的标记，缺少 `year_evidence_for_target=false` 不能反向证明原件一定是合格捕获；它仍不是唯一 host-year、审核通过量或 EED。

按本轮用户报告，`C=0`，所以两端都是 0。`10062−7950=2112` 仅表示未显式标为引用的带日期记录，仍全部处于核心年外。7,950 条引用不是在 10,062 条核心年外记录之外新增的一组废记录。

只读检查还拒绝不可能的 profile：显式引用总数减去带日期引用数，不能大于全部无日期记录。遇到这种不一致，报告保留异常，不继续计算上下界。显式 manifest 清查中的有效 profile 数若与旧聚合不一致，`evidence_supply` 标记为不可用，逐来源诊断仍保留；避免其他来源的计数在求和后掩盖单份坏 profile。

### 2. `supply.source_triage`：把下一步绑定到确切来源

显式供给检查会读取当前 `parsed` 任务的小 manifest，以及最新保留的审核摘要。例子携带 `job`、`source_id`、原 URL 和 `recorded_input.sha256/bytes`，不把共享 `origin_family` 当成相同原件。

| 分类 | 含义与下一步 |
|---|---|
| `retained_core_keys_with_reviewable_evidence` | 已有保留核心键及来源可审核项，核对权威资产绑定和结算状态 |
| `retained_core_keys_need_qualification` | 核心键已存在，检查具体条目证据及绑定来源的审核规则 |
| `core_dates_need_target_and_rule_review` | parser 有核心年记录，核对源／目标角色和实际资格，不能直接发放 EED |
| `core_dates_only_on_explicit_references` | 可确定核心年日期都在显式引用上，需要目标网站本身的同期证据 |
| `only_outside_core_year_records` | 当前 profile 中全部观察的原始年份都在核心年外，先核对该原件日期范围，再决定是否扩展相关文件 |
| `date_or_edition_evidence_needed` | 尚有无日期观察，检查原生字段或可核验的历史版次，不默认废弃同期目录 |
| `parser_profile_unknown` / `parser_profile_invalid` | 日期分布未知或内部不一致，不能用作零产出判断 |
| `no_parser_observations` | 检查拒绝记录、成员类型和实际 schema |
| `settled_review` | 复用现有结算收据，不因本诊断重新开启已结算版本 |

审核规则可能依据可核验的历史目录版次建立年度键。因此分类先保留已经存在的审核核心键，不因 parser 原始字段无日期，就把这些来源降为没有年度证据。

`by_family_format` 展示同一来源族内部的不同结果；同族的未知、核心年、核心年外结果不会合并成一个关闭决定。`suggested_next_step` 是可执行的核查方向，本入口不会更改优先级、候选状态、审核规则，也不会自动获取关联大包。

`matched_profile_input_cost` 只在具有有效 profile 且有已记录输入大小的**同一批来源**内计算原件字节与原始核心年记录密度。未知大小的来源同时从该密度的分子和分母排除。原件字节是对应对象的大小，压缩包的解压体积、重试流量、跨节点传输和当前占盘不是同一指标。

### 3. `production_signals`：完成速度保留自己的分母

性能报告增加了紧凑的阶段信号：catalog 请求及候选、已接收文件任务及 publisher record、完成解析的文件及首个已解析 record、解析输入字节、来源版本内的可审核键。每个信号直接沿用原计数的观测时长与活动计时覆盖，不统一套用进程 uptime。

新增计数可能晚于台账启用：其 `covered_seconds` 只从该计数开始观测算起。缺少活动计时，`active_rate_per_second` 保持 `null`。窗口中没有该计数记录时，字段标记 `counter_not_recorded_in_this_window`，不将仪表缺失写成已测为零；收据明确记录的零仍是零。

catalog 候选包含查找页面和文件描述，不等于已经获得原件；来源版本内的可审核键可能跨来源或重审版本重复。净贡献继续只取 `target.measured_net_eed` 的权威结算记录。

## 如何执行

在持有现有 source DB 与 Hub 队列的节点，替换下面两个路径后执行。命令只读，不创建缺失数据库，不启动服务：

```bash
python -m creeperman.source_performance --source-db "<实际 source_db 路径>" --queue-state "<实际 source-hub state 目录>" --target-eed-per-day 300000 --window 3600 --sample-limit 60
```

先看 `production_signals` 的完成速度，再看 `supply.evidence_supply`，最后用 `supply.source_triage.by_category` 定位具体来源。`sample_limit` 只限制例子；triage 为每类最多给该数量，所有计数仍覆盖完整的当前范围。设成 0 只是不输出例子，仍会读取任务 metadata。

只要分钟聚合、不做来源清查时：

```bash
python -m creeperman.source_performance --source-db "<实际 source_db 路径>" --queue-state "<实际 source-hub state 目录>" --window 3600 --metrics-only
```

对一个旧 profile 未知的确切任务，可以先用现有只读入口查看保留 manifest：

```bash
python -m creeperman.source_review_status --queue-state "<实际 source-hub state 目录>" --job "<上一步得到的 job>" --summary-only
```

若确有必要恢复原始日期分布，应在拥有该 parser 正文的节点显式运行检查。该步骤会顺序读取并校验 parser JSONL，其成本不属于默认诊断：

```bash
python -m creeperman.source_review_status --worker-state "<实际 source-worker state 目录>" --job "<同一个 job>" --inspect-parser --summary-only
```

此检查不把远端 pathname 当作本地文件，不重写旧 manifest，也不自动补来源规则。

## 30 万 EED／日要求什么

30 万 EED／日对应平均 **12,500 EED／小时、约 208.33 EED／分钟、约 3.4722 EED／秒**。比较的是包含空闲时间的权威净结算完成速率；瞬时解析 MB/s、已抓字节和 API 成功率不能替代这个分子。

对同一批原件，生产率取决于处理字节速度、每字节的唯一核心年证据密度、审核通过比例、相对 B∪A 的净新增比例，以及净新增项的 EED 权重。必须使用范围匹配的记录才能计算这些转换关系。当前来源局部结果为零时，不能从一个零分母推导出“加速多少倍就达标”，也不能把不同阶段、不同窗口的计数直接相除当作转换率。

实际工作顺序是先解除已有原件在节点间流动和解析的阻塞，同时把下一轮消费指向有具体日期与出处线索的未消费对象。来源不限于光盘；原始 CDX／ARC／WARC、可核定版次的目录、档案馆持有的原件，以及具有真实逐行 `crawl_date` 的衍生表都可以进入同一条核查路径。没有逐行日期时，可以检查权威同期版次；不能从文件名、Zenodo 出版年或引用者年份补目标网站年份。

本轮诊断没有证明当前来源库存能支撑 30 万 EED／日。加速传输和消费解决的是资源使用问题，形成足够的核心年度净证据仍需由具体来源结果证明。

## 参考的成熟实现

- [Scrapy 调度器](https://docs.scrapy.org/en/latest/topics/scheduler.html)按 downloader 的实际活动选择下载槽，优先取活动下载较少的槽。这里可复用的是让任务分配感知实际占用的思路；节点有空闲 CPU，并不表示其磁盘或 URL 路径已经可用。
- [Apache Nutch AdaptiveFetchSchedule](https://nutch.apache.org/documentation/javadoc/api/org/apache/nutch/crawl/AdaptiveFetchSchedule.html)根据具体页面已变化、未变化或未知的状态调整重抓安排。对本项目可借鉴的是把已测负结果限定到确切对象和版本，并保留未知状态；不能用一个原件的结果关闭整个来源族。
- [Prometheus instrumentation](https://prometheus.io/docs/practices/instrumentation/)建议按离线处理阶段记录进入、进行中、完成和最近进展，并控制高基数标签与热循环中的仪表成本。本项目继续按批次记录生产收据，固定聚合服务运行状态；高基数的 source ID、URL 与 input SHA 仅出现在显式诊断例子和原收据里。

以上参考没有引入新的运行框架或监控守护进程。本轮实现与验证在仓库和隔离 fixture 中完成；未部署，未下载生产原件，未修改权威账本。
