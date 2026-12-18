# D124：AWS 承担基线分发、派生查询和批量辅助计算

日期：2026-12-18。本文是仓库代码核查、公开规格核实与离线容量计算；没有访问 AWS
账户、上传基线、改变配额或部署函数。账户仍以用户提供的 **5 RCU / 5 WCU、Lambda
并发 10、剩余抵扣金 188.19 美元、免费计划到期 2027-06-02** 为上次已知状态，
不把这些数值当作本轮余额。D123 的主瓶颈仍是 Hub 的资源压力与控制链路。

## 1. 分工结论

**两个服务可以分担基础设施与查询。近期收益最大的是版本发布、派生状态查询和
批量辅助计算；各节点已有的精确 B 查差继续就地执行，最终新增仍由权威账本扣最新 A。**

| 工作 | 推荐承担者 | AWS 帮助与采用条件 |
|---|---|---|
| B 版本、年度摘要、分片目录；A 当前发布版本 | DynamoDB 小型 manifest registry | 每次版本变化写一次；让节点发现更新，减少向 Hub 轮询 |
| 仪表盘节点摘要、积压分布、延迟统计 | DynamoDB 派生视图 + Lambda 聚合 | 由已有事件/遥测摘要增量更新；仪表盘显示版本和更新时间 |
| 少量重复查询、缺本地副本时的查询结果 | DynamoDB 版本化小缓存 | 仅缓存已验证的 exact hostname-year 结果；缓存缺失回本地或标未知 |
| URL 规范化、摘要校验、统计归并、补证条件分组 | 批量 Lambda | 输入摘要/具体已存在的记录；不在函数中等待 Hub 锁或占业务租约 |
| 轻节点的 B 分片补齐、不可变 A 增量分发 | 后续小范围验证 DynamoDB 压紧块 | 必须有完整目录、版本与逐块摘要；先测缓存命中及实际读容量 |
| 高频精确 B 查差、完整 DuckDB 差集 | 本机、AWS 1、SY2；有余量时 GCP Worker | 复用现有本地基线与索引，不为每个键跨区 RPC |
| 许可、成本、租约、最终资格与净 EED | 唯一 Hub/结算写者 | AWS 只提供提示和派生数据；保留当前单一权威与原始回执 |

新增 AWS 读模型能减少未来仪表盘/统计对 Hub 的读取，但不会自动修复现有许可等待。
迁移和租约修复继续按 [Hub 迁移方案](D124_HUB_MIGRATION.md) 推进；
年份缺口继续按 [补证工作清单](D124_EVIDENCE_WORKPLAN.md) 执行。无年份依据的记录
不能因经过 Lambda 或命中缓存而变成合格证据。

## 2. 仓库已有的基础比“重新建云端基线库”更接近目标

| 已有入口 | 实际机制 | 本方案复用方式 |
|---|---|---|
| [baseline_index.py](../../src/creeperman/baseline_index.py) | 年度排序 TXT；约 4 KiB 叶块、每页 32 块；源摘要、块摘要与计数校验；排序查询复用当前块 | 本地精确查询；将来远程分块沿用同一年度身份和原始字节证明 |
| [parquet_difference.py](../../src/creeperman/parquet_difference.py) | 小批优先稀疏索引；较大/密集请求按触及字节选择已验证 Parquet 或 TXT 扫描 | 批量差集仍在有内存和本地磁盘的节点执行 |
| [source_review.py](../../src/creeperman/source_review.py) | 持久复用 B 句柄；按 A pointer/digest 构建本地精确 SQLite；结果显式绑定 B/A 快照 | 避免每任务重新载入全库；新缓存必须携带同样的版本约束 |
| [a_sync.py](../../src/creeperman/a_sync.py) 与 Worker 的 sync_reviewed | 已有 checkpoint、摘要连续的 delta、additions/retractions、失败回完整快照；当前远端来自 Hub HTTP | 有真实分发入口可接 registry/块镜像；本轮没有把 AWS provider 接入该入口 |
| [source_settlement.py](../../src/creeperman/source_settlement.py) / [discovery_policy.py](../../src/creeperman/discovery_policy.py) | 校验当前 publication；最终账本在短写事务中处理最新 A 与批次幂等 | 远端结果只能参与预筛，不绕开实际结算事务 |

注意：现有 v2 fences 还绑定源文件的 device/inode/size/mtime/change time。把 fences
复制进一个新 Lambda 环境，**不保证**能免建索引；不匹配时可能再次扫描整个年度文件。
若验证远程只读块，需增加可移植目录格式或明确的挂载验证流程，不能删除现有身份校验。

### 当前 D122 已经占用共享容量

[bridge.py](../../scripts/d122/bridge.py) 每条投影执行条件 Put；需要通知时，
[sweep.py](../../scripts/d122/sweep.py) 再条件 Update 冷却截止时间。默认投影间隔
0.4 秒：两次均成功、每项不超过 1 KiB 时，连续投影可接近 **5 WCU/s**，还未计其它
写入、重试和检查器。这里是代码推导的可能负载，不是本轮 AWS 实测。

无 GSI 的检查器每分钟轮转至多 20 个 job，按 4 个一批读取；控制键使用强一致读。
现有 Lambda 配置为 **512 MiB、30 秒 timeout、每分钟调度**。IAM 只允许
特定 d122# 键；新增 registry 命名空间需要专门的权限和接入改动。
代码默认表名与历史库存名称未必一致，实际表由 CREEPERMAN_TABLE 解析，不能直接把
crawler-shared-urls 或默认 creeperman-recovery 当成当前目标。

## 3. 25 GB 能否装下完整基线：先计算编码

[已记录基线审计](../../audit/baseline_summary.json) 给出：

- N = **140,073,629** 个 1996—2001 exact hostname-year；
- 六年 TXT 合计 S = **2,903,845,587 B = 2.7044 GiB**；
- 这是既有审计记录，本轮没有重新读取或散列生产大文件。

DynamoDB 每项需要额外 **100 B 存储开销**；属性名和 UTF-8/二进制值也占存储。
单是 N × 100 B 已为 **13.0454 GiB**。该 100 B 是存储计费开销，不另加进下节的
应用 item 读写大小。DynamoDB 的文档 GB 使用二进制单位，以下统一写 GiB。
[项目大小规则](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/CapacityUnitCalculations.html) ·
[大小单位](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html)

令 H 为所有规范 hostname 的总字节。ASCII 规范化后 H ≤ S，因而可以给出保守上界，
不用猜平均主机名长度。下面假设只有名为 pk 的字符串属性，无 GSI、其它字段或全局表：

| 逐项编码方案 | 全表大小上界 | 对 25 GiB 的意义 |
|---|---:|---|
| 独立、不可变版本表，pk = yyyy#hostname | S + 107N = **16.663 GiB** | 这种极简编码能够容纳；仍须扣其它表/索引用量 |
| 共享表，pk = b#16字符版本ID#yyyy#hostname | S + 126N = **19.142 GiB** | 可容纳的编码候选；短 ID 必须唯一绑定完整 manifest 摘要 |
| 共享表，每行重复 64 字符版本摘要 | S + 174N = **25.403 GiB** | 上界已越额；必须测实际编码，不能由上界单独断言必然超额 |

**“1.4 亿键放不进 25 GB”不成立。是否值得放进去，由吞吐、初始化、更新与访问方式决定。**
增加每项 20 B 字段就增加约 2.61 GiB；把全版本摘要存在 registry 而非每行重复，确有
存储价值。也可按 exact hostname 聚合六年位图，减少跨年重复项，但当前材料没有
全时期 distinct hostname 数或实际编码分布，不能捏造节省比例。仅存 hostname 哈希
不能代替完整 exact 键的比较和碰撞核验。

## 4. 逐键远程查询的主要限制是容量

对不超过 4 KiB 的项目，1 RCU 支持每秒 1 次强一致读或 2 次最终一致读；
不超过 1 KiB 的普通写入消耗 1 WCU。BatchGetItem 对每项分别向 4 KiB 取整，
BatchWriteItem 也不把很多小项合成一次免费写。事务操作还有额外容量成本。
[读写容量规则](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)

| 全部专用于此模型的容量 | 强一致读键/s | 最终一致读键/s | 小项写入/s | N 项普通 Put 初始化 |
|---|---:|---:|---:|---:|
| 5 RCU / 5 WCU | 5 | 10 | 5 | **324.24 天** |
| 25 RCU / 25 WCU | 25 | 50 | 25 | **64.85 天** |

这是持续容量的理想算术，不含重试、争用或索引。D122 已共享 5/5，不能把表的全部容量
再分配一次。即使确认总免费额度允许 25/25，并给 D122 保留 5 WCU，剩余 20 WCU
普通 Put 全量仍约 **81.06 天**。

D120 本机单进程已测 **35,491 键/s**。25 RCU 的最终一致逐项上限 50 键/s 比该样本
慢约 **710 倍**，还没计跨区延迟；本地基准不等于全部生产负载，但足以排除
“把所有本地查差逐键移到当前免费表就能提速”的方案。

普通 Put 的天数不是所有导入方式的下限：官方 S3 Import 可建立新表而不消耗 WCU，
按处理的未压缩输入计费；当前另有 Bulk put items 向已有表走独立容量路径。
它们需要 S3 输入及报告、实际地区报价和完成校验，不能归为已验证的免费导入。
即使降低了初始化时间，也没有提高之后 5/25 RCU 的持续逐键查询能力。
[S3 Import](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/S3DataImport.HowItWorks.html) ·
[Bulk put items](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/BulkPutItems.HowItWorks.html)

## 5. 压紧的不可变块：可以分发，收益取决于局部性

把大量完整键打包成二进制块能摊薄 100 B/item；DynamoDB 可保存压紧基线，不必一键一行。
它适合分片补齐和缓存层。已有五台机器的本地副本应优先继续使用。

一个**未实测的编码模型**：每 item 总属性数据 ≤ 4,096 B，其中 3,840 B 为原始二进制
片段，256 B 为键/元数据。约需 756,210 项，含每项 100 B 开销约 **2.955 GiB**；
目录、完整性证明、行边界和低填充率另计。普通写入每项 4 WCU，专用 5/25 WCU 下
分别约 **7.00 / 1.40 天**。现有 TXT 围绕整行扩展的 4 KiB 块不能直接当作这个编码。

读性能看“一批目标触及多少个未缓存块”，不看每块能放多少键。令批次有 K 个键，
触及 D 个新块，每块属性大小 b，则强一致读量约为 D × ceil(b/4096)：

- 同块包含并实际服务 128 个待查键时，25 RCU 可支持约 3,200 键/s；
- 128 个随机键分别触及 128 个块时，仍约 25 键/s，且下载了大量无关键；
- 已在节点缓存的块，后续查询不再消耗 DynamoDB 读取。

实际 item 为“4,096 B 正文 + 元数据”时会越过读边界，变成 2 RCU/强读、至少
5 WCU/普通写。不能把正文大小当作整个 item。单项最大 400 KiB 也不意味着大块免费：
接近上限的一次强读约 100 RCU，会明显挤占小表容量。
[项目与批操作约束](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html)

未来块格式至少需要：完整 B 身份、normalization、年度、完整覆盖区间、块顺序/上下界、
字节长度、记录数、SHA-256 和状态 complete 的 manifest。先写并验证不可变块，再条件
发布活动 manifest；未取到块、损坏块、暂未可见块均为“未知/回本地”，不能解释成不在 B。
分块清理也不能删除仍被活动版本引用的数据。

Bloom 仅是可选预筛。理论位数组 m = -N ln(p)/(ln 2)^2，p=1% / 0.1% / 0.0001%
分别约 **160.05 / 240.08 / 480.16 MiB**，未含目录和运行时。
只有从完整、同版本 B 构建且通过摘要校验的过滤器，其阴性才可用于 B 的缺席判断；
阳性仍做本地 exact 比较。部分构建、错误归一化或版本缺失必须退回精确路径。
由于已有精确本地索引很快，先量出实际探测 I/O 和筛除率，再决定是否值得引入过滤器。

## 6. Lambda 应按批次消耗预算

2026-12-18 查到的官方常规函数上限为 **1,800 秒（30 分钟）**；旧 900 秒说法已不适用。
内存与 CPU 配额有关，文档给出 1,769 MiB 约对应 1 vCPU；本账户实际可配置额度仍待核实。
本方案继续用短批，不需要接近运行上限。不能把本机 35,491 键/s 直接当作 Lambda 性能。
[当前 Lambda quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html)

设一批 k 个键，调用数 c = ceil(N/k)，配置内存 M GiB，平均计费时间 t 秒：

    计算用量 = c × M × t GB·秒
    理想计算完成时间 = c × t / 并发数

下表只作 N 个键、**512 MiB、每批 1 秒**的假设，时间须包含真实冷/热数据访问后重测：

| 每批键数 | 调用次数 | 计算 GB·秒 | 并发 1 的理想时长 |
|---|---:|---:|---:|
| 256 | 547,163 | 273,581.5 | 151.99 小时 |
| 1,024 | 136,791 | 68,395.5 | 38.00 小时 |
| 4,096 | 34,198 | 17,099.0 | 9.50 小时 |

批次变大通常也增加运行时间；表中同为 1 秒是敏感性场景，不是批量提速实测。
如果 1,024 键仍逐项访问 5 RCU 的 DynamoDB，最终一致读至少需约 102.4 秒的持续容量，
无法同时宣称“1 秒/批”。Lambda 批量主要适用于内存中的轻量处理、已缓存版本或
少量读后处理；它不消除下游数据库的容量限制。

官方免费层列出每月 100 万次请求、400,000 GB·秒，二者及其它函数消耗需一起检查。
现有每分钟 sweep 在 30 天执行约 43,200 次：

| sweep 平均时长假设，512 MiB | 月计算 GB·秒 |
|---|---:|
| 4 秒 | 86,400 |
| 10 秒 | 216,000 |
| 30 秒 | 648,000 |

所以不能把 400,000 GB·秒全部预分给新查询函数。恢复检查先保留，新增应用级批次并发
从 1 开始；只有实测剩余额度和消费速率允许才提高，不预占全部账户并发 10。
[Lambda 定价与免费层](https://aws.amazon.com/lambda/pricing/)

Lambda 的默认免费临时盘是 512 MiB；整套 2.704 GiB TXT 加索引不能直接放进这个空间。
更大的临时盘有额外计费；冷环境可能需要重新下载/建索引，并发环境也不共享可靠的热缓存。
通过 S3/ECR/EFS 放基线会引入第三种服务的存储、请求或传输费用，不能算成
“只用两个免费服务”。完整索引放 Lambda 只适合另行测量的小范围试验。
[临时存储定价](https://aws.amazon.com/lambda/pricing/)

## 7. 版本和一致性合同

| 对象 | 查询缓存身份 | 缺失或过期时的处理 |
|---|---|---|
| 冻结 B 的成员关系 | authority + 完整年度 SHA 集 + exact-host-v1 + hostname + year | 缺块/未完成发布为未知；回本地 exact |
| A 的成员关系 | authority + A revision + A SHA + canonical hostname-year | 只说明该 A 版本；新版本需要重查 |
| 资格判断/补证摘要 | 上述身份 + 输入/sidecar SHA + policy/rule version | 不同来源规则或审核版本不可互用 |
| 派生仪表盘 | publisher + source revision + updated_at | 标记延迟；不用于授予许可或结算 |

AWS 最终一致读可能暂时漏掉已写项目；GSI 也只支持最终一致读。即使强一致读到
DynamoDB 的“最新投影”，也不能证明异步发布者已追上 Hub 的最新 A。
因此 **远端 A 阴性永远不能独立授权最终新增**。
[DynamoDB 一致性](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html)

A 同步协议还明确支持 retractions。历史 A 阳性也不能无条件跨版本保留为永久排除。
最终结算维持现有规则：完整证据与 B 校验通过，再在权威事务内对最新 A 做幂等差集。
不能为了避免 Hub 请求，将最终结算直接换成远程 cache 或 Bloom 结果。

## 8. 仓库实现与部署顺序

本轮交付此评估和 [零网络容量计算器](../../scripts/d124/aws_capacity.py)。
没有增加一个尚无真实来源/身份校验的运行时 AWS provider，也没有更改 D122 资源。
后续接线按以下顺序完成，不需要为了 AWS 试验阻塞当前 Hub 修复：

1. **先补齐账单与占用测量。** 用户部署前读取实际表名、所有相关表/GSI 的 provisioned
   容量、ConsumedRead/WriteCapacityUnits、节流、Lambda Duration/调用/并发，以及免费层
   和抵扣金的适用范围。25/25 是公开权益说明，不是当前 5/5 表的已配置容量或独享余量。
2. **接 manifest 与仪表盘摘要。** 从现有 Hub publication/outbox/遥测出发，在 SY2
   唯一 bridge 上异步合并；不让 Lambda 反向全扫生产 SQLite。活动指针单调条件更新，
   每节点一分钟合并一个 ≤1 KiB 摘要的模型仅约 0.083 WCU/s，但仍要等实际剩余容量。
   先验证只读镜像，对比源摘要再让仪表盘切换。
3. **复用 A 增量入口。** 为 sync_accepted 的现有 fetch 合同实现可选不可变对象镜像，
   保持完整摘要链、retractions 和本地事务；远程缺件/节流回现有 Hub 分发或保留已验证
   本地版本。若没有块预算，先只发版本通知，不搬完整账本。
4. **加短批 Lambda 辅助任务。** 优先统计和补证元数据分组。当前 triage handler 只接受
   至多 23 条摘要，不能直接声称已支持上表 1,024 键；新批协议须携带输入/版本摘要、
   完整结果标记和幂等批号。统计函数不授予来源许可、年份资格或净 EED。
5. **最后决定块查询试验。** 用真实候选的排序/随机查询分别测冷暖延迟、触块数、命中率、
   校验 CPU 和单位查询 RCU；记录完整分发、函数冷启动和跨区字节成本。只有比现有本地
   路径有实际收益，才将它用于没有基线副本的节点。

验收应比较同一输入的 exact B/A 结果与版本、输出摘要、A 更新/撤回、旧 manifest、
缺块、损坏、节流和函数重试；任何不完整答复均不产生假阴性或重复结算。
同时确认 D122 的投影/通知滞后未增加，Hub 的实际 CPU/I/O 或查询量下降。AWS
不可用时，本地基线和权威结算继续工作。回退只关闭派生读取与新增发送者，保留原回执，
不重置任务、不清理历史成本。

    python scripts/d124/aws_capacity.py --rcu 5 --wcu 5
    python scripts/d124/aws_capacity.py --rcu 25 --wcu 20 \
      --batch 1024 --memory-mib 512 --batch-seconds 1 --concurrency 1

程序只读取审计 JSON 并向标准输出给出数学模型，不测 AWS、不读基线大文件，
不写账本或创建云资源。容量参数表示“专用于该场景的容量”，不是已核实可用量。

公开 DynamoDB Standard 免费层列出 25 GiB 和 25 RCU/WCU，但日志、SQS、Scheduler、
导入、备份、额外临时盘和跨区/出网传输需各自核算；新增 GSI 或自动扩容也会改变用量。
本方案没有保证零费用，也没有假定其它区域额度可以叠加。
[DynamoDB 定价](https://aws.amazon.com/dynamodb/pricing/) ·
[Lambda 关联费用](https://aws.amazon.com/lambda/pricing/)
