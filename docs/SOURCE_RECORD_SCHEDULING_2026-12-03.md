# 文件、发布记录与有效历史来源的区别

本轮根据用户补充的 47 个 Zenodo 文件描述符核对计数、体积、已关闭范围和消费调度。输入来自用户提供的生产查询结果；本会话没有连接生产数据库、下载 TAR 原件、运行生产解析或改写权威账本。累计仍为 **490 host-year / 317.1713 EED**。

离线回归、独立复审与最终平台验证的范围见[工程验收记录](../audit/engineering/source_record_consumption_validation_20261203.json)；最终平台结果以对应提交的 GitHub Actions 为准。

## 1. 清单的可复算结果

原始候选标识和完整逐文件清单保留在工作区，不提交公共仓库。公开汇总见 [库存核对记录](../audit/source_record_inventory_reported_20261203.json)。GiB 按 `2**30` 字节计算。

| 对象 | 精确计数或声明字节 | 换算／解释 |
|---|---:|---|
| 文件候选 | 47 | 22 AUK、25 Parquet |
| 唯一 Zenodo record／对应 record DOI | **25** | 22 对 AUK＋Parquet，3 个仅 Parquet |
| AUK 文件 | 62,487,472,365 B | 58.195994 GiB |
| Parquet 文件 | 133,909,663,680 B | 124.713093 GiB |
| 全部文件 | **196,397,136,045 B** | **182.909086 GiB** |
| 全表最大的五件 | 89,491,062,690 B | 83.345047 GiB；原表 #23、#24、#1、#25、#26 |
| 原表最后六件 | 1,337,159,187 B | 1.245327 GiB；这是 Parquet 分组尾部 |
| 全表最小的六件 | 363,315,485 B | 0.338364 GiB；只覆盖 3 个 record |
| 每个 record 先选较小的一件 | 68,804,013,597 B | 64.078731 GiB，覆盖 25 个 record |
| 其余 22 件 | 127,593,122,448 B | 118.830355 GiB，仍是独立待处理文件 |

所以原报告中的「24 个 record」「21 对」和「头部五件 60.6 GiB」不作为计算依据。按 record 分组也不是证明有 25 份互相独立的语料：不同集合仍可能重复抓取相同 hostname-year，同一 record 的两种产物也可能含有不同成员、字段或角色。

最后两行描述一种处理顺序的原件成本，**不是已实现的流量节省**。没有比较两种产物的覆盖关系，就不能删除或永久跳过剩余 22 件。182.909 GiB 还是发布者声明体积，不是下载回执、解压体积、实际磁盘占用或证据容量。

## 2. 已关闭原件范围的核对

仓库已有明确处理收据的 Zenodo 8408539 对象是 `banners_output_20230930.json`。其关闭范围是已经解析的 appearances 年度差集；其余未解析 URL 和不同书目范围没有因此关闭。该 record、该文件的声明 MD5 与本次清单未匹配。[现行总表](CURRENT_EVIDENCE_AND_DECISIONS.md) · [实际收据汇总](../audit/academic_source_screen_20261201.json)

旧策略还讨论过 Zenodo 3749536 的匿名化 HTTP traces：匿名身份无法用于精确 hostname 路线，这是另一个具体对象的语义限制，并不是本次文件的下载或零差集收据。它也不在这份清单中。[旧策略中的具体对象](STRATEGY_AFTER_CENSUS_2026-11-25.md)

本轮检索没有找到这 47 个声明 MD5 在仓库公开审核资料中的相同摘要，也没有找到这 25 个 record 已被上述对象关闭范围覆盖的证据。**未匹配公开收据不证明节点未持有原件，也不证明不同版本或不同 record 的实际字节不重合。** 本次表格未逐条提供完整 `file_name`，不能虚构完成文件名级匹配。

已有文档提及其中的 Stonewall 50 record，属于来源研究线索；General record 的页面用于核对格式 schema。两种提及均不构成下载、解析完成或年度结算收据。保持具体候选已有 pending/deferred 等状态，不按整个 Zenodo、Archives Unleashed 或全部 TAR 文件作统一开关。

### MD5 与 SHA-256 如何对接

候选的 64 位十六进制 ID 是描述符身份，不是原件 SHA-256；元数据 witness 的 `source_sha256` 绑定元数据响应，也不是附件摘要。MD5 字符串不能直接与 SHA-256 字符串比较或换算。

现有代码已经支持正确对接：下载时对同一串字节核验发布者 MD5，并计算本地 SHA-256；复用已有原件时，`source_precheck.LocalCheck` 从实际文件核验库存 SHA-256，并计算待比对的 MD5。Hub 对保留的 body 也有摘要校验与缓存。于是「只有 MD5」无需阻断下载或本地复用；只有缺少同字节的双摘要证明时，才不能声称内容哈希已对应。[本地预检](../src/creeperman/source_precheck.py) · [消费队列](../src/creeperman/source_queue.py)

## 3. 来源年代决定目标价值

官方资料已能提供部分筛选依据，但要分清资料层次：

| 证据 | 实际说明什么 | 仍不能据此断言什么 |
|---|---|---|
| Archives Unleashed 的发布目录 | 将 24 个匹配 record 列为 2020 年发布的衍生数据；余下一个本轮未找到独立公开核对 | 2020 不是逐行抓取年；未检索到不是 record 无效 |
| Columbia 的 Ivy Plus 集合目录 | Global Webcomics 为 2018 年起；CAUSEWAY 为 2014 年起；Contemporary Composers 为 2013 年起；部分其他集合为 2019 年起 | 当前集合范围不等于已经检查了固定版本 TAR 的所有 `crawl_date` |
| CAQ 的 Zenodo 文件表 | 文件名为 `CAQ-2012--2018-11-parquet.tar.gz`，MD5 与用户该行一致 | 文件名是年代线索，不能赋给每条 URL 一个年度 |
| 本地 parser 的逐行 profile | 实际保留行的日期、核心／非核心年份、reference-only 角色 | 有日期的行仍不等于通过规则或基线外净 EED |

来源：[Archives Unleashed publications](https://archivesunleashed.org/publications/)、[Columbia Ivy Plus 集合目录](https://library.columbia.edu/collections/web-archives/Ivy_Plus_Libraries.html)、[CAQ record](https://zenodo.org/records/3687262)。三个资料层次不可互换，当前目录中的 present 也不能扩展一个 2020 年固定发布包的内容。

体积最大的文件属于 [Global Webcomics record](https://zenodo.org/records/3633737)。官方文件表确认 AUK 与 Parquet 的名称和 MD5；页面体积是十进制四舍五入显示，精确字节仍来自用户表格。结合该集合 2018 年起的官方说明，优先验证它是否含目标核心年份，比直接下载其最大的 30.8 GB 文件更有决策价值。这是投入排序的依据，不是全包零 EED 的实测结论。

最小文件组合适合验证两种适配器、校验、成员清理、回传和本地审核是否正常。它们没有因此成为最有希望产出 EED 的组合。每个节点继续尽量消费适合自身格式和容量的来源；存在有实际核心年份依据的未消费原件时，应通过明确来源优先级优先处理。

## 4. 调度与身份修复

实现参考两类成熟项目的明确语义：Archives Unleashed 将 AUK 的全文／网络／域频率产物与 Parquet 表分别说明，不能按共同 DOI 假定所有成员等价；Scrapy 的[官方优化文档](https://docs.scrapy.org/en/master/topics/optimize.html)将待发请求供给、全局并发、按站点并发和请求间隔分开检查。本版在这些约束之上实现本项目的 record 轮转，继续使用已存在的提供者节奏和节点容量背压。

### 文件身份与 record 身份分别保存

intake 保留 `record_id`、显式 `doi`、原始 acquisition qualifiers 和 `source_record`。分组只识别实际 Zenodo 文件 endpoint 及其明确 record 身份；不从机构名或文件名内的 Archive-It collection 编号猜 Zenodo record。concept DOI 不合并不同版本 record。

URL、record_id 与明确 record DOI 有冲突时，报告冲突并保持未分组。显式未分组状态随任务保留，后续不能再只看 URL 将它悄悄恢复。较旧任务缺少新字段时可从明确文件 URL 回填分组；旧 bucket URL 必须有保留元数据支持。

原 acquisition key 把许可证／访问提示与文件版本一起哈希；同 URL、大小和摘要的描述文字变化会造成重复任务。新 key 在有合法声明摘要时排除这两个描述性字段，继续保留 URL、大小、摘要、版本和 metadata_mtime。没有摘要时维持原来的保守身份。全部原提示仍保存在 descriptor 和 witness 中，来源权限在领取时继续核验；去重不授予访问权。

旧任务的兼容匹配不能把缺失的 qualifiers 当成空对象。只有恢复到绑定的原观察并确认版本、时间、大小和摘要时，才能建立稳定文件身份，附加新 witness 而不生成第二份下载任务。原件、已解析结果和已签出的 task descriptor 不因升级被覆盖。

队列先在没有来源库的情况下迁移、稍后才绑定来源库，也是支持的升级顺序。独立的来源绑定标记和 job 高水位让后续启动／intake 补齐可证明的旧文件身份；同一绑定没有新增 job 时只查标记和队尾，claim 不扫描历史。重建身份索引不生成新的下载、解析或实时指标收据。

### 同优先级内按 record 轮转

保留显式 priority 为首要顺序。每个 record 在该优先级中占一个轮转位置：领取一件后移到队尾；新 record 也追加队尾。同一个 record 内，已知较小原件先行，未知大小不当作零字节。格式、时间冷却、来源许可和本机磁盘准入仍须同时满足。

这不是「每个 record 只能有一个在途任务」。当其他 record 无可领取文件时，同组后续文件可以立即填满剩余解析槽；新 record 连续进入也不能靠永久“首次优先”饿死已开始 record 的另一 flavor。各文件继续有独立的下载、摘要、解析、review 和重试状态。已有任务重新入队时，更新 queued 任务的调度优先级，不靠重建任务使优先级生效。

组成员及轮转顺序持久化并建立索引，领取和计数随队列事务更新；心跳不逐条扫描已处理历史。源码实现与测试见 [record 调度](../src/creeperman/source_queue_groups.py) 和 [队列回归](../tests/test_source_queue_groups.py)。

## 5. 低开销指标与部署验收

已有 `admitted_sources`、`parsed_sources` 的历史数据仍按具体文件任务解释，不改写成唯一 record。新增 `admitted_source_records` 和 `first_parsed_source_records`：前者记录本账本首次接纳的已识别 record，后者记录其第一件文件首次解析完成。两者只在实际业务事务边界记录，不在每条 URL 上打点；升级回填不伪装为当下新增吞吐。

新计数器有持久的 `counter_observed_since_epoch`；`wall_rate_coverage` 给出各计数器实际使用的墙钟分母。旧 ledger 开始时间或一个跨升级窗口不能把上线前未测量的时间当成零值；服务重启也不重置这个起点。已存在文件指标继续沿用自己的原观测窗口。

`source_record_groups` 单列 record 状态，并区别“任一文件开始／完成”与“所有当前已知文件完成”。未知 record、文件候选、实际有效来源和全局净 EED 保持各自口径。同一版本 record 的多个文件、跨节点重试和两个 flavor 不重复增加同一 Hub 的首次 record 指标；不同版本 record 保持独立，跨独立账本相加仍须另作去重。

其中 `file_jobs`、`started_file_jobs`、`parsed_file_jobs` 统计已识别 record 组内的文件；未分组文件由 `ungrouped_file_jobs` 另列，不能从总工作量中丢掉。明确身份冲突还有独立计数；已确认的冲突不会因后续只读到一个正常 witness 而自行恢复。

只读性能报告中的 `supply.persisted_blocker_inventory.record_inventory` 汇总所有 witness 的 record 身份、冲突、flavor 配对和按声明大小的选择成本；`candidate_declared_sizes` 按候选去重计费。未知大小、冲突大小与真实零字节分别处理，sample_limit 只限制展示，不截断计数。`minimum_declared_bytes_total` 缺信息时为 null，不能把已知子集求和充当完整最小费用。

部署使用前轮相同解释器和依赖，保留原 source DB、Hub state、worker cache、收据和审核资产。Hub 启动时迁移记录索引，intake binding revision 更新触发原 feed 重检；无需删除队列或重下原件。沿用既有只读检查：

```sh
python -m creeperman.source_performance --source-db "EXISTING_SOURCE_FRONTIER_SQLITE" --queue-state "EXISTING_SOURCE_HUB_STATE" --target-eed-per-day 300000 --window 3600 --sample-limit 60
```

验收看真实状态转换：待处理文件入队；同优先级多个 record 获得任务；只有同组文件时槽位仍能填满；历史成功任务不因许可证文字变化再次下载；未知或冲突身份不伪装为独立来源；原件不足以证明核心年度时保持对应拒绝或待审。生产中原有 blocker 可能已随成功 intake 消失，所以 record 库存计数是当时 blocker 子集，不能要求它永远显示 47／25。

每日 300,000 EED 对应平均 **3.472222… 个净 EED／秒**。目标的分子仍只能取权威结算。提高请求率、解析字节率、record 完成率能移除工程浪费，但无法把核心年之外的抓取变成目标年度网站事实。应同时观察“核心年度可审键／原件字节”“明确审核通过键”“基线与累计去重后净 EED／墙钟时间”，不要用 record 数或 AUK/Parquet 文件数替代它。当前真实瓶颈模型见[吞吐与目标](SOURCE_THROUGHPUT_AND_TARGET_2026-12-03.md)。
