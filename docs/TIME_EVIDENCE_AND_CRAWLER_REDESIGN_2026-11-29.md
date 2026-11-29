# 年份依据、自动爬虫与 RSI 程序改进

**2026-11-30 接合更新：**当前生产结论见[证据与决策总表](CURRENT_EVIDENCE_AND_DECISIONS.md)。`review-export` 已扩展到既有 CDX 索引和离线直接记录，`temporal-observations` 将已有元数据索引携同manifest绑定导入；`settle --reviewed` 扣除累计A并分别报告本批/累计。下文“导出只覆盖回放”属于修复前状态。按来源规则的明确裁决与覆盖全部来源的自动资格判断仍需区分，不把时间解释器称作完整资格判定器。

2026-11-29。竞赛资格以仓库正式任务材料为依据；IIPC/WARC、Memento、HTTP 原始规范、WebKB 的论文及 ArchiveSpark、Heritrix、pywb 用于解释字段和改进执行机制。本文覆盖旧设计中“RSI 只优化操作排序”的目标范围；保留已经正确实现的基线、规则、全局去重与生产贡献账本。同日核读 `b7c5306` 新归档的正式原件后，校正了证据入口与下一步实现范围。

**生产核心是自动取得原件、识别年份依据、核实网站年度记录。RSI 根据失败和成本反馈改进这些实际程序。** 来源容量决定最终可取得多少历史事实，爬虫与校验程序决定这些事实能否被正确、低成本地恢复。两者需要一起优化。

## 0. 正式文档已经规定的边界

先读 [正式材料与指纹](competition/README.md)、[任务书](competition/Internet_Digital_Ark_Project_1020_Update.docx)、[更新日志](competition/Update_Log.docx) 和 [来源与审计解释](SOURCES_AND_AUDIT.md)。下表是对原条款的实现映射，不另设竞赛规则。

| 原条款 | 对自动爬虫与校验的要求 |
|---|---|
| §IV 第 1、2 项；09-23 更新 | exact hostname-year 必须有可复核的逐项证据。认可确切主机的目标年 CDX/快照、带日期的权威目录或链接图、可信保管方的逐项年度数据记录；后两类不必再取得 IA 命中。 |
| §IV 第 1、11 项 | 复用既有逐项逐年证据；按目标年取得合格 CDX 记录本身可以完成年份验证，不要求先探测、再重复取同一记录、最后一律下载正文。 |
| §IV、§XI、§XIII | 保留原件、版本、记录位置、日期语义和提取方式。批量数据必须明确把 exact hostname 与相应年度网站事实关联；只有集合名称或推测年份仍不足。 |
| §XIII | 在线测量按目标年分别查询，完成分页后才报告该范围的验证产率；截断、超时、限流与完整空结果分开。已有逐项合格记录与整个查询范围是否完成是两个状态。 |
| §XIV；09-17 更新 | DNS、注册、邮箱、普通文本引用不独立证明网站年度；主机还需通过语法及 IANA/历史 TLD 完整性检查。权威日期目录/图谱不能被笼统降为普通外链。 |
| §§I—II、V、XI | IA 的馆藏范围不能等同于基线已导入范围。按实际来源版本、消费范围和年度差集判断增量；特定版本零产量不能外推所有公开资源已穷尽，也不能反向保证仍有足量 EED。 |

§IV 的 WHOIS 表述与 §XIV、09-17 更新存在真实冲突。[来源与审计解释](SOURCES_AND_AUDIT.md) 已记录这一点，并采用网站证据口径；继续保留注册候选，不把该解释冒充组织者裁决。

[贡献者方法汇总](competition/Contributor_Data_Source_and_Methods_Summary_20261003.md) §3—5、11—14、17 已描述索引/原件获取、日期语义、来源台账、差集和反馈流程。它是实现参考，不能用其中旧平台扫查或其他历史方法覆盖现行限制。这里需要接合现有程序，不再从头设计一套来源发现系统。

## 1. 年份是证据关系的一部分

每项时间依据表达：`某对象 — 某事件/声明 — 某时间 — 原件定位`。不能只保存一个没有语义的 `year`。

一条待验证的年度记录至少具有以下关系：

`原件/捕获 → 原始 URL 或目录条目 → exact hostname → 事件/版本日期 → 网站证据规则`。

必须区分：

- **目标网页响应**：证明目标 URL 在某次历史观察中返回过什么。
- **历史资料载体**：保存目录、图谱、镜像包等资料；载体本身的抓取时间不必等于其中网站事实的年份。
- **目录或图谱中的声明**：年份依据需要从具体版本与条目关系继承，且该关系必须属于竞赛认可的证据类型。
- **普通引用**：源页日期说明引用发生的上下文；不会自动成为被引用目标的网页观测日期。

时间解析器输出结构化主张；网站校验器依据固定来源规则确定其资格；年度差集与结算器才计算 EED。这三个阶段可以自动运行，不需要把所有普通记录留给人工逐行判定。未知格式、时间冲突、身份不明或内容异常才进入补证/异常队列。现有程序尚未全部接通此内环，实际完成范围见第 7 节。

## 2. 国际依据与机器处理方式

| 原始字段/材料 | 国际语义 | 本项目如何使用 | 不能推出的结论 |
|---|---|---|---|
| ARC 捕获头；WARC response 的 WARC-Date | 原始采集记录及记录开始捕获数据的时间 [1] | 保留原始 URL、类型、日期、响应、位置和来源；完整时间按 UTC 归年 | 任意具有 WARC-Date 的记录都是网站捕获 |
| CDX timestamp | 索引中的捕获时间 [2] | 核对返回 original 的 exact hostname、实际时间、原始行与来源定位；满足任务书的记录可直接构成年度证据，正文按缺失条件加载 | 请求年份等于返回年份；任意错误记录或不匹配主机的命中都合格 |
| Memento-Datetime | 返回资源所代表的历史状态时间；Accept-Datetime 是偏好 [3] | 校验实际返回时间与 rel=original；保存请求/实际时间差 | 请求了 1999 就证明返回的是 1999；根 HTML 的年份可以分给嵌入资源 |
| 原始 HTTP Date | 原响应消息产生时间；HTTP/1.0 规范已有定义 [4] | 与原件及 URL 映射一起保留；可在明确来源规则下支持响应年份 | 本次下载连接的 Date 证明历史年份；任意自述头自动合格 |
| 原始 Last-Modified | 服务器认为内容最近修改的时间 [4] | 内容版本线索、异常检测和检索优先级 | 该主机在内容修改那一年已经提供这个网页 |
| 出版方目录 Generated at / 明确出版版次 | 原件版本或其中声明的日期 | 按竞赛允许的同期目录/图规则，绑定具体版本及条目 | 较晚聚合目录可按猜测向六年分摊 |
| revisit 的当前日期与旧 payload 日期 | 当前访问事件可复用此前正文 [1][5] | 当前 URL/日期独立保留，按引用读取旧正文 | 旧正文日期替代当前观察日期；相同摘要意味着相同主机 |
| conversion、metadata、resource、文件 mtime、上传/恢复时间 | 格式转换、存储和保管活动或其他内容线索 [1] | 保存其真实角色，必要时追溯原记录 | 转存年份就是目标网站年份 |
| 页面正文年份、版权日期、统计模型推断 | 文字声明或推断 | 帮助选择后续检索/补证 | 推断器可以改变竞赛认可的证据标准 |

日期只精确到年、月或日时保留该精度，不补造时分秒。不确定区间跨年时保留未决，不自动给每年各记一次。重复时间头不得先压成单值再“验证”；原始值与歧义必须进入记录。时间一致性研究指出复合回放的不同资源可能来自不同时间，适合用于机器诊断，不能授权竞赛自动补年。[6]

### 2.1 WebKB 是已经定位到的实现问题

CMU 官方说明称集合于 1997 年 1 月采集，页面保留 MIME 头，文件名由原 URL 将 `/` 转成 `^` 得到。[7] Boese 与 Howe 的 CIKM 2005 论文 §2.1 根据原件 headers 指出实际下载发生在 1996 年 11—12 月。[8]

因此，新适配器同时保存：

- `collection_year=1997`：集合上下文；
- `http_date`：逐页原始 Date，含原始拼写；
- `last_modified`：内容修改时间；
- exact URL、tar member、来源文件身份。

有有效原始 Date 时，它成为响应消息时间主张；无 Date 时只保留集合线索；只有 Last-Modified 时不生成响应年份。重复 Date 保存多个值并保持未决。上述变化不会改写已经结算的历史台账，也不把所有 WebKB 页面自动认定为合格网站。

### 2.2 DMOZ 决定了另一条不可缺少的执行分支

已经结算的 DMOZ 案例中，2000/2001 生成的出版方原件由 IA 于 2006/2010 保存。已核实的版次时间与条目按任务书目录规则产生了 100 项、63.2063 EED。详情见 [原件结算](DMOZ_ARCHIVE_EDITIONS_2026-11-27.md)。

因此，爬虫必须按对象角色路由：目标捕获可先筛 capture year；历史原件载体须先解析版次及内部记录。不能给全部请求加统一的 1996—2001 捕获时间限制，也不能因为载体 hostname 已在基线就丢弃整份资料。

## 3. 成熟项目如何高效执行

### ArchiveSpark：轻量索引优先，按依赖加载正文

ArchiveSpark 从指定档案集合的 CDX 元数据起手，先过滤/分组，保留记录按需加载 WARC，派生字段保留依赖与来源。[9] 对我们的迁移是：

1. **目标捕获**：先提取 exact hostname、观测时间、记录类型，按年差集。元数据已经满足证据条款的记录直接进入裁决；只有残差的未满足条件需要正文时才加载。
2. **目录/镜像包载体**：先识别真实版次，批量解析条目，随后按目标 hostname-year 差集。
3. 原件已有时，优先本地定位与读取；不为已有合格材料强制增加一次 IA 查询。

对于没有索引的压缩 ARC/WARC，首次建索引仍需读取/解压流。这里节省的是正文物化、HTML/文本解析、后续重复扫描与网络回取；不能声称第一次扫描只产生元数据量的物理 I/O。

### Heritrix：种子和范围声明，处理器与前沿反馈分开

Heritrix 的 crawl job 显式提供 seeds、scope、处理器链和 frontier；抓取结果继续影响队列、重试和访问时机。[10] Creeperman 的起始任务应是可执行的资料对象：

`URL/文件定位 + role + 预期时间依据 + 可展开范围 + 来源版本/处理进度`。

例如“出版方历史版本目录”展开为待取版本，“ARC/WARC 索引”展开为待读记录，“普通历史页面”产生补证线索。这些起点不因名称有名就获高优先级；实际成本、处理完成范围和最终贡献进入反馈。

### pywb：正文复用与事件身份分开

pywb 在可用时先解析 revisit，再进行字段与时间筛选。它补充旧 payload 的位置和内容字段，保留本次记录的 URL 与时间。[5] 因此：

- 同一 payload 可缓存读取和部分内容特征；
- 每条捕获仍单独绑定 hostname 与观察年；
- 涉及相对链接、base URL 或目录版次的解析不可只按 digest 共用；
- 未解析 revisit 不应在所有流程中被统一当作非 HTML 丢掉。

早期 ARC 本身没有 WARC revisit 类型；支持该机制是格式兼容性改进，不表示已经发现新的大规模早期库存。

### BUbiNG / StormCrawler：网络、解析和状态反馈分离

BUbiNG 分开抓取与解析，前沿维护按访问目标组织的队列和磁盘溢出；StormCrawler 将正文数据与状态更新分流，调度器决定再次处理时机。[11][12]

我们的适配保留现有 Temporal 运行结构：网络 worker 按实际提供者预算领取任务，离线 parser/validator 可在资料附近并行，节点间传任务与原件引用。`web.archive.org` 内嵌的历史 hostname 不是实际限速服务；不能按每个历史主机各自放行后向同一档案馆叠加流量。

## 4. 自动爬虫与校验器的生产内环

```mermaid
flowchart TD
    A["带角色的资料前沿"] --> B["取得索引、头或原件"]
    B --> C{"对象角色"}
    C -->|目标捕获| D["目标身份与观测时间"]
    C -->|历史载体| E["版次与内部网站记录"]
    D --> F["年度差集与按需补证"]
    E --> F
    F --> G["来源规则与确定性校验"]
    G --> H["年度贡献、成本与失败原因"]
    H --> A
    G --> I["未决项补证队列"]
    I --> A
```

### 4.1 来源规则只确认一次，逐记录校验自动执行

来源规则必须把现有任务书映射到具体数据 schema：原始身份如何恢复，哪个日期对应哪个事件，适用哪条证据条款，哪些索引、条目或响应足够，截断与重定向如何处理，以及记录定位方式。已有明确条款不需要用户重新定义。允许的规则属于冻结评价依据，不由 RSI 候选修改；也不能给目录、图谱或合格 CDX 统一追加 HTTP 200 正文回放门槛。

规则明确、记录满足条件时，机器可以产生可追溯的本地合格决定；存在冲突时输出具体缺口。`settle` 继续核算显式决定，不承担猜测原件含义的任务。当前 `settle` 仍依赖外部已审核决定，完整的按来源自动资格判定器是下一项生产集成；不能把时间解析器说成已经完成这个判定器。

### 4.2 校验顺序与复用

1. 检查来源身份、读取范围及记录定位；识别对象角色。
2. 提取 typed time claims，校验原始 hostname，分离目标与载体。
3. 对能确定的目标 hostname-year 做本地 B/A 差集，避免为已有年度重复补证。
4. 仅为未完成的证据条件加载正文、解引用 payload 或发补证请求。
5. 执行来源规则，输出 qualified / needs_evidence / rejected 及具体原因。
6. 一份合格年度证据足够时停止同年重复取证；已经取得正文中尚未处理的资料链接可继续展开。
7. 保存实际请求、读取字节、解析/校验耗时、失败边界和新增 EED；同一个年度键全局只计一次。

完整范围内的空结果、限流、网络失败、分页未尽、原件截断分别记录。重试由新材料、索引变化、端点恢复或有界复核触发；不能用周期重试替代来源进展。

### 4.3 优化应针对哪个成本

对一批材料，记录 `网络获取 + 解压/读取 + 解析 + 校验 + 差集` 的实际阶段成本。固定预算下目标仍是新增合格 EED；在相同正确输出下减少请求、字节或耗时也有价值。总体速度不能由某个局部解析基准直接外推，网络与离线阶段均须独立报告。

## 5. RSI 必须拥有两种不同的评价任务

### 操作选择任务：下一步做什么

现有 `creeperman_replay` 对封存的 action/outcome/cost 评价排序、探索和路径反馈。它继续有用，但不能衡量新解析器，因为操作结果和成本已经固定。

### 程序改进任务：同一项工作如何做得更正确、更快

新增 `creeperman_temporal_program` 真正执行候选 `solution.py` 的 `transform(record)`。输入是原始字段，可信 evaluator 与 literal oracle 冻结；候选必须返回完整正确的对象、时间角色、原值、精度与异常信息，随后比较真实处理成本。

| RSI 可改进 | 固定条件 |
|---|---|
| 解析实现、缓存、批处理、索引读取、正文加载、请求合并、失败恢复、任务顺序 | 竞赛规则、来源资格规则、B/A、权重、原件身份、正确性 oracle、访问预算 |

算法缺陷与效率问题都能产生程序修改。若候选提出支持一种此前未覆盖的证据类型，应先独立核实语义并更新版本化任务合同，再评价新实现；不能让候选自己修改 oracle 取得高分。

程序优化使用同一批原件/字段的实际重放，衡量真实解析或校验行为。请求计划的改进还需要有请求语义的记录服务或新的有界真实执行，不能沿用旧 action cost 宣称省了新请求。

同源同版本样本不能同时承担训练和独立泛化证明。新确认可以证明同一候选重现行为；跨资料家族/版次的验证用于检查泛化。小型公开 synthetic corpus 只是合同验收，不能作为生产准确率或竞赛收益的估计。

## 6. RSI 如何自动修正爬虫

目标执行链为：

`生产日志与失败原件 → 定位失败阶段 → 编码 worker 修改允许的算子 → 固定原件执行 → 独立正确性/成本评价 → 新确认 → 发布算子版本 → 新操作采用 → 生产反馈`。

失败应定位到真实步骤，例如：缺原始日期、用集合标签覆盖逐页头、回放漂移、正文重复解压、定位不准确、批量请求可合并。它们是 worker 的诊断输入，不替代 EED 奖励。

发布新的程序需绑定源码与运行依赖；生产 action 的 operator SHA、输入对象、来源规则及评价版本更新。旧回执保留旧算子，不把新程序的表现倒填到旧操作。沿用 RSIforme 已有候选档案、固定 evaluator、恢复与确认机制，不再另造研究控制器。

当前新增的程序任务提供真实执行/比较/确认能力；RSIforme 也已有 `ResearchController`、`research-init` / `research-prepare` / `research-run` / `research-finalize` 和 `export` 编码研究流程。缺口是新任务尚未生成该控制器可用的 profile 并接入提案循环，而不是缺少研究控制器。生产 operator 版本采用和完整自动资格判定同样尚未接通。`--candidate` 可以评价已生成的程序；没有传入候选时是初始程序确认，不声称发生自主算法发现。

## 7. 本轮具体实施与入口

已经落地：

- `src/creeperman/temporal.py`：独立、可执行的时间主张解释器；支持 WARC、WebKB、replay、directory、reference 角色，保留原始日期、精度、UTC 年界、重复/缺失/非法日期和请求漂移。
- `extract.py`：WebKB 保留原响应 Date，不再以 1997 覆盖逐页日期；WARC 保存不同日期角色并按 UTC 归年。正文外链明确仍是目标线索。
- `online.py`：回放保留实际返回、原响应、恢复时间的 typed claims；重复时间头和不唯一的 original 不再静默选择；现有 replay 身份资格边界保留。
- `sources.py` / `catalog.py`：时间主张在入库、重新读取和审核导出中保持。
- `temporal_index.py`：ARC/WARC/WebKB 的流式元数据索引，保留原始身份、真实定位、时间字段与一次计算的来源指纹；不构建 HTML DOM，不自动计分。
- RSIforme `examples/creeperman_temporal_program`：候选程序实际执行，固定完整输出校验，真实耗时比较、恢复、新确认与程序发布档案；与旧排序任务并存。

元数据索引入口（执行机的真实路径由操作者已有资产绑定）：

```bash
PYTHONPATH=src python -m creeperman.temporal_index \
  --format warc /absolute/path/to/original.warc.gz /absolute/path/to/new-index

PYTHONPATH=src python -m creeperman.temporal_index \
  --format webkb-tar /absolute/path/to/webkb-data.gtar.gz /absolute/path/to/new-index
```

已抽取的原始时间字段也可直接解释：

```bash
PYTHONPATH=src python -m creeperman.temporal raw-times.jsonl typed-times.jsonl
```

RSIforme 中的程序评价入口：

```bash
PYTHONPATH=src python examples/creeperman_temporal_program/run.py \
  --store /absolute/path/to/new-program-run --negative-control
```

要比较已生成的程序，增加 `--candidate /absolute/path/to/solution.py`。这个入口实际运行程序，不访问历史候选，不向生产贡献账本写入 EED，也不会自动替换生产代码。

### 下一项生产接合：复用已有执行器与研究控制器

来源注册和 `source_frontier` / `source_pages` 前沿、`runtime.dispatch/serve` 与 `BatchWorkflow`、在线计划/worker、`catalog.review_export/settle`、`competition_cycle` 和 `DiscoveryEpoch` 均已有实现。当前闭环状态以 [竞赛 RSI 循环](COMPETITION_RSI_LOOP_2026-11-29.md) 为准；不要继续沿用旧文档中已经过时的“生产回执尚未接入 recorded epoch”的描述。

需要补的连接为：

1. **待审记录到明确裁决**：按上述正式条款生成来源规则决定，保留证据定位和未决原因，输出 `settle` 已使用的 `verified_web_year` decisions。在线回放沿用 `review_export` 的 `pending_review` 入口；该导出目前只覆盖回放，不能让 CDX 索引、目录或其他原件为进入该入口而被迫补回放。这些材料使用现有离线原件 ledger 通道，再接 `settle → import-settlement → finish`。`settle` 已核验回放身份/年份和载体摘要，不能称作“没有校验器”；缺的是上游按规则自动裁决。优先消费已有原件及未审记录，补足条件时才请求新材料。
2. **真实程序任务到现有编码循环**：让 `creeperman_temporal_program` 输出包含真实 baseline、evaluator、输入原件范围和预算的 research profile，交给已有 `ResearchController`。初始评价、负对照和确认均计入预算，不另造控制器。
3. **已确认程序到生产算子**：将确认通过的程序版本与下一次实际执行采用的 operator 源码/依赖绑定，再由已有 `DiscoveryEpoch.declare(operator_path=...)` 记录身份；仅修改离线 release 文件不能声称生产已采用。

若需串联 `next → executor → verifier → finish`，增加调用这些现成入口的薄适配层即可，不重建任务队列或通用 runner。上述三项是尚待实现的连接，不是本次文档校正已经完成的功能。

本轮没有重新查询竞赛候选、没有重新计算真实基线差集、没有新增竞赛 EED。验收记录与精确实施边界见 [工程验收](../audit/time_evidence_20261129.json)。

## 参考来源

1. IIPC, [WARC 1.1](https://iipc.github.io/warc-specifications/specifications/warc-format/warc-1.1/)，字段、record types、conversion 与 revisit；[warcio](https://github.com/webrecorder/warcio)，ArchiveIterator 与 index 实现。本轮本地代码核对版本 1.8.2。
2. Internet Archive, [Wayback CDX API](https://github.com/internetarchive/wayback/blob/master/wayback-cdx-server/README.md)。
3. Van de Sompel, Nelson, Sanderson, [RFC 7089: Memento](https://www.rfc-editor.org/rfc/rfc7089.html)，§2.1–2.2。RFC 为 Informational，本文引用其协议语义。
4. Berners-Lee, Fielding, Frystyk, [RFC 1945: HTTP/1.0](https://www.rfc-editor.org/rfc/rfc1945.html)，§3.3、§10.6、§10.10。历史 HTTP 日期格式与字段含义。
5. Webrecorder, [pywb CDX operations 源码](https://pywb.readthedocs.io/en/latest/_modules/pywb/warcserver/index/cdxops.html)，`process_cdx`、`cdx_resolve_revisits`；[revisit 说明](https://github.com/webrecorder/pywb/wiki/PyWb-Record-Lookup-and-Revisits)。
6. Ainsworth, Nelson, Van de Sompel, [A Framework for Evaluation of Composite Memento Temporal Coherence](https://arxiv.org/html/1402.0928v3), 2014。
7. CMU, [The 4 Universities Data Set](https://www.cs.cmu.edu/afs/cs/project/theo-20/www/data/)。
8. Boese & Howe, *Effects of Web Document Evolution on Genre Classification*, CIKM 2005, [DOI 10.1145/1099554.1099715](https://doi.org/10.1145/1099554.1099715)，[作者提供的全文](https://www.researchgate.net/publication/221615171_Effects_of_web_document_evolution_on_genre_classification)，§2.1。
9. Holzmann, Goel, Anand, [ArchiveSpark: Efficient Web Archive Access, Extraction and Derivation](https://www.helgeholzmann.de/papers/JCDL_2016_ArchiveSpark.pdf), JCDL 2016, DOI 10.1145/2910896.2910902；[作者代码](https://github.com/helgeho/ArchiveSpark)。
10. Heritrix, [Configuring Crawl Jobs](https://heritrix.readthedocs.io/en/stable/configuring-jobs.html)；[Bean Reference](https://heritrix.readthedocs.io/en/latest/bean-reference.html)。
11. BUbiNG, [作者维护的 Frontier API](https://law.di.unimi.it/software/bubing-docs/it/unimi/di/law/bubing/frontier/Frontier.html)。
12. Apache StormCrawler, [官方文档](https://stormcrawler.apache.org/docs/latest/index.html)；Crawler Commons, [URLFrontier API](https://github.com/crawler-commons/url-frontier/blob/master/API/urlfrontier.md)。

国际方法提供时间语义和执行机制；本文的 hostname-year 差集、来源资格策略及两层 RSI 目标是依据本竞赛的适配，不归为这些论文已经验证的竞赛收益。
