# 从国际项目到可计分增量：下一条路线的判断与实现

**2026-11-30 纠正：**本报告的字段与来源文献核查保留，路线优先级由[当前证据与决策总表](CURRENT_EVIDENCE_AND_DECISIONS.md)覆盖。此前没有充分综合已完成的 census、全量交集、Roteiro、两批 DMOZ 与多批在线结果；不能因本会话没有挂载原件而推迟这些结果已经支持的结论。JISC/UMN 尚未绑定具体未消费原件，不再列为第一生产验证任务；权威目录直接审核已由 Linux Gazette 和 DMOZ 实际证明。先复用现成资产、修复已知通路缺陷并按范围关闭饱和操作。

2026-11-29（UTC+8）。审计起点：`651d599a78e1027dd3b8d5a644eca070ce637df6`。本轮读取正式任务书和更新日志原件、现有来源与结算记录、提取和差集代码，并核读下列机构文档、原始论文与作者实现。历史生产数值来自仓库收据及用户执行报告，本轮没有重新读取执行机上的年度基线、原件库或累计裁决数据库。

## 1. 当前判断

**最值得先做的是：核查权威年度链接图的证据分支，以及已有原件在身份、年份和记录角色上的提取覆盖。**其中存在已经确认的程序字段丢失，也存在尚待实测的可计分余量。后者不能先写成收益。

本轮还找到一个值得继续定位原件的独立观测族：NLANR/IRCache 的历史代理访问日志。原始报告记录了从这类日志提取的数十万主机名，但尚未找到可立即取得的目标期原文件，具体字段和状态过滤仍需由原件确认。NTCIR 的实际抓取清单值得保留，同时必须修正日期字段解释。它们目前都不能填入已具备的生产容量。

**现有公开证据仍未建立一条足以达到约 76.4 万新增 EED 的路线。**这个结论限定于已经取得和核实的材料，不表示整个早期 Web 已经无处可找。下一轮需要用一份具体资料的真实剩余主机年回答容量问题，不能继续用百万网页、馆藏规模或程序速度代替。

### 已有结果对路线的约束

| 已处理对象 | 实际处理范围 | 结果 | 决策含义 |
|---|---|---|---|
| LAW WebBase 2001 | 全部 118,142,155 URL 节点；738,469 个 host | 738,468 在同年基线；唯一残差零权重且未通过后缀审查；0 EED | 同一全节点集合再区分源/目标，不能增加其 2001 年候选容量 |
| DMOZ 四个版次 | 合并 1,525,310 host-year | 100 项本地合格；63.2063 EED | 出版方版次可构成年份依据，但已测头部目录高度重合 |
| PC Press 首批 | 1,960 HTML；4,468 个外链目标 host | 4,465 在 1996 基线；3 项只有线索；0 EED | 本批缺少新的合格目标，不能据此估计全部光盘的随机新增率 |

出处：[WebBase/早期 DMOZ 收据](ARCHIVE_ENGINEERING_2026-11-27.md)、[DMOZ 完整版次结算](DMOZ_ARCHIVE_EDITIONS_2026-11-27.md)、[PC Press 执行报告复核](PCPRESS_BATCH1_REVIEW_2026-11-29.md)。最后一项是用户报告中的运行结果，未在本环境独立复算。

当前冻结核心基线初算为 **76,430,446.4446 EED**；可达到的四位小数 1% 门槛为 **764,304.4645 EED**。最新公开累计 **155 host-year / 100.9875 EED**，约为该门槛的 **0.013213%**，还差 **764,203.4770 EED**。这些数值来自[基线审计](BASELINE_AUDIT.md)和上述累计收据，正式提交使用届时适用基线。已有 20 项原件残差的 loose 上界为 9.6583 EED，适合完成短链审核，不能承担规模突破。

## 2. 把“出路”写成可以验算的对象

计分对象是 `k=(exact hostname, year)`。对具体资料版本/分片 `s`，令 `Q_s` 为按适用来源规则真正合格的年度键；`B` 是冻结年度基线，`A` 是已结算年度集合。来源组合 `S` 的新增为：

\[
G(S)=\sum_{k\in(\bigcup_{s\in S}Q_s)\setminus(B\cup A)}w(\operatorname{TLD}(k)).
\]

这一定义带来三个可执行判断：

1. **多来源取并集。**同一年度键在几个馆、几份目录中出现，只贡献一次；逐源上界不能直接相加。
2. **候选残差只是条件上界。**尚未裁决的 `P_s` 只有在所声明的身份和年度投影成立时，才能作为该投影的待兑现容量。把这些键全部通过所得到的 EED，仍不等于真实合格 EED，也不覆盖尚未读取的其他版本。
3. **程序改进和证据扩充对应不同变量。**正确性固定时，更好的解析/缓存降低恢复 `Q_s` 的成本；修复真实漏提取可以恢复此前丢失的键；新原件、版次或未消费记录角色才扩大可读事实范围。RSI 必须定位自己改善了其中哪一项。

若一组已完整枚举的资料，跨源去重后的全部待审上界仍低于剩余门槛，它就不能单独支撑达标。这个有限集合的结论可以确定；无需把它外推为全网不可行。

### IA 收录与基线包含之间没有自动蕴含

`IA 有 (h,y)` 与 `B_y 有 h` 必须分别查。IA 的采集记录、进入公开索引的记录、某次发布的派生数据、基线实际导入结果是不同集合。但项目已有“IA 主体来源近乎处理完”的用户事实，因此重新进入必须指明未消费的版本、范围、角色或投影；不能重新把整个 IA 当作新来源。[仓库依据](ARCHIVE_ORIGINS_AND_RESIDUAL_FRONTIER.md)

同一档案页被两个馆保存，可能只是交付副本；同一页中的正式年度图目标，则可能是不同的证据投影。判断收益要同时看采集祖源和所提取的关系。

## 3. 第一条具体路线：把权威年度图按图谱证据处理

### 3.1 规则与字段实际允许什么

[正式任务书](competition/Internet_Digital_Ark_Project_1020_Update.docx) §IV 第 2 项接受带日期、逐项可追溯的权威目录/链接图；§XI 还明确提到 UKWA host-link graph、UMN DRUM link lists 与 Arquivo 索引。满足该类别的记录可进入来源规则审核，不需再把目标 HTTP 回放设为必经步骤。

British Library 的 JISC 图是机构正式发布的数据。原始行包含 `crawl_year | source_host | target_host` 与链接 URL 计数；年份描述源页所在抓取年。它提供的是年度链接关系，不应被改写为“已取得目标服务器当年 HTTP 响应”。其下载、字段和解释见 [R1]，采集祖源与馆藏范围见 [R2]。

这里的关键区别是：**源页抓取时间不能凭推理变成目标响应时间；但竞赛本来就允许符合条件的年度图谱记录作为另一种证据。**如果已有图一直被送往普通外链补证队列，就存在尚未审核的证据分支。把自行抽出的普通外链另存成图文件，并不会自动使它获得机构年度图谱的来源资格。

### 3.2 已确认的源码问题与尚未确认的收益

审计起点中：

- `config/source_registry.json` 将 JISC 标为 discovery，未列出 `historical_graph` 审核路线。
- `extract.py` 生成 `jisc_source_hint` / `jisc_target_hint`，保留关系两端和计数。
- **`sources.records(..., 'observations')` 的字段白名单不含 `source_hostname / target_hostname / link_count`。**提取后的观察再读入时，关系信息会丢失。
- `settle.py` 已有离线 `historical_graph` 入口，接受有来源摘要、定位、日期语义及明确裁决的账本；无需重建结算器。

本轮修复字段传递，并明确 `graph_role`、`graph_crawl_year`、`link_count_unit`。hint 名称保留；没有自动授予证据资格或计分。由此证明的是传输缺陷已修正，**尚未证明过去因此漏计了任何具体 EED**。

### 3.3 真实取得状态

本轮读取了 JISC 官方说明、British Library 机构目录和官方绘图 CSV。该 CSV 的核心六年计数合计 **22,686,429**；说明页把它用于表示年度 host-host 关系数量。CSV 列名为 `# 200 OK`，因此必须与说明页一起解释；这个统计不是不同 host-year，也不能当作剩余 EED。

公开下载目录本次未给出可读取的主体文件列表，未下载约 19 GB 的图文件。执行机是否已持有、以及是否已处理其完整 target-year 投影，需要由现有库存和消费账本确定。UMN 目录确认有 1996—2000 链接列表，但本轮未取得底层 README 和逐行文件，不能赋予未经核实的年度或 host 规范化语义。[R3]

### 3.4 第一批如何判断

先在现有库存中定位一份尚未完成以下投影的**完整分片**。已完成相同 source/version/range/role 操作时直接复用其结果。没有原件时，动作仍是定位明确文件，不能产生“全量零产出”的结论。

保留三种角色：`captured_target`、`dated_authoritative_graph_entry`、`ordinary_reference`。对每条从独立原件得到的核心年度键，以当前 `B_y∪A_y` 求差；再用现有跨年成员索引区分：

| 年度成员类别 | 判断 | 对路线的作用 |
|---|---|---|
| 本年已有 | `(h,y)∈B∪A` | 不计新收益；仍可保留其原件与其他任务关联 |
| 仅其他年已有 | 本年缺失，但 h 已在其他核心年出现 | 若该年证据合格，可以补年；不得用其他年存在自动填年 |
| 核心六年均未出现 | h 不在核心 `B∪A` 的 hostname 并集中 | 新 hostname 的年度记录；另外报告全时期与可注册域覆盖 |

输出“角色 × 年份 × 成员类别”的 distinct host-year、正权重数量、条件上界、合格 EED、待审原因与完整范围。补年来自本次原件中的真实记录，不把既有基线改作线上批量查询种子。按 §XI，新增可注册域仍单独报告并用于发现优先级。

三个竞争解释及判据：

- **图谱证据分支未接通：**权威图分支有尚未结算的合格残差，且原先只作为普通外链处理。接通该来源规则与已有 settle。
- **年度/身份投影漏失：**原记录含本年、确切形式或未消费角色，但历史导入丢失。只修对应投影，再导出真实差集。
- **来源已覆盖：**完整分片各角色均无剩余正权重键。关闭该分片；代码提速不再作为扩大该分片收益的理由。

## 4. 成熟实现提供的是具体漏失机制

| 原始机制 | 本轮核读依据 | 在 Creeperman 中要检查的操作 |
|---|---|---|
| 种子列表只代表选择范围 | Huurdeman 等对荷兰 KB 2012 年的研究中，非种子页面约占 8%，却覆盖 85.8% 的已归档主机 [R4] | 已有原件是否只提取种子/首页，遗漏实际保存的非种子对象；该比例不外推到核心六年或本基线 |
| 网络分析会主动压缩身份与稀少边 | Archives Unleashed 官方示例使用去 `www`、`count > 5` [R5] | 核查历史导入配方；只在原件可恢复精确形式时修正，不能反向补造别名 |
| 内容去重影响年度图中的出现 | JISC 官方说明记录了未变化页面在下一年图中缺席的情况 [R1] | 缺年只能回到真实事件索引恢复，不按相邻年插值 |
| 查询日志不代表馆藏库存 | MementoMap 研究中，聚合器请求只触及 Arquivo 馆藏极小部分；其方法解决查询路由 [R6] | 让库存索引决定可扫描范围，让路由画像节省补证请求；两者不互相代替 |
| 抽样与首次出现会改变问题 | NYPW 2025 从 ZipNum 抽样并按首次归档年组织数据 [R7] | 保留逐年事件；first-seen 样本不能代表所有年度证据；其后期长尾抽样策略也不能倒推早期遗漏 |

ArchiveSpark 的元数据筛选、Heritrix 的前沿和处理器分离、pywb 的事件与复用正文分离，在[上一轮设计](TIME_EVIDENCE_AND_CRAWLER_REDESIGN_2026-11-29.md)已具体化。当前无需再把这些组件重新包装为新架构。新的工作是找出哪些输入事实在进入现有接口时丢失，并用实际原件测其影响。

## 5. 第二条具体路线：追索不同观测机制留下的原件

### 5.1 NLANR / IRCache：有数量依据，尚无当前原件

CAIDA 2000 年项目报告记载，从 2000-06-07—24 的 IRCache/Squid 日志得到 **586,784 个不同 hostname**。[R8] USITS 1999 的原始论文还保留了 `sj_sanitized-access_990718.gz` 等具体文件线索。[R9] 这些日志源于当年的代理访问，选择机制有别于链接爬虫，值得作为独立观测族追索。报告未给出上述数量的逐行字段提取和成功状态过滤，不能预先把它当作合格目标响应数。

本轮未定位到可公开读取的目标期原文件。因此下一动作是检查明确历史文件的公开保管副本；没有文件就不开发批量采集器、不记预计 EED。获得原件后先核：目标 URL 是否保持原 hostname、事件时间、该版本 Squid 状态/HTTP 状态、原始保管链。请求失败、缓存命中、向原站取得响应分别保留；代理的服务时间不能自动写成原站响应时间。Squid 官方当前格式说明可帮助建立字段问题，但历史代码含义必须匹配实际版本。[R10]

报告中的 586,784 不等于基线外，也不等于全部为合格网站证据。把同一组 host 的多天请求合并到 2000 年时，每 host 只计一次。匿名化后失去目标身份的日志不提供本任务需要的 exact-host 证据。

### 5.2 NTCIR：实验中的“未抓取”与实际保存事实不同

NII 官方 `README.data` §6 说明 `targetlist` 的文档实际抓取并保存过，实验只向参与者开放 `doclist` 的正文。其差集模拟检索系统尚未抓取的页面。[R11] 因而将来若已有合法取得的 targetlist，应按可信保管方记录核查，不宜统一降为普通外链后逐个向 IA 重做证明。

必须同时修正一个日期风险：`README.data` §8 将 `NW:DATE` 定义为 HTTP `Last-Modified`。原论文的一句描述称其为抓取时间，但 Figure 1 中该字段与 Last-Modified 相同、与 HTTP Date 不同。[R11、R12] 采用字段契约与样例相符的解释；真正采集年份另据原始头、采集范围和记录身份绑定。外部 reference/targetlist 是否全部在 2001 年完成，仍需核对其具体采集范围。

原论文给出 97,561 个 crawled sites、237,432 个站外已确认目标 sites；site、端口、别名和 exact hostname 需要映射，不能直接相加当 EED。[R12] 当前 NII 交付仍要求申请和协议，[R13] 本轮保持用户已暂停外联/申请的安排，仅修订源契约。

### 5.3 应退出主突破预期的常见对象

原作者对 TREC 的总结显示，VLC2 来自 1997 年 IA crawl；18,571,671 文档对应 117,101 servers。WT10g 是其子集，2000/2001 是评测年份；`.GOV` 是 2002 年、`.GOV2` 是 2004 年采集。[R14] 同源、实际年份和主机容量均不支持把这些名字当成新的核心期百万主机库。

Arquivo 官方也说明 2007 年以前内容主要来自 IA。[R15] 按具体 collection 的来源与未消费范围选择，不能因不同下载域名就假定独立供给。国家馆的小型选择性馆藏仍可作为补充，但须先核其 host-year 数量。

扩展年份依任务书 §II、§III 可单列参与官方审核；1996—2001 仍是工作重点，2014 年后极低优先级。扩展基线/百分比未确定时只报告独立分量，不以现代大库替换核心任务。

## 6. 这轮已实施的改动

### 图谱观察的无损传递

- `extract.py`：两个端点先规范化与校验，再产出双端点观察；`www` 与裸域分开。增加 `graph_role`、`graph_crawl_year`、`link_count_unit=linking_urls`。
- `sources.py`：观察再导入保留上述字段及原有关系两端、计数、定位。
- 不生成缺失 URL、目标响应时间或合格决定；原文件加行定位仍是审核依据。

### 来源组合容量

`parquet_difference.compare()` 保留逐源 `rows`，增加 `portfolio`：跨源去重的 exact host-year、同年基线命中、已裁决、未结算残差、共享残差、各源独占残差及其条件 EED 上界。共享键只在组合中计一次。新增 `source_inputs` 记录真实输入指纹，并核对读取期间未改变。

该实现复用已载入的 targets/hits/reviewed，不增加年度基线扫描。输出仍为 `qualified_new_eed=null`，不替代来源裁决。已有跨年成员索引上的“补年/新 hostname”分类是下一批分析要求，本次没有假称该附加分类已经自动实现。

例如，先用既有提取器处理已绑定原件，再将核心年、两个角色分别写入含 `hostname/year` 的 Parquet，可使用原有命令：

```bash
PYTHONPATH=src python -m creeperman.parquet_difference \
  --source JISC-source work/jisc-source-core.parquet \
  --source JISC-target work/jisc-target-core.parquet \
  --baseline-dir work/merge261121-3 \
  --reviewed work/cumulative/reviewed.jsonl \
  --model docs/competition/equivalent_english_domain_calculator/q2_tld_top_langs.json \
  --audit audit/baseline_summary.json
```

这些是执行机已有资产的相对路径示意，不表示本轮已取得这些生产文件。先复用现有库存；不要为了执行示意命令新造空白裁决台账。`source_inputs.path` 是本地复算信息，公开收据使用相对对象标识与摘要，不提交执行机绝对路径。

## 7. 下一轮只需要解决的决定性问题

| 顺序 | 输入与动作 | 必须得到的结果 | 结果怎样改变路线 |
|---|---|---|---|
| 1 | 执行机现有来源/消费账本，定位 JISC、UMN 或其他正式年度图及已有真实捕获索引 | 哪个版本、哪个角色、哪个年份尚未做过合格年度差集；有/无原件 | 只为真实未消费投影开任务；记录缺物料而不是宣称零容量 |
| 2 | 一个范围完整、来源已绑定的分片；本地元数据提取与组合差集 | 第 3.4 节交叉表、组合上界、共享/独占键、实际耗时/字节 | 上界小则限定为补充；残差较大才值得继续裁决和扩展 |
| 3 | 该分片基线外的原始图行/捕获记录 | 按已明确规则的逐项决定，未决原因、实际合格 EED | 测得证据转化；完整分片才能报告该范围产率 |
| 4 | 已知精确历史文件的公开记录 | IRCache 等独立族的真实原件或明确获取状态 | 有原件再核schema和差集；没有原件不把来源名称加入产能 |

这里没有要求重跑旧候选池、全量辅助年交集或已经关闭的完整 WebBase。PC Press/20 项已持有原件可以完成结算和自动裁决接合验证，但不以这些小批次代表规模战略。

### RSI 的改进目标

生产反馈分别回答：原件有没有取得；字段有没有正确恢复；来源规则是否能够裁决；合格记录是否已被基线覆盖；全部成本是多少。针对真缺陷修改解析器/来源规则接口，针对饱和更换具体资料分片，针对未知保留未决状态。

沿用 `source_frontier/source_pages → extract/temporal_index → 来源规则审核 → settle → competition_cycle`。已有 `review_export` 主要服务 replay；离线图谱走已存在的离线账本入口。自动来源裁决、RSI 程序任务接入 ResearchController 和生产 operator 版本绑定仍按上一轮设计推进。本轮没有把它们报告为已部署。

候选代码的固定正确性测试可以证明不再丢字段；只有执行机上的原件差集和结算才能证明竞赛收益。两类结果分别记录。

## 8. 来源与阅读范围

下列来源均为机构说明、原作者论文或项目文档。网页检索摘要只用于定位；结论采用实际打开内容。没有把受限语料视为已取得。

| 编号 | 原始来源 | 本轮实际核读与用途 |
|---|---|---|
| R1 | [British Library JISC Host Link Graph](https://britishlibrary.github.io/data.bl.uk/ukwa.ds.2/host-linkage/)，[配套统计 CSV](https://britishlibrary.github.io/data.bl.uk/ukwa.ds.2/host-linkage/distinct-host-host-links.csv) | 字段、示例、年度去重说明；CSV 实际读取。不是图主体差集 |
| R2 | [British Library 机构目录](https://bl.iro.bl.uk/entities/product/846f4886-6f5c-419a-800d-a1ee807e406d) | 数据祖源、范围、许可标记和下载入口；入口未返回本轮可用主体文件 |
| R3 | [UMN 数据目录，DOI 10.13020/D62684](https://experts.umn.edu/en/datasets/link-lists-for-websites-tracking-the-development-of-the-early-web/) | 仅目录描述；底层 README/文件未取得 |
| R4 | [Huurdeman et al., IJDL 2015](https://link.springer.com/article/10.1007/s00799-015-0153-3) | §4.1 实际抓取的非种子主机；§4.2 引用关系；研究年份为 2012 |
| R5 | [Archives Unleashed Link Analysis](https://aut.docs.archivesunleashed.org/docs/link-analysis) | 官方图分析示例及原始 URL 分支；不是本仓库生产流程的历史证据 |
| R6 | [MementoMap, 2019](https://arxiv.org/pdf/1905.12607) | §3、§5–6；库存画像与查询路由的区别 |
| R7 | [Longitudinal Sampling of URLs From the Wayback Machine, 2025](https://arxiv.org/html/2507.14752v1) | ZipNum、首次归档年及抽样限制；未下载数据作为竞赛候选 |
| R8 | [CAIDA, 2000 Q3 report](https://www-old.caida.org/funding/ngi1998/content/reports/quarterly_1000.xml) | Finding addresses and domain names 部分的 IRCache 目标主机量级；报告不是逐项日志 |
| R9 | [Bahn et al., USITS 1999](https://static.usenix.org/publications/library/proceedings/usits99/full_papers/bahn/bahn_html/) | §5 与参考文献的原日志时间及文件名；未取得其原文件 |
| R10 | [Squid LogFormat](https://wiki.squid-cache.org/Features/LogFormat) | 当前格式与事件角色；历史日志须匹配当时版本 |
| R11 | [NII README.data](https://research.nii.ac.jp/ntcir/permission/ntcir-4/readme-data.txt) | §§2–8：sitelist、aliaslist、targetlist、NW:DATE、NW:HTTPH |
| R12 | [Eguchi et al., NTCIR-3 overview](https://research.nii.ac.jp/ntcir/workshop/OnlineProceedings3/NTCIR3-OV-WEB-EguchiK.pdf) | §3.1、Figure 1、Tables 1–2；与官方字段契约交叉核查 |
| R13 | [NII 现行申请说明](https://www.nii.ac.jp/dsc/idr/en/ntcir/ntcir-web-docdata.html) | 研究用途、申请、协议、下载交付；未申请 |
| R14 | [Hawking & Craswell, 2004 author preprint](https://david-hawking.net/pubs/trecbook_for_website.pdf) | Tables 2–3 与 corpus 来源；评测年和抓取年分开 |
| R15 | [Arquivo 官方 FAQ](https://sobre.arquivo.pt/en/help/general-informations/) | 早期馆藏祖源；未据馆藏总量推测残余 |

## 9. 本轮交付状态

本轮完成规则/文献/源码核查、图谱观察字段修复、来源组合容量汇总、对应合成回归测试和源契约更新。执行 `PYTHONPATH=src python -m pytest -q tests/test_parquet_difference.py tests/test_graph_observations.py tests/test_v2.py`，13 项通过；范围覆盖跨源与跨年去重、累计裁决排除、输入变化检测、图关系往返和普通外链资格边界。测试与机器摘要见 [research_routes_20261129.json](../audit/research_routes_20261129.json)。本轮未生产新的年度证据，没有新增竞赛 EED，也没有正式提交。

当前判断因此具体收束为：**先用权威年度图与真实事件索引检验“证据类别或投影尚未兑现”的假说；并行只追索有明确历史文件线索的独立观测族。每次扩展都由跨源去重后的实际年度残差支持。**
