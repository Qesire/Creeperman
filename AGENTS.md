# Creeperman — 本地 Agent 执行约定

先读仓库内的 [正式任务材料入口](docs/competition/README.md)、[任务书](docs/competition/Internet_Digital_Ark_Project_1020_Update.docx) §IV、IV-A、XI—XIV、[更新日志](docs/competition/Update_Log.docx) 09-17/09-23，以及 [来源与规则解释](docs/SOURCES_AND_AUDIT.md)。这些原件已在 `b7c5306` 入库；不能因旧检出缺少文件而要求用户再次提供规则。[贡献者方法汇总](docs/competition/Contributor_Data_Source_and_Methods_Summary_20261003.md) 是已有获取方法与审计流程的记录，不覆盖现行任务约束。

最新路线核查见 [国际项目、剩余容量与下一批验算](docs/COMPETITION_BREAKTHROUGH_ROUTES_2026-11-29.md)。优先核对已有权威年度图/真实捕获原件的未消费角色与年份投影；JISC 观察再导入已修复关系字段丢失，来源登记表列明既有 `historical_graph` 审核入口。先做真实 B/A 差集；跨源容量采用新 `portfolio` 并集，不能相加逐源上界。NTCIR 的 `NW:DATE` 是 Last-Modified；IRCache 尚无已取得原件。该轮没有新增生产 EED，不将研究线索视为库存，也不重开已完成的相同资料操作。

当前设计见 [年份依据、自动爬虫与 RSI 程序改进](docs/TIME_EVIDENCE_AND_CRAWLER_REDESIGN_2026-11-29.md)。用户明确要求自动爬虫和校验承担生产内环，RSI 自动修正其实现；旧 v2 只优化操作排序。`temporal` 与 `temporal_index` 保留对象、时间角色、精度和原件定位；WebKB 原始 Date 不再被集合 1997 标签覆盖。RSIforme 新程序任务实际执行同一时间解释器，固定正确性后测成本；不能把它称为已部署的全自动线上校验。来源前沿、Temporal 执行器和 RSI `ResearchController` 已存在；下一项接合是 `review_export → 按来源规则自动裁决 → settle`、新程序任务接入现有研究控制器、已确认程序与生产 operator 版本绑定，不重建通用 runner。§IV 认可的逐项 CDX、同期权威目录/图谱、可信保管方年度记录可直接构成证据；已有合格资料无需再以 IA 查询或正文回放作为必经门槛。

当前总控入口为 [竞赛 RSI 循环](docs/COMPETITION_RSI_LOOP_2026-11-29.md)。先读该文档：RSI 的目标是在实际成本预算内提高全局去重后的合格新增 EED。使用 `competition_cycle` 绑定真实任务、选择已声明操作、比较并采用策略；不得把候选数、网页数或重放收益记为生产贡献。1% 是里程碑，默认不停止发现。

2026-11-29 已收到首批 1,960 个 PC Press HTML 的执行报告，本批 0 新增 EED。先读 [结算复核与交接](docs/PCPRESS_BATCH1_REVIEW_2026-11-29.md)：对齐完整映射与已处理源页范围，优先审核已在本地的目标原件；普通外链仍是候选。`discovery` 单独得到零奖励不表示已接入完整审核反馈，后续审核通过显式历史父动作与真实产物绑定。不要以重复 CDX 探针代替已有原件审核，也不要把公共空结果解释成必须进入受限存储接口。

当前实现与实际原件执行见 [媒体读取与反馈接合](docs/MEDIA_AND_FEEDBACK_IMPLEMENTATION_2026-11-28.md)。PC Press 的两个 INDEX.LIS 和两个 HTML 已真实读取，尚未对本轮线索做基线差集或年度裁决；不要把所选成员处理完成当作整盘已完成。2026-11-27 的历史交接见 [档案工程实测](docs/ARCHIVE_ENGINEERING_2026-11-27.md)。处理下一批来源时，用同年冻结基线和执行机持有的最新累计 155 项裁决台账查重。

先读 docs/SOURCE_DISCOVERY_CRAWLER_WORKFLOW.md（当前自主资料发现爬虫执行入口，覆盖旧外联优先级）、docs/ACQUISITION_PRIORITY_2026-11-25.md（历史资料线索）、docs/STRATEGY_AFTER_INTERSECTION_2026-11-25.md（最新实测后的执行优先级，覆盖旧手册的调度顺序）、docs/HANDOFF_LOCAL_AGENT.md、docs/PROBLEM_DEFINITION.md、docs/LITERATURE_AND_DISCOVERY_OPERATORS.md、config/source_registry.json，再查看最新实现和 CI。优先直接执行已有流水线，不重做调研和架构。

## 目标

使用真实竞赛任务包，取得可复核的基线外 1996—2001 exact hostname-year。当前参考基线 EED 为 76,430,446.4446，参考最低新增为 764,304.4645；以实际适用基线和官方规则为准。已完成首轮 census 与全量辅助年交集。首要任务是恢复来源原件、逐项出处和独立历史证据供应，不重跑旧池/交集，不先扩容。用户已明确暂缓邮件与数据申请；当前优先运行有界资料发现前沿和公开目录爬虫，取得真实原件后使用现有证据流水线。

## 执行顺序

1. 先核读 docs/competition/ 的正式文档与 manifest，再定位执行机持有的候选池和既有资产；不要求用户重述已提供规则或路径。校验任务包身份，确认 IA/WebBase/同源图谱实际处理范围，不重复下载已经消费的材料。§IV 允许复用已保留的逐项逐年证据，不重复从头取证。
2. 安装依赖并执行测试；用 scripts/preflight_local.py 绑定本地资料和来源。原始资料用 extract 或 discovery-job 解析；多源统一 census。
3. 根据实际候选规模、带年代线索的剩余容量、来源独占贡献及费用决定下一步。将真实 report.json 和来源处理清单保存在本地 work。
4. 先核对最新策略中逐目标年与完整分页的 §XIII 要求、已中止试验的状态及实际授权。v0.2 的有界查询不等于完备年度验证；未经新窗口确认不自动续跑。需要在线补证时按适用范围使用 Worker 和现有结果账本。可用多个计算节点；每个 provider 只有一个活跃采集预算所有者。不得以轮换出口、凭证或 User-Agent 规避限流。
5. 保存实际捕获时间、original、证据与来源定位。通过 export-observations、signatures 回流新线索，只有明确未消费材料才进入新任务。人工/Agent 依据实际规则裁决，settle 仅核算已明确裁决记录。
   v2 操作必须先由 `competition_cycle next` 预留，再执行并 `finish`；发现与审核分别结算成本。完整批次可运行 `competition_cycle improve`，保留 incumbent、候选、确认和采用依据；新策略只影响未来选择。旧 v1 epoch 不改写成 v2。
6. 依据现行任务书制作正式提交包；核心与扩展年份分开，独立核对官方 EED、资格和证据。未经用户明确要求不正式提交竞赛。

## 约束

- 同年 exact hostname 去重；保留 www 与裸域、子域区别。禁止 Common Crawl 语料进入候选，禁止从基线根域猜测子域。
- 不得倒填年份或自动补 www。返回记录必须绑定确切 hostname、目标年、证据条款与可复核定位；查询参数、HTTP 200 或摘要相同本身不够。满足 §IV 的逐项 CDX/索引记录不必统一追加 HTML 回放。权威同期目录/图谱与普通外链分开；较晚保存的历史原件按可核实版次判年，不按保存年一律降为线索。
- DNS/注册/邮件及普通文本引用不能独立证明网站年度。WHOIS 条款的前后冲突已记录在 docs/SOURCES_AND_AUDIT.md；保留注册线索并沿用该文档的网站证据解释，不宣称冲突已有组织者裁决。
- 空结果、超时、限流、截断和部分范围分别处理，不作永久全局否定；每轮有明确请求数上限。旧负结果不无限重试。
- 不修改任务包原件，不提交原始语料、候选池、证据、凭据和本地绝对路径到公共仓库。work/ 为本地数据区。
- 准确报告已执行、成功、失败、未执行的命令及真实产物；样例数字与实际竞赛结果分开。
- 竞赛操作数据库绑定 `recorded` 或 `synthetic_fixture`，不得共用；更换 campaign 或 epoch 不改变这一隔离。共享策略内核变动须在两仓同步并运行跨仓行为测试。
