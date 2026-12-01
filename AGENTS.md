# Creeperman — 本地 Agent 执行约定

先读 [当前证据、累计结果与来源决策总表](docs/CURRENT_EVIDENCE_AND_DECISIONS.md)，再读 [正式任务材料入口](docs/competition/README.md)、任务书 §IV、IV-A、XI—XIV、更新日志 09-17/09-23 与 [来源和规则解释](docs/SOURCES_AND_AUDIT.md)。正式原件已在仓库，既有采集与结算收据也是有效执行证据；当前会话没有挂载大文件只限制独立复算，不把已经完成的工作退回未知。

**当前优先级以总表为准，覆盖旧日期文档的调度建议。**六来源 89,165,782 host、完整辅助年交集、LAW WebBase 全节点、两批 DMOZ、目录及 PC Press 1,960 HTML 均已有实际结果。截至 2026-12-01，累计 490 host-year / 317.1713 EED，含两批 DMOZ 的 111 项 / 68.9130 EED。已验证的 IE、LoC、PANDORA 和 PC User 等路径及续查范围见[逐批结算](docs/ARCHIVE_RESULTS_2026-12-01.md)。LAW WebBase 全节点直接年度路线、已处理 DMOZ 字节和 CRAN/FreeBSD 三版本按具体范围关闭。不要再把这些对象当作未做过的试验；PC Press 的 2 HTML 记录是早期子集，不是当前进度。

已有 WebKB、Linux Gazette 和 DMOZ 成功证明原生日期及权威目录可以直接审核。原件恢复、字段传递、年度差集、来源裁决和全局净贡献是生产内环。JISC 图关系字段修复不等于新EED；未绑定具体未消费原件的 JISC/UMN/IRCache/NTCIR 不升级成首要生产任务。已有小量残差直接回收，规模地位按已知上界判定。

当前接口：`review-export --include all --store ...` 可导出回放、已有CDX和离线原件；`temporal-observations` 复用已有索引并携带manifest绑定；`settle --reviewed ...` 必须读取最新累计 A，输出本批 `Q \ (B ∪ A)` 和累计进度。新settle目录仍是本批delta，不能仅因report带累计数字就用作初次 `import-settlement --prior` 的完整A快照。§IV 认可的逐项CDX/权威目录/图谱不统一追加回放；普通引用仍只提供线索。

`annual-cdx` 已有逐目标年完整分页、断点、预算和原始响应账本。旧 `lookup` 是有界探针，保留 resume key 不等于完成全量年度查询。不能再因旧探针的局限重建分页器。使用同一provider状态库和已有缓存，不重开已中止线上窗口。

生产总控仍为 [竞赛 RSI 循环](docs/COMPETITION_RSI_LOOP_2026-11-29.md)，技术说明见 [时间证据与程序改进](docs/TIME_EVIDENCE_AND_CRAWLER_REDESIGN_2026-11-29.md)。来源前沿、Temporal执行器、`competition_cycle` 与 RSI `ResearchController` 均已存在。新程序任务接入研究控制器、程序版本自动生产采用和覆盖全部来源的自动资格判断仍有未接合部分，不能以重新设计runner代替具体修复。

## 目标

使用真实竞赛任务包，取得可复核的基线外 1996—2001 exact hostname-year。当前参考基线 EED 为 76,430,446.4446，参考最低新增为 764,304.4645；以实际适用基线和官方规则为准。已完成首轮 census 与全量辅助年交集。首要任务是恢复来源原件、逐项出处和独立历史证据供应，不重跑旧池/交集，不先扩容。用户已明确暂缓邮件与数据申请；当前优先复用已取得原件与真实处理记录，修复和完成已有证据流水线；新获取只进入具体、尚未消费的来源范围。

## 执行顺序

1. 先核读 docs/competition/ 的正式文档与 manifest，再定位执行机持有的候选池和既有资产；不要求用户重述已提供规则或路径。校验任务包身份，确认 IA/WebBase/同源图谱实际处理范围，不重复下载已经消费的材料。§IV 允许复用已保留的逐项逐年证据，不重复从头取证。
2. 安装依赖并执行测试；用 scripts/preflight_local.py 绑定本地资料和来源。原始资料用 extract 或 discovery-job 解析；多源统一 census。
3. 根据实际候选规模、带年代线索的剩余容量、来源独占贡献及费用决定下一步。将真实 report.json 和来源处理清单保存在本地 work。
4. 先核对最新策略中逐目标年与完整分页的 §XIII 要求、已中止试验的状态及实际授权。旧 lookup 的有界查询不等于完备年度验证；完整年度验证复用已有 annual-cdx；未经新窗口确认不自动续跑。需要在线补证时按适用范围使用 Worker 和现有结果账本。可用多个计算节点；每个 provider 只有一个活跃采集预算所有者。不得以轮换出口、凭证或 User-Agent 规避限流。
5. 保存实际捕获时间、original、证据与来源定位。通过 export-observations、signatures 回流新线索，只有明确未消费材料才进入新任务。人工/Agent 依据实际规则裁决，settle 读取最新累计已审核账本，仅核算已明确裁决且在 B/A 之外的本批记录。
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
