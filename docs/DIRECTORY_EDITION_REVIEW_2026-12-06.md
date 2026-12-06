# 2026-12-06：目录版次重审与 Bookshelf 漏提取修复

后续已收到用户的五项完整保留结果并实际处理：Luckman 标准审核 5,480 个 1996 来源键，独立恢复附录另增加 2 个源内主机；Healthcare/Kids 的实际纠错和完整结果见[保留结果处理](RETAINED_RESULTS_PROCESSING_2026-12-06.md)。下文的“未提供生产 parser”描述的是收到该结果包之前的执行范围。

本轮完成了三项可执行工作：核对 Que、Luckman 和 Bookshelf 的具体原件结构；把经明确裁决的目录版次接到已保留 parser 的年度重审；补齐 Bookshelf 实际使用的 WinHelp/MediaView 正文解析。没有重置来源数据库，没有下载整张 ISO，没有把引用数改成新增网站数。

当前会话仍只修改仓库，由用户部署；本机生产关闭。生产状态来自用户报告，没有访问 Azure/AWS 状态库、此次 5 项任务的完成收据和 parser，或现行完整 B/A。因此尚未执行这些生产任务的重审、基线差集或新 EED 结算。已有累计 **490 host-year / 317.1713 EED** 保持不变。

## 1. 这次停在哪个环节

用户报告：5 个历史目录来源产生 **27,292 条观察**，全部是未定年引用；26 个 pending 文件候选中，这 5 个已经处理，另外 21 个因目标时期覆盖未知而暂停。21 个包括 8 CDX、8 WARC、3 ISO、1 PDF 和 1 CSV。这里的 pending 是发现候选状态，不等于 26 个尚待消费者领取的新原件。

`observed_year=null` 对这些解析记录本身并非错误。HTML/PDF/Help 解析器记录的是原文中的引用；它不能因载体标题或文件时间带着 1996 就给所有目标网站写入年份。正式任务 §IV 及 09-23 更新允许有可靠日期、可追溯的权威目录作为网站证据，因此已核实的目录条目应通过独立来源规则取得年度资格，原解析记录保持不变。

后续数量依次是：**引用行 → 明确目录规则覆盖的条目 → 同年 exact hostname 去重 → 扣除完整 B 和最新累计 A → 净 EED**。目录文件数、参考链接数、具有版次标签的成员数均不能代替最后的差集。来源原件已被 IA 保存，也不能证明每个所列网站有相同年度的 Wayback 捕获或已进入基线。

21 个未知覆盖对象仍需要对象本身的来源范围依据。只因消费者空闲就放行 CDX/WARC/ISO，会再次消耗下载和存储，不能修复目录年度裁决的缺口。

## 2. 原件核查得到的区别

| 来源 | 本轮直接核到的事实 | 当前处理 |
|---|---|---|
| Que’s Mega Web Directory | `/HTML/6500B_W.HTM` 中用户指出的链接确是有标题及描述的目录条目；`CONTENTS.HTM` 是分类入口，`/HTML` 列出 73 个 HTML 成员。README 标有 1995 年版权，抽到的目录文件记录时间也是 1995 年，而 IA 馆目标为 1996。 | 条目关系已确认，具体 1996 版次关系仍待解决。没有安装覆盖全盘的 1996 规则，也不据版权/载体时间自动改判网站年份。 |
| Luckman WWW Yellow Pages | README 为 **v1.2，1996-09-23 更新**。三个不同子目录的评测首页均有站点标题、评测文字、印刷网址和同目标 URI；重复 URI 可归并。分类主菜单仅跳盘内 PDF；根 `/LUCKMAN.PDF` 另有 13 个外部搜索入口。 | 提供只覆盖 `PUBFILES` 评测首页的明确 1996 版次 spec。根页面、分类菜单和支持链接不在该范围。实际年度键仍须绑定生产原件身份及保留 parser 后重审、去重和扣除 B/A。 |
| Microsoft Bookshelf | 实际目录标题为 **1996–97**；正文在 `/MEDIA/MSPID.M14;1`，具有 WinHelp/MediaView 签名。`.MDB` 没有 Jet Access 签名。 | 已恢复选定正文流的 3,552 条引用、2,524 个 exact hostname。没有把 1996–97 自动展开成两个年度，也没有把这些新恢复线索写入生产完成记录。 |
| Healthcare | 馆目转录的前言有“多数条目截至 1996 年 5 月”的说明；同一转录也带有明显拼写错误。本轮实际 PDF 范围读取未完成。 | 没有安装年度规则，没有将 `www.yahoo.eom` 自动改为另一个主机。新诊断可直接展示保留结果中的页码、原文字串、上下文及 URI；下一次核对针对具体条目。 |
| Kids and Parents | IA 提供的是 `InternetDirectory.iso`，馆目标为 1997。 | 本轮未检查原件版次，不把这 1,914 条引用自动定年。 |

Luckman README 的范围为偏移 **1,478,656**、长度 **7,907 B**，SHA-256 为 `b5739317b2ecd13772a1b0223fa79c3ec9114252c57fe207d88fed9c9364358c`。三个评测样本分别来自 `PUBFILES/0000/000001.PDF`、`0200/020003.PDF` 和 `0400/040003.PDF`。本轮没有重新枚举全部 7,975 个 PDF；这个全盘数量仍按用户已完成的清点记录。

Que 的有界书目补查另找到 [1996 年图书扫描记录](https://archive.org/metadata/quesmegawebdirec0000rosi)，ISBN **0789705788**、Que Corp.、1048 页，并记载随附 PC/Mac CD-ROM；Assumption University 原始馆藏索引的 BibId **55560** 也登记了 Simply Interactive 的同名 1996 CD-ROM。这些支持 1996 版图书及附盘存在，1995 软件版权不排除 1996 发行。它们仍没有与当前 ISO 对应的盘标、ISBN、成员清单或摘要，故未据同名书目给整盘定年；受限图书正文未读取。

可公开的来源身份、范围、数量和判断保存在[事实记录](../audit/historical_directory_followup_20261206.json)。逐条解析内容及完整范围收据留在私有结果包，不提交到公共 Git。

## 3. 可直接使用的目录规则编译与指定任务重审

新增 `source_directory_rules` 从**已完成并确认的任务**读取完整保留 parser，绑定真实输入 SHA-256、来源 URL、ISO namespace、成员路径/页码和具体条目。只读该 parser 一遍，同时计算其摘要和计数；不读取原件，不访问源站，不改发现库或任务状态。

版本依据由显式 spec 提供，工具不会从标题自动推断历史判断。来源绑定支持生产完成记录的 SHA-256，或已核验的来源大小及发布者摘要。Luckman spec 已在 [config/source_review_specs/luckman_v1_2_1996.json](../config/source_review_specs/luckman_v1_2_1996.json)：它绑定确切 ISO URL、628,613,120 B 和声明 SHA1，随后由完成任务连接到该次已核验的 SHA-256。

### 3.1 取得原任务 ID

在保存该任务的节点读取已有状态。默认仅查清单与记录，不扫描全部 parser：

```sh
python -m creeperman.source_review_status \
  --worker-state EXISTING_SOURCE_WORKER_STATE \
  --config EXISTING_NODE_JSON
```

也可使用 `--queue-state EXISTING_SOURCE_HUB_STATE --include-settled`。对报告中的 exact source URL 找到原 Luckman job ID，继续使用该任务；不要删除数据库、重置消费者或重新入队已完成镜像。

### 3.2 从保留结果生成完整配置副本

```sh
python -m creeperman.source_directory_rules \
  --worker-state EXISTING_SOURCE_WORKER_STATE \
  --job ACTUAL_LUCKMAN_JOB_ID \
  --spec config/source_review_specs/luckman_v1_2_1996.json \
  --config EXISTING_NODE_JSON \
  --out NEW_NODE_JSON
```

`NEW_NODE_JSON` 放在原配置同目录，使相对资产路径保持原含义。输出包括原有配置和新增规则；stdout 报告结构上可覆盖的条目、成员、主机以及排除原因，这些数量尚未扣除 B/A。原件身份或实际成员 namespace 不匹配时应定位差异，不应把绑定删掉后放行。

没有 `--config` 时，`--out` 保存 `{rule, counts, binding, ...}` 供审阅；这不是可直接作为节点配置使用的文件。相同 ID、相同内容可重复安装，相同 ID 的不同规则不会覆盖旧裁决。

整成员已明确审核时，spec 必须写 `reviewed_all_selected_entries: true`，编译器输出**实际出现且符合结构的精确 member_paths**，不附加冗余逐条 selector。混有广告、出版社或其他用途链接的成员使用 `entry_selectors`，把 locator、position、hostname 和原始引用同时绑住。

独立 PDF 使用新增的 `dated_pdf_directory`：明确 page_numbers，并提供 exact selectors；若审核者明确认可选定页中所有条目，必须显式写上述 true flag，编译器仍会输出具体 selectors。缺少两种选择之一时拒绝生成规则。它接受可定位、可核实的印刷 `www` 地址，不凭空添加协议、补 `www` 或纠正拼写。

### 3.3 重审与结算

把生成的同一公共规则合入来源 Worker、Hub 和结算节点实际配置后，保持原任务及状态目录：

```sh
python -m creeperman.source_worker \
  --hub EXISTING_SOURCE_HTTPS_URL \
  --worker-id EXISTING_WORKER_ID \
  --state EXISTING_SOURCE_WORKER_STATE \
  --token-file EXISTING_SOURCE_TOKEN_FILE \
  --review-config NEW_NODE_JSON \
  --rereview-only --job ACTUAL_LUCKMAN_JOB_ID
```

`--job` 可重复，未选中的任务不读取 parser、不排程重审或提交。只审核已保存 parser，原件释放后也可运行；旧 complete、原 parser、原审核版本及历史奖励不改写。中央结算继续复用完整 B、最新累计 A 和既有 authority。结算服务已运行时使用该所有者；停机维护时可用既有 `source_settlement --config ... --once`，不另开并行所有者。

验收看指定 job 的新审核版本、具备年度资格的唯一键、实际 B/A 差集及结算收据。不能把编译器的结构计数或解析器行数写成新 EED。若旧状态被重置且原完成提交链也已丢失，不能靠重下同一文件伪造恢复；需要定位原保留结果及收据。此次没有新增自动导入失落生产账本的功能。

## 4. Bookshelf 解析接合与实际恢复

新增 `winhelp` 后统一注册 25 个来源格式，并识别 `.hlp/.m13/.m14/.mvb` 成员；独立来源、ISO、TAR 和 ZIP 共用同一适配器。ISO 和未压缩成员按 extent 直接读取；压缩 TAR/ZIP 仅临时暂存需要随机读取的成员，用毕删除。现有解析 extra 继续使用已有依赖，Help 解析本身为纯 Python。

实际支持 WinHelp/MediaView 的容器目录、topic 链、LZ77 和经典短语压缩。按显示格式命令拼回文字，避免字体或热点边界把 `.com` 截成 `.co`；HC30 跨块位置按物理/逻辑地址转换。宏文本不作为显示网址。Hall 短语压缩和未知显示命令会明确记录不支持，不能把所有 `.MDB` 或任意二进制声明为已支持。

解析保留原镜像身份、成员范围、内部流、topic/record 定位、压缩块范围及文字位置。坏成员继续留下具体失败记录；前缀中已提取的线索保留，但有后续失败的成员不再计入“完整解析成功”。ISO 的遍历完成与成员解析成功分别报告。

本轮对 **99,004,416 B** 的 Bookshelf ISO 只读取 **3,670,016 B**，12 次范围请求尝试含一次重定向；另有一次 IA metadata 请求。完整遍历选定 M14 的 `|TOPIC`：

| 指标 | 实际结果 |
|---|---:|
| 所选 M14 成员 | 17,221,619 B |
| TOPIC 正文流 | 3,160,368 B |
| Topic headers / records | 4,683 / 26,406 |
| 引用记录 / exact hostname | 3,552 / 2,524 |
| 明确 Access 栏位引用 / exact hostname | 3,415 / 2,476 |
| 网站年度裁决、B/A 差集、生产新增 EED | 未执行 |

修复显示文字后曾完全使用已有范围缓存重跑，计数及 exact-host 集合一致，新请求和字节均为 0。随后增加的两种宏长度布局兼容以既得实际字节和两个合成分支验证，没有重新获取原件。没有验证整盘摘要，也没有声称读取了整张盘。

新增 `media_help` 可在确有尚未处理的 Help 成员时按精确成员恢复；本次恢复结果已经提供，**不要再运行同一读取来制造新任务**。命令支持 `--local` 或已知 URL/size、重复 `--member`、已有 `--cache` 及可选本地年度基线。范围结果是带证据的未定年引用，不能直接替换现有 Hub complete。

## 5. 效率、回收及验证边界

本轮三张 ISO 的范围读取合计 **5,111,808 B**：Que 327,680 B、Luckman 1,114,112 B、Bookshelf 3,670,016 B。Healthcare 请求中断，没有完整收据，成本未知，未并入这个已知合计。

原件范围缓存和临时解码成员已经释放 **5,402,714 B**；被替代的解析/诊断副本释放 **3,561,421 B**。这是本地文件长度合计，包含缓存数据库结构，不能与 HTTP payload 混为一项，也不能当成 Azure/AWS 磁盘回收量。保留结构化解析、成员定位、来源摘要和完成/范围/释放收据。

工程规模测试使用 7,975 个真实生成的合成 PDF 成员，完成解析、HTTP complete、保留结果重审、HTTP review 和中央结算。已有另一个同规模公共规则时，完整 complete 控制体 **314,232 B**，加入本次规则后的 review 控制体 **613,958 B**，均低于 1,048,576 B；重复 complete/review 不重复记账、source job 始终只有一项。这个计量属于工程 fixture，并非生产策略体积。此次没有增加大消息协议、额外 receipt 表或放大控制帧上限。

目录成员及 selector 集合每次审核准备一次，逐条检查使用集合查找；规则编译只读保留 parser 一次。状态诊断的 PDF 例子有固定输出上限，完整数量不受抽样影响。新增 `--sample-hostname` / `--sample-locator` 可定位 `www.yahoo.eom` 等目标；两个筛选按 OR 合并，不改变完整统计、解析摘要或原始文字。

完整测试和跨平台 CI 身份见[工程验证](../audit/engineering/directory_review_validation_20261206.json)。工程闭环证明实现接通，不代表生产结果已经重审或有新增净 EED。

运行实现为 [`4cce57d`](https://github.com/Qesire/Creeperman/commit/4cce57d848748ea450d34a4446fbfff8cbd9de67)。[远端 CI 第 83 轮](https://github.com/Qesire/Creeperman/actions/runs/47552719498) 全部通过：Linux **2,085 passed / 20 skipped**，原生 Windows **2,093 passed / 12 skipped**，Windows 光盘接入另 **18 passed**，Temporal **5 passed**。本地首轮完整套件为 2,093 passed / 1 个旧拒绝分类断言失败 / 19 skipped；将合成 `.MVB` 的预期更新为已识别格式但内容不可读后，该测试文件 22 passed，运行代码未变。最终 CI 验证的是已修正测试后的代码树。之后仅补充本文和审计结果，未再改运行实现。
