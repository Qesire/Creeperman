# 附录一　取样方法、复现实验和证据边界

[回到技术报告](architecture-review.md)。12 月 30 日时间均为北京时间。全部生产读取只返回匿名汇总。没有下载私有主机清单、搜索原件或正式账本，没有向来源发送新请求。生产时钟持续前行，以下各组以自己的取样点为准。

## A　同一段 HTML，改变一个条件

对开发提交 `508553e` 结构 10 和主控 `dadf31e9c98e` 结构 9，分别在独立进程运行如下片段。源码环境用 `PYTHONPATH=src`，主控读取在役模块。输入全部为合成字符串，不在生产库登记。`pretest` 对选择结果执行实际原生解析与位置核验。到该步仍未扣 B/A，未派发、写账或对外导出。

```python
from creeperman.d140 import directory_found as orig, directory_pattern as p
u='https://publisher.example.org/issue.html'
m='<meta name="publisher" content="Beacon Society">'
l='<li>Website: <a href="https://alpha.example.com/">Alpha</a></li>'
b=m+'<title>1999 edition - Beacon Magazine</title>'
d=m+'<title>1999 edition - Beacon Web Directory</title>'
s=m+'<title>Beacon Web Directory</title><h1>Old Links</h1><p>Last updated: January 5, 1999</p><li><a href="https://beta.example.com">Beta</a></li><h1>New Links</h1>'
t=s+'<p>Last updated: January 5, 2000</p>'
def examine(p):
 parser=orig.Rules()
 orig.authorize(parser)
 for k,z in [('h2',b+'<h2>Links</h2>'+l), ('h3',b+'<h3>Links</h3>'+l), ('bold',d+l.replace('Alpha','<b>Alpha</b>')),('small',d+l.replace('Alpha','<small>Alpha</small>')),('plain',d+'<li>Website: https://alpha.example.com/</li>'),('h1a',s+l),('h2a',s.replace('h1','h2')+l),('h1b',t+l),('h2b',t.replace('h1','h2')+l)]:
  raw=z.encode()
  rule,entries=p.derive(u,raw)
  ok=p.qualified_entries(u,raw)
  native=orig.pretest(u,raw,rule,parser)
  print(p.VERSION,k,len(entries),len(ok),[str(e['year'])+e['selector']['hostname'][:1] for e in native])
examine(p)
```

用 a、b 表示样例的 alpha 与 beta 两个精确主机。下表列出原生复验结果。各例的 `derive` 数、`qualified_entries` 数、原生复验数一致。

| 例 | 在役结构 9 | 开发结构 10 | 对输入语义的判断 |
|---|---|---|---|
| h2 | 空 | 空 | 整期明确 1999，Links 无异年声明，a 应能继承 |
| h3 | 空 | a 1999 | 与 h2 提供同样证据，两个版本对它的支持不同 |
| bold | a 1999 | a 1999 | 网站有明确出处和版次 |
| small | 空 | 空 | 只改字号不应消除当期网址 |
| plain | 空 | 空 | 同一条地址印在正文，无超链接仍有网站用途 |
| h1a | b 和 a 都取 1999 | 同左 | 第一节的 Last updated 不能独自覆盖第二节 |
| h2a | 仅 b 1999 | 同左 | 缺少 a 的年份并不影响 b |
| h1b | 空 | 空 | 两个并列章节日期有各自作用域 |
| h2b | b 1999，a 2000 | 同左 | 正确分开两个章节 |

两种误差的发生处不同。`directory_pattern.py` 931–967 进入单个 h2 分支后可能失去整刊日期，857–916 要求特定锚点和排版，710–712、791–852 处理 h1 时又可能把局部更新升为页级。以上复现表明开发版的部分放宽没有解除日期对标签的依赖。无法据此断言已发生任何具体错账。

其他单变量对照如下。

- 同一份带发布方、1999 年版次和一个网站的原件，用 `/guide/1999/index.html`、`/members/1999/index.html`、`/index.html` 与 `/directory-1999/index.html#chapter` 作为来源地址。开发版入口分别得 11、0、0、0 分，原件资格均能识别一项。原有访问禁令和 URL 安全检查仍然有效。这里测的是能否由地址猜出内容。
- 输入 `www.real.org/archive/www.another.org 1999 index.html foo.pdf`。观察索引会列出路径中的域名字样和两个文件名。完整带协议 URL 的路径则有不同表现。这些位置是待解释的字节，不能拿原始计数当有效主机总量。
- 目录 `_edition_year` 对“1999 年第4期”与“1999 年第四期”的样例结果为 1、0。历史索引把 fixture 中的 Jan 换成 January、JAN、jan、Jan. 或 Jan 1999，原先一个入口变零。见 [历史索引用例](../../../tests/test_d140_historical_indexes.py)。

## B　生产卡片和已付原件

**筛选账。** 12:23:55 读取 `candidates.sqlite.screening`，按结果位置在 `outcomes` 中的原因计数。2,961 份检索回执，筛选器 publisher-fair-v9，共 23,776 个位置。包括存量重筛，各档是记录的决定，不能当成独立发布者数。

| 决定 | 位置数 | 决定 | 位置数 |
|---|---:|---|---:|
| 无目录信号 | 8,452 | 已索引 | 6,464 |
| 目标年外信号 | 3,408 | 仅卡片年份等弱线索 | 1,672 |
| 无日期信号 | 1,305 | 旧发布域 | 1,128 |
| 非公开文档判断 | 1,071 | 不支持格式 | 133 |
| 交互路径 | 69 | 其他原因 | 74 |

**原件账。** 12:20:38 将 `original_mentions` 与 `prospects` 按 URL 相连，共 360 条。1,009 个 no_rule 中有 346 条带索引，含低分 72 条。19 个 covered 中有 14 条带索引。既有 26 个 admitted 没有这份新索引。缺新索引不意味着历史原件丢失。

- 逐一使用 `directory_replay.verified_page` 复核 346 份 no_rule 原件，比较申请号、URL、长度和正文摘要。全部吻合。331 份同时有 address 或 printed 样式的名字与 1996–2001 的数字，8 份只有前者，5 份只有后者，2 份都没有。这里只限这两类网址形态，数字可能来自路径或无关事件。
- 对其中 336 份出现目标年数字的原件，按候选时间升序，在规定时长内两版都完成了前 85 份的 `derive`。两版均有 84 份无规则。剩余一份线上版缺出版资格依据，开发版有 10 个条目通过来源层判断。仍有 251 份未作这次双版对照。样本非随机，未做这 10 条的最终权重或外发资格判断。
- 另一组较早的 291 份原件和 89 个候选见[发现记录](discovery.md)。这两组的取样时间和条件不同，存在交叠可能。不能合并计算改动收益。

## C　期刊从同一原件的不同表示到首次筛选

**离线复现。** 三行同页馆目，首尾正常，中间行有 `date=1999`。不提供 year 时可进，改为 null 或空串即丢。加入“1998 in review”标题会触发年份警示。format 为空只影响本行，collection 为数值或含不可哈希的对象则可能在旧 expand 触发整页 TypeError。将搜索日期和同项元数据设成 `1999` 与 `1999-06-08`，或者 `1999-06` 与完整日，交换顺序仍会返回无匹配。不同精度并不天然矛盾。

新期刊读取器可将“网址：alpha.org”识为网站栏。句末加句号，改成“公司网址：alpha.org”，或用空格代替冒号，会变为裸名。“Website: alpha.org beta.org”只确认第一项。纯 `alpha.org` 没有网站语义时保留为主机线索是合理的。旧地址带明确停用说明时，单看协议或 www 也可能误收。此处只验证提取与 `reference`，没有证明正式错账。

加载 `annual_queue.DDL` 的内存库，对同一键先后写入 A、B 两批。复用 `printed_sites.submit` 的原查询，首批为裸名或邮箱时均返回空。首批为明确网址时只返回 A。若 B 含另一条新网址，它仍可能以另一个键被选中。因此下方实物核查专门排除这种情况。

**生产证据。** 12:22:26 年度库有 170,721 个首见主机年，其中明确网址 25,434、裸名 119,641、邮箱域 21,308、OCR 分隔修复 4,338。按批次和审版聚合有 38,261 组，含至少一个明确首见网址的 9,048 组，另外 29,213 组无法由本表引入。版次日志当时记录 submitted 7,968 组、covered_or_unproven 244 组。日志组数和实际首账批数不可互换。

第一组按批次摘要排序，对 29,213 组中前 512 个设置读取上限，39 秒预算内实际复验 241 个处理包。63 个含网址，其中 7 批能与更早批次的首见网址配对，去重后 8 键全部在 A。说明筛选会漏掉批次，不一定损失新增。这也说明不能只查看一批普通样本就断定影响为零。

第二组定向检查。首轮对非网址首见按批次排序取 8,000 行，发现 5 个后续有网址而账内未见的键。扩展核查按以下方式重算，结果不与首轮相加。

1. 从 `state/annual/followup.sqlite` 的 `issue_points` 取全部 145,287 条非网址首见。以批次、审版分组，保留 `max(role='literal_web_address')=0` 的组及其处理时间。
2. 用相同 hostname 和 year 连接 `targets` 的 explicit=1 项，按目标 id 读取 `origins.literal=1`。必须来自另一个批次、落在上一步未入选组中，且处理时刻不早于首见。这里的显式引用仍可能是其他年份展开的查询。
3. 主控 12:29:44 开始，12:30:18 结束。读取时 A 采用单个只读事务，`discovery_seen` 为 29,614 行。外部发布指针从 11156 变成 11157，不把 A 的这次观察冒充修订 10589 的复验。关联出 137 批、89 个不同候选键。逐批核 `edition_awards.packet` 和 `issue_growth_review._rows`，137 批均完成。
4. 再要求同一批次中实际 OCR 记录是未修复的明确网站，且该期原始年份正好等于所查年份，留下 57 批中的 41 个不同键。13 键已在 A，另 28 键未见于 A。用在役写账包 `printed_sites.witness`、`embedded_offsets`、`source_review._directory_entry_key` 及原记录位置映射复核，28 键均能通过刊期、主机、原始位置和已知嵌套地址检查。
5. 这 28 个键对应的后续批次、版本在 `printed` 中均未找到日志。按首见角色分，20 个裸名、7 个 OCR 分隔修复、1 个邮箱域。按年分，1996 年 2 个，1997 年 0 个，1998 年 3 个，1999 年 4 个，2000 年 9 个，2001 年 10 个。按补证状态分，23 个 empty、5 个 pending，全部曾经尝试过。位置复核不等于完整审批。

**独立复核 B/A。** 12:32:30 到 12:32:51，发布指针前后均为 11199。重做上面的顺序关联。A 快照有 29,656 行，重新得到 137 批、89 个关联键、41 个刊年及原文明确吻合的键、28 个 A 外键，年份和补证分布不变。用 audit_binding 核对冻结权威、模型和年度文件，BaselineIndex 以 build_if_missing=False 复用 6 个索引，查前查后验证原文件身份，28 个键命中 B 的数量为 0。

自动审批拒绝在主控调用完整 compile_plan，理由是其中的 decisions 路径可能产生持久审批记录。没有运行这项调用。上述基线核对仅读取索引，不创建审批，不推进游标。尚未完成这些键的全部资格判断、正式审批、写账和冻结导出，因此不报估算或实收 EED。若日后合法补录，这些也是历史来源收益。

这个交集漏掉了没有显式 origin、原先同批已合并、根本没进入年度队列或原文已失的条目。它也没有证实这些键在其他重审链永久不可达。**28 是已定位到的证据缺口，不能用它估计全库损失率。**

## D　跨链误判与反例

| 复现层次 | 最小对照和结果 | 证据强度 |
|---|---|---|
| 捕获 | 1999 年精确 URL，200 HTML、200 PNG、302 HTML、404 HTML。在默认捕获规则中仅第一条通过，其余仍留年度。年度补证排名对后三类给出 0、1、2 | 本地函数。专用来源规则可能覆盖默认值 |
| 图与保管方 | JISC 输入 `1999\|alpha.org\|bad_name.org` 和权重 1，交换两端均整行拒绝。DRUM 等义输入保留合法端。Arquivo 重复同一版本 ID 后的另一有效 ID 未读 | 本地函数。没有依据补造断边。仅讨论独立主机线索 |
| 独立发现 | 弱域与 100 个更高分域同时等待，96 条返回中无该旧弱域。16 个 shared、blocked、review_error 等各自能令规划间隔从 4 到 64 | 排序实验。无线上饥饿总数 |
| 重复与延迟 | 同一注册域的 4 张卡，协议和子域不同，只有 1 张原 URL 重复。发现时刻 1，发布时刻 3800，权重 1，两个同窗结果均为 0，查询训练仍计 1 | 本地 `card_totals`、`windows`、`activity` |
| 临时审批 | 内存 Flow，B/A 均空。先临时保留同键，第二份目录调用 `prepare` 返回空并标 covered。清空预约后待处理数仍为 0 | 实际状态机，文件和候选用替身，无线上数量结论 |
| 首次计分和输出证据 | 同键 A 缺策略，B 齐备。插入影响 1、0 行。两行单独分类为 candidate、main，`_publication_rows` 仍返回 A。两个隔离原因按同键合一 | 内存 SQLite。不会推翻首次只计一次的必要性 |
| 后缀 | 1999 年 alpha.eu、alpha.exchange 通过当前根区名单但不通过年代判断。`_integrity`、`predates_delegation` 与导出并非同一步 | 本地函数。历史合法后缀须核文献范围 |
| 冻结规则 | 合成元数据有非空摘要和定位但无实际原件，四种非回放类别可仅凭 `_classify` 进入 main | 只证明分类器不等于完整原件复验。没有发现线上伪造记录 |
| 限流 | 在 address 范围下，东出口 t=160 过期，t=162 返回 429 并要求等 30 秒。若西出口在 161 获新授权，旧归属消失，提供方时钟也延至 192。无新授权时只东出口等待 | 内存 `outlets.reserve` 和 `pacing.apply` |
| 速率和恢复 | 两个 24 小时间隔，提示 10→1→1，仍为 width=1、rate=10。GMT 格式 Retry-After 对照能正确得到 30 秒 | 退避解析和速率恢复为不同条件 |

完整问题逐项核对见[附录二](issues.md)。所有反例均用于指出一道具体判断如何改变输出。没有把合成数据送入任务系统或作为生产收益。
