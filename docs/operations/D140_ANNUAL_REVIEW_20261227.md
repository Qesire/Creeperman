# D140 补齐 1998 和 2000 年的候选来源

> 本页保留历史试验参数。每站每小时 20 次请求、64 MiB 和 2 秒间隔由试验配置指定。连续运行请使用[完整小时实测与新配置](D140_CONTINUOUS_SOURCES_20261227.md)，按实际授权和服务器反馈调节。

[任务书及更新日志](../competition/README.md)的 §VI、§IX 提示从专题导航和网站评奖找材料。沿这两个方向，本次从 Webby、D-Lib 实取 9 页索引，签收 6 份原件的 6 个证据分段。1,138 条原生观察中有 225 条与目录条目逐项对应，合计 181 个不同的精确主机年。合并[上轮](D140_RULE_POOL_20261227.md)后有 5,522 个待审键。年份覆盖指候选池，正式年度账本没有改动。

## 从实际入口到条目

| 来源 | 版次 | 实取原件 | 观察 | 逐项匹配 | 去重主机年 |
| --- | --- | ---: | ---: | ---: | ---: |
| [Webby](https://www.webbyawards.com/press/press-releases/1998-webby-awards-unveil-winners/) | 1998-03-06 | 1 | 162 | 38 | 35 |
| [Webby](https://www.webbyawards.com/press/press-releases/stars-turn-out-to-honor-the-best-web-sites-of-the-year-at-the-webby-awards-2000/) | 2000-05-11 | 1 | 188 | 53 | 44 |
| [D-Lib](https://www.dlib.org/back1998.html) | 1998 年 1、2 月 | 2 | 202 | 37 | 32 |
| [D-Lib](https://www.dlib.org/back2000.html) | 2000 年 1、2 月 | 2 | 586 | 97 | 70 |

- **Webby** 从新闻稿下拉菜单进入对应年表，核对获奖公告标题、日期、评委或公众选择区、类别和印刷网址。用可见文本字符位置绑定唯一的原生观察。1998 年公告回顾 1997 年，保留回顾说明，只把公告日期列作 1998 年的待审依据，未向 1997 年扩展。原文协议拼写错误保持原状。
- **D-Lib** 从每年 11 个实际出现的卷期入口进入月刊，7、8 月合刊。只认目录里明确指向 Pointers 的链接。核验原件刊头、期次、栏目标题、双列表行、显示地址和链接位置。会议或书名里的年份不能给网站定年。两年 1 月刊最初直接从检索找到，随后核实年表关系。两年 2 月刊经年表进入队列。剩余 18 个入口未取月刊目录，不能计为已下载或可结算。
- 同站两年共享一个 provider、退避记录与队列上限，按月交错处理。从归档索引重放时，两站首批均覆盖两年，共 4 件就绪，另 2 件等待空位。队列满后再次轮询，新增登记为 0。
- `historical_review.proposals` 在原件释放前，依据完整、已核验的原生解析记录，生成位置唯一的审核草稿。实测由隔离采集程序调用。普通 Worker 只回传原生证据，启用目录配置不会自动保存草稿或授予网站年份。审核还需判断来源权威性、版次与逐站依据。

## 请求、供给与成本

实网有 43 次物理请求，35 次 HTTP 200、5 次 301、3 次 503。实际签收的两个站点占 28 次请求，含 robots 和索引。Webby 每次请求得到 7.90 个待审键，D-Lib 得到 5.67 个。按原件、索引和规则实际计费字节，两站分别得到每 MiB 210.4 和 292.1 个待审键。该样本只能校准待审供给成本，无法代表净贡献。六次原件 GET 按 curl 外层计时与传输时长保守取交，至少有 3.1436 秒双站并行。领取至报告的租约重叠 14.1836 秒。

俄克拉荷马大学的植物学目录在同站重定向一次才读到 robots。两次授权耗尽后，`botany` 的发现和原件授权均改为预留 3 次。既有耗尽记录需核对原回执、提高对应站点上限并明确启用采集才可复测。首次适配器中断只观察到一次 301，账本按两次请求及 3 MiB 足额扣款，所以总扣款为 44 次。读到规则后目录仍有 3 次 503，保留退避。另两站在规则阶段未取得有效许可。三站均未进入成功供给配置。503 出现在成功下载结束后，这组实网数据不能验证退避期补件。

## 单 Worker 的退避补件试验

先从 6 个真实原件启动，再分别让 Education World 和 Impress 各提供 4 件、6 件已实取的其他 HTML 原件。两站均按索引顺序从已签收的原件中选取。保留原有两秒站点间隔、每站最多 2 件待处理、同一 Worker 和 1 个解析槽。每组依次统计 Webby 与 D-Lib 两个限流方向，各重复两次。各实验进程使用独立临时账本，在同一机器上并行，时钟和调度可能抖动。

索引来自保留的真实快照，原件和 robots 回放实取内容，按 curl 记录的耗时等待，重复 robots 取中位数。向指定站点首次原件请求注入一次 429 和 30 秒 Retry-After。控制面、解析、磁盘、签收和计费走原流程。所有数据属受控回放。下表的补件数只计在禁期内新领且报告完成的其他站点任务，供给覆盖率为 4 个退避窗口内至少有一份成功任务租约在途的时间并集占 120 秒的比例。租约包含等待网络和解析等阶段，不能直接换算 CPU 利用率。

| 来源池 | Webby 退避时补件 | D-Lib 退避时补件 | 平均无在途任务 | 供给覆盖率 |
| --- | --- | --- | ---: | ---: |
| Webby、D-Lib 共 6 件 | 3、3 | 1、1 | 18.174 秒 | 39.42% |
| 四站，两个补充站点各有 4 件 | 6、9 | 4、5 | 1.096 秒 | 96.35% |
| 四站，两个补充站点各有 6 件 | 6、10 | 5、5 | 0.327 秒 | 98.91% |

四站各补 4 件的第二次 Webby 限流试验中，其他站点的 10 个任务有 1 个已提前领取，余下 9 个在窗口内领完并完成，最后 4.385 秒没有在途任务。各补 6 件时，D-Lib 退避方向仍有 0.642 和 0.665 秒的短空档，均与其他站点的最低间隔重合。此次扩大来源数同时增加了可用件数，双站与四站的差异不能全部归给独立站点数量。四站两组间只改变可供索引选择的原件数。每个方向只有两次，结果限于当前样本。

12 轮均未在禁期内再次请求限流站。恢复后，该站首个任务最迟 0.120 秒就被领走。原先失败的同一件排在部分其他任务之后，重领取在解禁后 11.53 至 28.78 秒。152 个原件任务均完成并签收清理，包含各轮重复消费。限流恢复速度与原任务重试延迟需分别监控。

[12 轮计时与空档](../../audit/engineering/annual_refill_20261227.json) · [受控回放代码](../../audit/engineering/check_annual_refill_20261227.py)

复跑计时需要另外保留本轮逐站原件与 robots 响应，以及旧版三站实录。按正文的只读复算说明设置环境变量。仅在具备这些输入时运行，脚本不会联网补缺。

```bash
for held in webby dlib98; do
  python audit/engineering/check_annual_refill_20261227.py "$held"
  for count in 4 6; do
    python audit/engineering/check_annual_refill_20261227.py "$held" --extend "$D140_DIRECTORY_INPUTS" --per-extra "$count"
  done
done
```

## 配置与回退

[四站配置](D140_ANNUAL_REVIEW_CONFIG_20261227.json)给出隔离环境的五个入口和四个独立请求预算。供给上限为每站 2 件，发现低水位 2、高水位 6。D-Lib 两年都映射到 dlib98。已有节点应把新增入口并入当前 Frontier，沿用各站原有额度、账本和磁盘预留，已有 Education World 和 Impress 的站点沿用原映射。示例采用单独实验状态与零磁盘预留。

```bash
export PYTHONPATH=src
work=$(mktemp -d)
cp docs/operations/D140_ANNUAL_REVIEW_CONFIG_20261227.json "$work/frontier.json"
python -m creeperman.d140 --config "$work/frontier.json" directory-feed
python -m creeperman.d140 --config "$work/frontier.json" directory-feed --acquire
```

空目录下前者得到 5 个 missing_index，后者因没有在线容量得到 5 个 no_online_capacity，均无外部 GET。在已有 Hub、回传和消费端就绪，Worker 已公告可领取 HTML 任务后，使用合并后的配置持续运行。回退时撤下新增入口映射并重启供给进程，原 provider 保留至所有在途、待重试和待签收任务排空。

```bash
python -m creeperman.d140 --config "$FRONTIER_CONFIG" directory-feed --acquire --continuous
```

## 只读复算

解压私有包后令 `D140_ANNUAL_REVIEW` 指向含 events.json 的目录。以下命令从仓库根目录执行。回放核验索引、授权、任务、字节指纹、签收、分段完整性与条目位置。包中未保留原件正文。额外提供与原摘要匹配的分站原件目录 `D140_ANNUAL_ORIGINALS` 时还可重做版面识别。原始工作簿只用于可选的分组复核，需要 openpyxl。

```bash
export PYTHONPATH=src:scripts
(cd "$D140_ANNUAL_REVIEW" && sha256sum -c SHA256SUMS)
python audit/engineering/check_annual_review_20261227.py
# 仅在已指定 D140_ANNUAL_WORKBOOK 时运行
python audit/engineering/check_annual_strata_20261227.py
```

上轮的 continued 已包含其首轮。本次包只引用一次上轮的逐项草稿，保留独立指纹。精确主机名和年份共同去重，不合并 www 与裸域，也不跨年传播。7,489 条草稿对应 5,522 键，1996 至 2001 年依次为 4,858、70、67、134、114、279。1996 年占 88.0%。本轮全部通过且全部在 B 和 A 外的条件上限为 128.4078 EED，合并条件上限 3,624.2641 EED。

[分组核验](../../audit/engineering/annual_strata_20261227.json)逐年对齐工作簿绑定的六份年表字节数、SHA-256、完整末级标签计数和五种命名特征的边际总数。对每个互斥的年份和末级标签组 g，以某一特征把它拆成两组。每组超过基线容量的候选至少有相应数量在 B 外。对五个特征取最强下界，避免重叠特征重复累计，再对 153 个组求和。下界仍为 0，具体命中数未知。未列出的母域样本不参与缺失推断。

```bash
pool="$D140_ANNUAL_REVIEW"
python -m creeperman.d140.proposal_overlap \
  --review "$pool/review.json.gz" af2e2e0b9600a198a5c827782d2cb035de6c04dc8798a2c30a3fb1e7866b794d \
  --review "$pool/previous/review.json.gz" 936af682c110b6530bf738661c6ac42704957e4172047c47e2c22c6536fe715f
```

逐键核对时给上条命令追加 `--baseline "$PROBE_CONFIG" --cumulative "$SEALED_A" --expected-reviewed "$A_SHA256"`。B 需要已准备的只读 D140 探针配置与其索引。A 需要同一 authority 的完整封存目录，其中 current-reviewed.json 引用全量发布，ledger.sqlite 已关闭且无 WAL。A_SHA256 是发布的内容指纹。工具拒绝增量快照、身份冲突和中途变动。未提供的集合及相关差集输出 null。即使两者齐备，差集也只供审核排序，net_eed 保持 null。

[采集及候选统计](../../audit/engineering/annual_review_20261227.json) · [采集复核程序](../../audit/engineering/check_annual_review_20261227.py) · [差集筛查](../../src/creeperman/d140/proposal_overlap.py)
