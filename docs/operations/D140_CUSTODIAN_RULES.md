# D140 逐站原始证据复核

任务书要求目标主机和年份能追溯到同一条站点证据。原件由主控从已认证的取件回执恢复。以下函数仅在主控或受信批处理程序中使用。普通 Worker 不能通过自报哈希、年份、来源或审核人取得认证。所有结果仍须由唯一结算端对当时的 B 和 A 去重。

## 调用

```python
from creeperman.d140 import custodian_rules, drum_graph

kwargs = dict(task=task, context=review_context, receipt=authenticated_receipt,
              location=original_location, reviewer=approved_reviewer)
rows = custodian_rules.pandora_decisions(html_bytes, **kwargs)
```

`task` 使用原始任务的 `source_url`、`source_id`、`origin_family`、`format` 和 `input={sha256,bytes}`。证据保存完整任务指纹。已审核的逐项观察经过旧 `source_review` 和 `competition_export` 两层判断。当前与历史 TLD 直接继承相同 ReviewContext。只有已认证的 HTTP 取件回执才能证明传输来源，校验和只证明字节一致。原件摘要不能用归一化切片的摘要代替。

- `pandora(data, source_url=..., input_sha256=..., tep=...)` 单独提取 NLA 实例。支持原站及完整 IA 原样回放、pan、nph-arch、parchive、刊期标题后置日期和归档标签前置日期。实例路径内的目标主机才是主体。路径日期与可见 Archived 日期须一致。保留原文、行号和字节列，补齐 URL 解析所需的协议时在见证中记明。专题、刊名年份和 IA 回放年不计入。
- `webkb_decisions(original_bytes, **kwargs)` 用 CMU 原包和旧时间规则重放网页本身的 HTTP Date。集合年份、Last-Modified 和普通出链不能给目标站定年。
- `retained_decision(task=..., record=..., line=..., context=..., rules=..., location=..., receipt=...)` 复用已经核实的原始解析行和绑定规则，支持原生网页、抓取索引、逐站衍生数据、JISC 两种图端点及 DMOZ 目录。WARC、ARC 保持退出。JISC 年份来自来源抓取，图中目标可作为站点证据，不声称目标 HTTP 状态。
- `drum_graph.inspect_members(path, source_url=..., input_sha256=..., input_bytes=...)` 和 `iter_edges(inventory, member)` 可先流式筛键。将差集传给 `drum_graph.drum_decisions(path, wanted={(host, year)}, **kwargs)` 重新读取证明。UMN DRUM DOI 10.13020/D62684 的 01 至 16 分卷共用规则。第 3 列 YYYYMMDD 必须为真实日历日期。前两列按原拼写分别校验，不增删 www。图证据不构造 HTTP 响应。每行保留源卷、恢复路径、成员、字节区间、原行和角色。残卷只认同目录同名 Hadoop 校验表能验证的完整块，并丢弃末尾半行。哈希对应实际取得的前缀。
- `arquivo_rows(data, input_sha256=...)` 只筛原始 URL 版本表。调用 `arquivo_decisions(data, capture_indexes={索引号: 已核准的时间语义出处}, **kwargs)` 前需有可追溯的官方版本和子集时间语义。不要从 SURT 猜测 www 或把迁移文件时间当抓取时间。

## 只读复验

设定 PYTHONPATH 为仓库的 src 后执行以下命令。输出只有摘要。回放会重新计算六个年度基线的 SHA-256。

```text
python -m pytest -q tests/test_d140_custodian_rules.py
python scripts/replay_d140_custodian.py --work G:/Creeperman/work --cmu G:/1996-2001KnowledgeDiscoveryCompetition/work/creeperman-v02-20261124/materials --inventory ../drum-current.json --out ../../outputs/D140-custodian-replay.json
```

历史对照为 prior-r6 的 495 项与 live-d140 冻结策略，历史 TLD 附表为空。36 份 NLA 题录中，34 条历史对照均精确匹配，含后续另取的两份题录中的两条。该对照是历史回放，不能外推新题录收益。WebKB 的 8,076 条网页证据中 754 个主机年，基线外 6 个，全部已收。NLA 基线外 13 个也全部已收。DRUM 完整五成员与新增可验前缀的 3,957 和 596 个基线外键均未通过同一 TLD 策略，这一结果不覆盖剩余卷。四个 CDX 归一化切片和 Arquivo.pt 映射只做预筛，两路各有一个合格主机名落在旧 B/A 之外，均需回查原件与现行账本。此回放没有生产入账或净 EED 声明。


## 提案、预览和单写者

`creeperman.d140.custodian_awards` 只读取本地材料，没有下载器或 Worker 上传入口。正式批准需使用已配置 WRITER 的消费端，按预览摘要固定本次授权。原始收据来自独立可信的取件记录。不要让发送方填入审批目录、批准摘要或提取证书。主控不可从提案自身提取一份所谓的独立回执来替代这一步。

以下命令演示已有四个 NLA 文件时的完整流程。原夹中保留 `locate.json`、`availability.json`、`copy.json`、`catalogue.html`。程序会重放 availability 结果、核对同一题录和恢复 URL、检查两次请求的范围与摘要。单独的 availability 响应不能用于年度入账。

```text
python -m creeperman.d140.custodian_awards --config controller.json compile --profile pandora --source catalogue.html --receipt copy.json --reviewer operator --out proposal.json
python -m creeperman.d140.custodian_awards --config controller.json preview --proposal proposal.json
python -m creeperman.d140.custodian_awards --config controller.json approve --expected APPROVAL_SHA256 --receipt copy.json --proposal proposal.json
```

批准仅排队。主控原有写进程在常规轮次间调用 `custodian_awards.drain(inbox, settings, fence=controller.fence)`。它先重算资格和逐条证据指纹，检查批准件是否变动，再与普通结算共用同一把锁、同一个 Coordinator 和 B 索引。导入事务复核最新 A。预览时的 prospective_keys 和 estimated_eed 仅用于核对。审批耗时计入本地复核成本，取件开销在原取件记录中，不会重复扣除。

所有可恢复文件位于 `authority/custodian-reviews/`。approved 保存不可变提案和原始小件，pending 为权限端签发的待办，settled 含原授权与结算号，held 记录验证失败，control.json 控制停用。该目录与账本中的 d140_custodian_credit 均由原 checkpoint 机制备份。重启时重复导入原批准件会取回原收据，已入账批次对当轮增量贡献为零。验证失败只隔离自身，存储、账本和权限故障则由写服务按现有故障恢复机制处理。

```text
python -m creeperman.d140.custodian_awards --config controller.json disable --profile drum
python -m creeperman.d140.custodian_awards --config controller.json enable --profile drum
python -m pytest -q tests/test_d140_custodian_rules.py tests/test_d140_custodian_awards.py
```

`disable` 和 `enable` 省略 profile 时适用于当前注册的全部 12 类。停用保留排队和已发布收据。

## 来源约束与大件

- 小原件的取件记录至少含 url、sha256、bytes 和 http 或 status。WebKB 选 `webkb`。JISC 选 `jisc`，接受馆方路径的原始 TSV，逐行复用两个图端点和来源抓取年份。Arquivo.pt 选 `arquivo` 并用 `--indexes` 提供 JSON 对象，键为索引号，值为该子集逐项抓取时间的已核准依据。缺少时间语义时保留研究状态。
- `--selection` 的 JSON 形如 `{"keys":[["example.org",1999]]}`。每个主机年保留第一条能独立成立的证据。包体、单行及条数遵守本机已有证据包资源设置。超额材料需拆分选定键或留研究，程序不会静默截断后结算。
- 大型 DRUM 文件在存放原始卷的授权机器运行下列首条命令。其余命令在主控执行。extract.json 只含挑选的原行、位置及成员证据。cert.json 由核验原件的可信操作方另行交接，授权人须能核实其来历。证书绑定卷 SHA、成员 SHA 和完整抽取摘要。单靠普通 Worker 声称的哈希无法独立证明某行属于整卷。

```text
python -m creeperman.d140.custodian_awards extract-drum --source original.tar --receipt acquisition.json --selection keys.json --out extract.json --certificate cert.json
python -m creeperman.d140.custodian_awards --config controller.json compile --profile drum --source extract.json --receipt acquisition.json --certificate cert.json --reviewer operator --out selected.json
python -m creeperman.d140.custodian_awards --config controller.json preview --proposal selected.json
python -m creeperman.d140.custodian_awards --config controller.json approve --proposal selected.json --expected APPROVAL_SHA256 --receipt acquisition.json --certificate cert.json
```

## JISC 大图的本地取行

[英国图书馆说明](https://britishlibrary.github.io/data.bl.uk/ukwa.ds.2/host-linkage/)给出的整包约 19 GB，指向 [UK Web Archive 数据目录](https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/)。说明页给出了列语义和示例文件名。检查时数据目录未呈现可核验的文件清单，因此未验证当前整包能否下载或其摘要。规则允许核对数据目录下的指定文件名与既有馆方路径。它不构造下载请求，也不按目录名推算图谱版本。分类表、年度统计、介绍页不提供逐项主机年。

已有授权原件且有待查的精确主机年时，先在原件所在的可信节点运行第一步。原始 URL、HTTP 200、压缩长度和 SHA-256 取自独立获取回执。选键文件格式同 DRUM。命令按原始 TSV 顺序取每键第一条可解析匹配。发现匹配后仍校验剩余 gzip 内容、尾部和压缩摘要。只支持完整 gzip，不使用截断前缀。单行上限 4,096 字节，键数和提取证明大小还需符合控制端限制。

```sh
python -m creeperman.d140.custodian_awards extract-jisc \
  --source host-linkage.tsv.gz --receipt acquisition.json --selection keys.json \
  --out selected-rows.json --certificate operator-cert.json
python -m creeperman.d140.custodian_awards --config controller.json compile \
  --profile jisc --source selected-rows.json --receipt acquisition.json \
  --certificate operator-cert.json --reviewer operator --out selection-plan.json
python -m creeperman.d140.custodian_awards --config controller.json preview --proposal selection-plan.json
```

控制端从原行重新解析两端主机、来源抓取年、方向和链接页面计数。证据中的行号从 1 开始，偏移是解压后的字节偏移，从 0 开始。年度只取 1996–2001。链接图的目标端证明被当年页面链接，不声称目标服务器有成功响应。来源控制不能依赖普通客户端给出的原件摘要和自制证书。操作方必须独立核实提取证书及原取件回执，再按上面的批准流程交付已确认的摘要和证书。编制、预览不写 A。

此入口针对已知待查键。它没有发现未知端点的全库自动结算能力。大图应先按完整版本、原有覆盖和已知差集筛出值得复核的选择集，同一批一次扫完，避免逐站重读。未命中选中键时整批不发证明，不能把缺失当作网站不存在。

### 本地读取成本

[合成实验与全部测量值](../../audit/engineering/d140_material_routes_20261227.json)使用 Linux、Python 3.12，三轮交替顺序，以下为中位数。计时包含读取、解压、选行、摘要校验及证明生成，不含文件生成、远程下载、独立批准和结算。每份证明使用压缩原件的摘要和解压后原始行的十六进制字节。大小为紧凑 JSON 字节数，不含换行、整个提案或 HTTP 头。

| 合成边数 | 压缩字节 | 只取首行，秒 | 取首尾行，秒 | 首尾行证明 / 独立证书，字节 |
|---:|---:|---:|---:|---:|
| 1,000,000 | 10,296,188 | 0.145 | 1.696 | 343 / 353 |
| 2,000,000 | 20,648,048 | 0.304 | 3.608 | 349 / 353 |

第二组超过默认 16 MiB 证据包限制。命中全部选键后改为分块读完其余数据，不再逐行解析。测试数据的重复度、压缩比和磁盘缓存与真实图谱可能差异很大。另有[隔离测试](../../tests/test_d140_jisc_awards.py)以 4 KiB 的包上限跑通超限原件到独立授权和发布，比较小图与大图的角色、行号、主机、年份和计数，并覆盖损坏尾部与篡改。
