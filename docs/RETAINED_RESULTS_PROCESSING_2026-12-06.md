# 2026-12-06：实际保留结果的解析纠错与年度处理

已处理用户提供的五项完成任务及其保留 parser。Luckman 原有评测记录形成 **5,480 个 1996 年来源主机键**；从旧拒绝记录恢复的 12 条成员引用另增加 2 个源内主机，联合为 **5,482**。Healthcare 新增识别并排除两个被空格截断的主机；Kids 将目录条目与随盘软件链接分开；Bookshelf 的旧零提取结果已与此前 M14 恢复结果关联。

这里的 5,482 是具备来源年份依据、按 exact hostname 去重后的集合。完整 B 和最新累计 A 的正文不在本次输入中，成员关系及净 EED 保持 `null`，没有把这个数量记成新增贡献。源码已接入正常解析、保留结果重审和接收端共同使用的判断。本次没有访问或启动 Azure/AWS、本机生产服务，也没有写生产 Hub；部署仍由用户执行。

## 1. 输入和实际结果

输入 ZIP 为 `creeperman-retained-results-20261206.zip`，6,629,402 B，SHA-256 为 `34df0a309a2ea4f61e83ff2ef1923377a1612ec9f962f5d8e635478f927e3bb2`。包中是五个已确认完成任务、解析结果、审核 sidecar 和获取收据，不含原始 ISO/PDF。五项初始审核政策的 `rules` 均为空；这解释了为何已经取得的目录条目全部停在未定年引用。 Que、Luckman、Kids 的初始收据还有已绑定的累计 A 快照；Healthcare 与 Bookshelf 当时报告无法读取累计 A 指针。这是两个具体初始审核时刻的状态，不扩大解释为所有节点当前都没有 A。

| 来源 | 实际处理结果 | 年份处理 |
|---|---|---|
| Luckman | 7,970 条原观察中，7,933 条来自 `PUBFILES` 评测首页、37 条来自帮助页；评测主机去重 5,480。12 条根点恢复引用新增 7 个有引用的成员，只增加 2 个主机。 | 标准 sidecar 明确审核 5,480 个 1996 键；恢复附录审核 12 条、与标准结果交叠 10 个，联合 5,482。帮助页未套版次规则。 |
| Que | 16,767 条观察来自 65 个有外部引用的 HTML 成员，8,749 个 exact hosts、15,735 个 URL；重复 URL 观察 1,032 条。 | 目录条目关系明确；当前 ISO 与馆目所称 1996 版的确切联系仍未解决。原件内部有 1995 材料，没有强行写入 1996。 |
| Kids and Parents | 1,914 条观察中，7 个 `/DIRECTRY/*.HTM` 包含 1,744 条目录观察、1,492 个主机；另 170 条属于随盘软件材料。 | 软件范围有 59 个目录中没有的主机，不能随目录一起定年。旧 parser 缺出版版次原文，目录部分仍保留为待定年。 |
| Healthcare | 641 条观察、431 个主机字符串；原有 5 项 TLD 问题，加上本次 2 项文本截断，共排除 7 条。剩余 634 条观察、424 个主机字符串。 | 这 424 个只是通过已知词法问题筛查的字符串，不是逐项 OCR 已核实的网站；缺失前言及条目上下文，未套 1996 年规则。 |
| Bookshelf | 上传的旧 parser 为 0 观察、414 拒绝；正文 `/MEDIA/MSPID.M14;1` 被旧适配器当作不支持格式。 | 此前已恢复的 3,552 条引用、2,524 个 exact hosts 已与本次完成源身份关联。实际标题 1996–97，未展开成两个年度；没有重复把先前恢复计作本轮新增。 |

详细汇总见[实际处理收据](../audit/retained_directory_processing_20261206.json)。逐条主机、原始 URI、成员范围和审核 sidecar 留在私有结果包，未进入公共仓库。

## 2. 修正了哪些实际错误

### 2.1 合法 DNS 根点被误拒绝

Luckman 的 12 个成员存在主机末尾带一个根点的 HTTP URI。RFC 3986 §3.2.2 和 RFC 1034 §3.1 明确允许这个表示。原 URL 保持不变，exact hostname 只消除这个表示性的末尾根点；多个末尾点、下划线、IP、用户凭据或坏端口没有被顺带修正。

本次直接复用 24 条已保留的 URI 拒绝见证，合并为 12 条成员引用。5 个成员原先已有文字观察，7 个原先没有引用观察。源内主机去重之后仅增加 2 个。原 parser、记录行号和完成收据均未改写。

7,975 个评测首页中，原来有 7,914 个成员产生观察，恢复后为 7,921 个。剩余 54 个成员分别对应 39 个 IP 地址页、5 个带下划线主机页、5 个被既有 `www.TLD` 策略隔离的页面，以及 5 个旧结果未留下成员级引用或拒绝行的页面。这里描述的是现行 exact-host 处理范围，不把这些页面都称为“没有网站”。旧结果缺失的 5 个成员见证不能凭空补回；新首页诊断用于防止后续静默丢失。

恢复记录使用独立 `retained-pdf-reference-recovery-v1` 命名空间，保存 parent parser SHA、旧 rejection 行号、原 URI、镜像身份、成员范围与页码。年度附录为 `retained-recovery-review-v1`，复用同一明确版次规则，并收窄到 12 个成员及 exact entry selectors。它不冒充旧 parser 中本来存在的 observation，也不直接替换 Hub complete。

标准参考：[RFC 3986 §3.2.2](https://www.rfc-editor.org/rfc/rfc3986#section-3.2.2)、[RFC 1034 §3.1](https://www.rfc-editor.org/rfc/rfc1034#section-3.1)。

### 2.2 文本截断产生了格式合法的错误主机

Healthcare 第 135 页保留的文字是 `http://falcon.cc. ukans.edu:80/~nsween/`，旧 parser 截成 `falcon.cc`。第 174 页的 `http://www.csv.warwick.ac. uk:8000Y` 被截成 `www.csv.warwick.ac`。两者末尾都是存在的 TLD，单纯主机格式筛查无法发现错误。

新逻辑利用保留的 `raw_reference` 与 `context` 识别这个明确的分裂形状，输出 `pdf_hostname_split_after_dot`。同主机的独立正常 URI 可以作为证据；不同主机的 URI 不会挽救被截断的文字。没有猜测拼回新地址，也没有把已有 `www.yahoo.eom` 改成另一主机。Worker 审核和接收端资格判断共用该逻辑。 新增邻文不用于跨行拼接：换行或单独以 `www.` 开始的下一网址不当作主机续接。有原文可复算时，重审会纠正旧解析器对此的误标；该收尾修复没有改变本批实际输入的处理数量。

### 2.3 去重选了较弱的第一条引用

同年同主机仍只形成一个键，但代表证据现在优先选择匹配的文字加 URI，其次为直接 URI，最后为文字。等级相同时保持较早记录，跨 SQLite checkpoint 也相同。

实际 Luckman 结果中 6 个主机的代表证据改为更强引用。最早出现位置继续保存在 `first_record_line`；真正用作裁决的记录保存在 `decision.parser_record_line`，二者不混写。最终 5,480 个标准代表中，5,465 个有文字和 URI，10 个仅 URI，5 个仅文字。没有将双通道当作所有目录条目必须满足的新门槛。

### 2.4 代码修好后仍可能复用旧审核

旧缓存和 Worker 的重审能力标识没有记录解释器实现版本；来源规则不变时，Healthcare 的旧结果可能被跳过。现在 `interpretation_revision` 同时进入审核缓存身份和 Worker 重审身份，解释逻辑升级会重算指定任务，相同版本的重复调用继续复用结果。

这不改变正式竞赛 `rule_version`、policy SHA 或 B/A authority。已有任务仍通过 `--rereview-only --job ...` 精确选取，不会在普通消费者启动时扫描全部历史。

## 3. 原件释放前保留足够的解析上下文

原件释放策略不变。针对已证实的证据丢失，新解析增加小量、有界的衍生元信息：

- PDF 文字引用保存相邻两行上下文、行范围和截断标记；每份文档保留少量带明确日期提示的原文与页码。它们只是日期线索，不会自动成为目标网站年份。
- PDF 首页没有任何可提取 Web 引用、又没有 URI 拒绝记录时，输出带页码及短文字的诊断；不再只能看到全盘“解析成功”。
- HTML/text 在原先的一次读取中保留标题及出版、版权、版次等明确日期原文和位置，包括没有外链的文档。独立文件放在 `document_metadata`；ISO 将这些摘要连同成员路径、namespace 和范围写入 `media_metadata.document_members`。
- 文档摘要使用小的固定文本上限，ISO 汇总上限为 128 KiB，并保留省略计数。没有保存整页正文、增加逐条重复元信息、重读成员或改变已有 JSONL 观察统计。

旧包中未保留的前言和标题不能由这次修复追回。后续同类材料完成解析时会留下必要上下文，减少为了判版次而重新获取原件的需求。

## 4. 已完成结果可以离开原节点继续处理

新增 `source_retained_review` 从导出的 ZIP 按实际 `job.id` 选取已完成任务。ZIP 子目录名字是 Worker 目录哈希，不是 job ID。源身份依据完整 parser 摘要、初始审核 sidecar 及已确认完成链，producer 的路径仅保留为出处，不要求在新机器重建相同目录。

实际执行方式：

```sh
python -m creeperman.source_retained_review \
  --retained-bundle creeperman-retained-results-20261206.zip \
  --job ACTUAL_COMPLETED_JOB_ID \
  --spec config/source_review_specs/luckman_v1_2_1996.json \
  --config EXISTING_REVIEW_CONFIG \
  --out NEW_REVIEW_DIRECTORY
```

Healthcare 等仅需要重新筛查的来源省略 `--spec`，沿用配置已有规则。输出包含标准 `review.jsonl`、`review.manifest.json` 和报告；指定 spec 时另有规则构建结果。临时 parser 和初始 sidecar 各只解压一次，编译与审核复用同一份临时 parser，结束后连同临时索引和配置清理。原上传包、job、outbox、token、原 parser 和完成收据不修改。

本次实际 Luckman 和 Healthcare 输出均绑定仓库已有真实 audit/model，authority 与上传收据一致：`ed4fe675daf7a3e3ff09d548a2bd0556bb4856e1df657d064d3936fb3122dbaa`。没有构造临时假基线。B/A 正文未提供，membership 是 `null`；manifest 中 `baseline_keys=0` 等是本次未测得的计数，不能解释为这些网站都不在基线中。

### 云端采用

本次离线审核已完成。标准 Luckman 规则可通过既有 `source_directory_rules --config ... --out ...` 合入节点配置，再对原任务执行 `source_worker --rereview-only --job ...`。Worker、Hub 和结算节点使用一致规则。详细命令沿用[版次重审操作](DIRECTORY_EDITION_REVIEW_2026-12-06.md#33-重审与结算)。

标准 sidecar 覆盖原有 5,480 键。额外 2 个主机位于独立恢复附录，不能把联合主机 TXT 当作完成记录导入、替换原 parser 或直接申报 EED。本次没有新增派生结果自动导入 Hub 的协议；附录给出了实际记录和资格判断，后续接入必须保留其 parent parser 与旧拒绝行关系。

结算在持有完整 B 和最新 A 的既有节点执行 `Q \ (B ∪ A)`。原镜像在 IA 上存在，不回答所列每个主机是否在目标年份被 Wayback 捕获，也不回答它是否已进入 B/A。符合正式目录规则的条目不统一追加逐站回放要求。

## 5. 验证和执行边界

本次针对五项输入的原件网络请求、原件读取字节和生产状态写入均为 **0**。所有原始任务和解析结果保持原样。完整验证结果及运行代码身份见[工程收据](../audit/engineering/retained_processing_validation_20261206.json)。

验证重点是两个截断误提取、根点漏提取、同页合并、跨 checkpoint 代表选择、旧解释缓存失效、异机保留结果重审，以及零外链文档的短元信息保留。工程验证不替代 B/A 差集，不变更已有累计贡献。

最终运行实现为 [`6e8d54a`](https://github.com/Qesire/Creeperman/commit/6e8d54ac8b060d4363fc07e74adc2f61af119d6d)。[第 85 轮 CI](https://github.com/Qesire/Creeperman/actions/runs/47603117366) 全部通过：Linux **2,126 passed / 20 skipped**，原生 Windows **2,134 passed / 12 skipped**，Windows 光盘接入另 **18 passed**，Temporal **5 passed**。本次实际数据处理版本为 `49e64f7`，其第 84 轮完整 CI 也已通过；后续仅针对邻文独立网址的误标补充修复，未重新处理真实原件或变更本批数据数量。本地初轮完整套件曾暴露 CDXJ 快速路径未同步根点规范化的问题，修复和全部验证链已完整记录，未将失败覆盖成成功。
