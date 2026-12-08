# 来源证据规则工作单

证据工作单从具体的已完成原件任务开始。它从保留 parser 读取被标注的记录，绑定原件、版次、记录通道、日期定位、parser 摘要和现行审核策略。第一阶段支持 PDF 目录页，以及 ISO 内的 HTML 目录、PDF 评测首页和已有结构支持的 WinHelp URL 控件。

## 准备训练

使用现有的目录版次 spec 格式声明 `scope.json`。样本必须来自完成收据所绑定的 parser。正例的期望结果包含 `hostname`、`year`、`evidence_type`、`date_semantics`、`record_locator` 和 `original_url`。负例用 `null`，例如目录外的帮助链接。每条标签另外包含 `id`、成员或页组 `group`，以及 parser JSONL 中从 1 开始的 `parser_line`。

以下命令中的 `JOB` 是真实完成任务 ID。可将 `--retained-bundle` 替换为 `--worker-state`，或 Hub 已持有完整 parser 时用 `--queue-state`。

```bash
python -m creeperman.evidence_tasks request --task work/evidence --retained-bundle export.zip --job JOB --config node.json --scope scope.json
python -m creeperman.evidence_tasks prepare --task work/evidence --retained-bundle export.zip --job JOB --labels train.json --labeler TRAINING_REVIEWER
python -m creeperman.evidence_tasks training-check --task work/evidence
```

新规则的基线默认是 JSON `null`。它可以取得合法的零分。(0/N) 是训练测量结果。尚未标注或无法找到完整 parser 时，先补证据。任务的训练样本和独立留出应属于不同页面、原件成员或已保留的 ISO 字节范围，留出同时包含正例和负例。凡已展示给候选作者的记录均用于训练。

## 候选搜索与版本采用

RSIforme 固定到 `1f3790a92b830afa62f332b0565835494eaeb38c`。在 POSIX 上准备训练搜索，`--worker-argv` 放在命令末尾，使用该 Worker 的真实入口与 RSIforme 参数。保留独立标签及对应原文在候选 Worker 的运行环境之外，由独立审核人持有。

```bash
python -m creeperman.evidence_tasks prepare-rsi --task work/evidence --rsiforme-root /path/to/RSIforme --out work/evidence-search --worker-argv /path/to/worker '{handoff}' '{proposal}'
rsiforme research-run --store work/evidence-search/store
rsiforme research-finalize --store work/evidence-search/store
```

冻结资产包括评分器、运行代码、训练包和已核对的来源、版次、日期主体与通道。Worker 只能在候选规则中收窄成员、页码或条目选择。RSI 完成后，用 `research.json` 中的 `confirmed_candidate` 做发布验收。手工候选也走同一发布验收，可在 Windows 执行。

```bash
python -m creeperman.evidence_tasks release-check --task work/evidence --retained-bundle export.zip --job JOB --candidate CANDIDATE_RULE --labels holdout.json --reviewer INDEPENDENT_REVIEWER
python -m creeperman.evidence_tasks adopt --task work/evidence --retained-bundle export.zip --job JOB --config node.json --qa-id QA_ID --out node.next.json
```

发布要求训练和留出全部精确匹配。采用时重新检查当前策略和完整 parser，生成同目录的新配置与不可覆盖的收据。首版允许添加首条绑定该原件的规则以及重复采用相同规则。原件已匹配另一条当前规则时，先单独审核替换，避免原规则优先匹配使新规则失效。发布审核人与训练标签作者应独立，工作目录和 QA 收据由审核操作者控制。

## 重审与结算

针对异机导出的保留结果，可运行 `rereview-retained`。保存的报告只表示本地证据审核。要提交审查更新，交由既有 Worker 读取采用的配置并使用收据中的 `rereview_jobs`。现有中央结算负责复核完整 B 与最新 A，版本收据可以用 `status` 读取。

```bash
python -m creeperman.evidence_tasks rereview-retained --task work/evidence --retained-bundle export.zip --out work/retained-review
python -m creeperman.source_worker --rereview-only --job JOB --state WORKER_STATE --hub HUB_URL --worker-id WORKER_ID --review-config node.next.json
python -m creeperman.evidence_tasks status --task work/evidence --queue-state HUB_STATE
```

来源维度可另外通过 `python -m creeperman.source_performance --source-db SOURCE_DB --queue-state HUB_STATE --source-cohorts --cohort-job JOB` 查询。报告保留范围证据、局部暂停与原件不支持状态，未覆盖的成员、未测成本和未验证的净库存按实际收据显示。只有与指定审核版本匹配的中央收据提供该工作单的净结果。

## 首轮验收

隔离 Hub 接收指定任务的新审核版本。中央结算确认 2 个合成净键和 1.2642 EED。以同一配置重跑时沿用旧完成记录和已确认的审核版本，第二次结算没有新增批次。

Luckman v1.2 的真实保留 parser 经工作单完整重审。训练正例和另两条独立留出来自不同原件成员，通过有界原文核对。现有已裁定规则的无规则基线为 0/1，规则在训练为 1/1，在含帮助链接反例的留出为 2/2。采用后从保留 parser 复现 5,480 个来源资格键，重审读取原件 0 字节、HTTP 请求 0 次。此次回放未挂载用于中央结算的完整 B 和当前 A，因此无净 EED 结果。小样本验收只验证本工作流及所检查的记录。
