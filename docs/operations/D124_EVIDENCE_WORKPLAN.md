# D124：把待审核版本整理为可执行的补证工作

日期：2026-12-18。用户报告 2,639 份待审核记录缺少核心年份键，结算等待为零。
本轮没有挂载这些生产版本；下列工具用于在快照上取得实际分布。2,639 份审核、逐条
`evidence_gap`、不同来源条件、去重后的捕获假设及最终净 EED 分别统计。

## 已有入口与本轮新增部分

`source_evidence_routing.EvidenceRoutes` 已经读取接受的审核版本，并将逐项
`next_actions` / `coverage` 接入 `source_capture_evidence`。它会核验独立见证，排除
已覆盖年份，将 `qualified + score_pending` 留给计分资产恢复；请求之前还会复核当前
审核版本。因此可以复用现有捕获任务、提供方预算、请求历史和失败恢复。

新增 `python -m creeperman.source_evidence_workplan` 生成离线工作清单：

1. 读取 Hub 快照的当前审核版本，或当前节点的已确认 Worker 回执。
2. 复用正式审核校验，验证完整 sidecar 的 SHA、字节数、计数、策略及来源绑定。
3. 流式读取保留 parser，核对完整摘要、顺序行号、hostname、locator 与审核动作。
4. 复用捕获路径的 URL、类型、TLD 和覆盖规则，对 exact hostname-year 跨来源去重。
5. 将来源合同、条目范围、记录修复和计分资产条件另行归组；保留每个条件和捕获假设的
   版本、行号与定位，按原 Worker 分批列出待重审 job。

所有索引只写入执行机的临时 SQLite，完成后清除。程序不打开原件、不请求网络、不改
生产数据库、不发布审核或结算。某个来源缺件或尾部校验失败时，回滚该来源全部临时
假设与条件，报告具体阻塞原因；其他完整来源可以继续生成清单。

## 将计算放到本机或空闲 Worker

优先使用迁移/维护流程产生的一致性 Hub 快照，并包含其 `results`。在本机或空闲节点执行：

```sh
python -m creeperman.source_evidence_workplan \
  --queue-state LOCAL_HUB_SNAPSHOT \
  --model EXISTING_CAPTURE_MODEL_JSON \
  --out work/d124-evidence-plan
```

`--model` 使用现有捕获服务配置中的同一模型文件；清单记录它的 SHA。该文件只用于
沿用捕获路径的 TLD 候选选择，本程序不读 B/A 大集合。历史原件与中央账本不用复制到
规划进程，也不应在 Azure 的持续轮询中插入这项全量工作。
默认只规划已经产生审核的来源，普通 queued/leased 原件不混入“缺少年份审核”分母。
显式 `--job` 选中的任务仍会报告 parser 或审核尚未产生的阻塞原因。

已保留完整 parser 的原 Worker 可以直接生成自己的清单：

```sh
python -m creeperman.source_evidence_workplan \
  --worker-state EXISTING_WORKER_STATE \
  --model EXISTING_CAPTURE_MODEL_JSON \
  --job EXISTING_JOB_ID \
  --out work/d124-worker-evidence-plan
```

`--job` 可重复。Worker 目录里的绝对引用沿用原节点含义；若复制目录到别的机器后引用
失效，会明确报告缺件。Hub 的 compact delivery 若没有本地完整 parser，也会报告需要
在原保管节点处理，不能凭一个远端路径确认文件可用。可移植 ZIP 的单来源离线重审仍用
已有 `source_retained_review --retained-bundle ...` 入口。

输出目录必须是新目录。存在 `summary.json` 才表示本次规划已完整结束。出现输入版本
冲突或 recorded/synthetic 混用时停止发布 summary，不将不完整目录当作工作清单。

## 输出如何使用

| 文件 | 单位及用途 |
|---|---|
| `sources.jsonl` | 每个选定 job 的当前版本、原有审核计数、完整校验结果或缺件原因 |
| `source-conditions.jsonl` | 按 job、动作和缺失事实归组的来源级条件，附涉及的 gap 行数 |
| `source-condition-origins.jsonl` | 条件对应的每个 parser 行、locator 和审核版本 |
| `capture-hypotheses.jsonl` | 跨来源去重的 exact hostname-year 查询假设及来源数量 |
| `capture-origins.jsonl` | 每个假设的 URL、实际来源与版本定位；不会合并主机别名或自动加 www |
| `review-batches.jsonl` | 按原 Worker 分组的 job 列表及现有 `--job` 参数数组 |
| `summary.json` | 各层计数、阻塞分布、路由分布、模型/选定版本摘要与零网络/零原件读取声明 |

`capture_host_year_hypotheses` 仍须由现有服务执行当前 B/A 差集、已执行任务核对、提供方
预算和具体查询范围判断。它不表示已经可发出的 HTTP 数，更不表示新增合格键。来源条件
和捕获查询有时是同一缺口的两条可选路线，不能把它们相加为产量。

重审批次默认包含 128 个来源 job，可通过 `--batch-size` 调整。它与 D120 测量的每批
候选键数量是不同单位；选择 128 是为了便于原节点分批处理并控制 CLI 参数长度，不能
据此推算审核键吞吐。

## 从条件回到原有生产链

| 条件/路由 | 处理入口与完成依据 |
|---|---|
| `review_source_contract` / `review_directory_entry_scope` | 核实来源权威、原件/版次摘要、年份语义和具体条目范围。支持的目录载体用 `source_directory_rules` 编译显式 spec，其他格式沿用 node 的 `source_review` 配置。随后只重审受影响的保留 parser |
| `restore_bound_source_record` | 通过 `source_review_status --inspect-parser` 定位实际记录/来源冲突，再走原来的解析修复或恢复入口。保留原行与旧裁决，禁止给破损引用直接补年 |
| `restore_hostname_semantics` / `bind_scoring_authority_and_rule_version` | 修复对应版本的 TLD、计分 authority 或 rule version 资产，执行原 job 重审。已合格但缺计分资产的记录保持零捕获查询 |
| `capture_lookup` | 由既有单一 `source-evidence` 服务重筛现行接受版本并复用原 target/attempt 状态；保留当前 provider 冷却、范围和明确停用设置 |
| `covered` / `extended_scoring_wait` | 保留独立见证或扩展年度事实；从本轮核心年份捕获工作中移除 |
| 缺少或损坏的 parser/sidecar | 找回同一摘要的已保留文件，或在其原保管节点运行；先修复读入条件，再生成新清单 |

已审核的目录 spec 可以通过现有入口生成新的配置副本：

```sh
python -m creeperman.source_directory_rules \
  --worker-state EXISTING_WORKER_STATE --job EXISTING_JOB_ID \
  --spec APPROVED_EDITION_SPEC_JSON --config EXISTING_NODE_JSON \
  --out work/node-with-reviewed-edition.json
```

在对应原 Worker 采用相同审核资产后，复用已有的凭据和配置执行选定重审：

```sh
python -m creeperman.source_worker \
  --hub CURRENT_HUB_URL --worker-id EXISTING_WORKER_ID \
  --state EXISTING_WORKER_STATE --token-file EXISTING_TOKEN_FILE \
  --review-config EXISTING_NODE_JSON --rereview-only --job EXISTING_JOB_ID
```

批次文件中的 `job_arguments` 可逐项添加到上述参数数组。清单本身不自动执行命令，不创建
第二个 provider 预算所有者，也不自动重新打开已经停止的在线范围。原件回收、已有解析
结果、不可变审核版本和最终读取最新累计 A 的结算流程继续沿用。

正式任务书 §IV / XIII / XIV 要求逐项可复核的 exact hostname-year。目录版次年可以
支持明确审核的目录条目合同；普通载体时间、文件 mtime、上传年和未定年引用不会由本工具
转为网站年度。质量标签仍按基线同口径约定用于诊断。

## 验收记录

新增规划器与原有 EvidenceRoutes / review-status 共 **47 项通过**，使用合成来源。

- 两个选定来源的 134 条 gap，归为 2 个来源合同条件、1 个去重 host-year 捕获假设；
  132 条实际查询来源定位保留，跨来源重复输入另外计数。
- 独立见证已覆盖 1996 年的例子只留下 1999 年的捕获假设。
- `qualified + score_pending` 生成计分资产条件，捕获假设为零。
- parser 或 sidecar 尾部损坏后，该来源的所有暂存假设和条件均撤回。
- 默认 Hub 侧车路径和显式 Worker 绝对路径兼容；显式路径缺失时不会退回另一个文件。
- 裸 `www.` 保留原 exact hostname；HTTP scheme 只记为查询假设，原始 URL 字段仍为空。
- 原件打开和网络调用被测试禁止；选定源数据库字节保持不变；临时索引完成后清除。

以上结果验证规划行为，未计算生产 2,639 份记录的实际可执行数量，也未产生新增 EED。
