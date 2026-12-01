# 以完成竞赛为目标的 RSI 控制层

## 2026-12-01 生产回放与独立验证

在两个州选举专题的已结算记录上，将离线请求预算从 144 收紧到 72，只够选择一个发现方向并审核。现行策略选择先登记的方向，得到 0 EED。候选策略将登记顺序倒排，选到 3 个已结算的主机年度，共 2.3326 EED。回放使用原执行回执，竞赛台账只计算原始贡献一次。

验证前冻结了候选策略及三个新专题，每个专题各取 4 个此前未处理的 PANDORA 题名。出版商、志愿者和制宪会议三组分别用了 7、8、6 次请求，共取得 9 份馆目页，另外 3 个题名未返回快照。按实际采集日期与精确主机扣除基线和既有台账，三组净增均为零。在预先锁定的 8 次请求回放里，现行策略与候选各选一个不同专题，均得 0 EED。控制器拒绝推广倒排规则。竞赛本地累计 439 个主机年度、270.9514 EED。

`discovery_epoch export` 和 `competition_cycle improve` 均支持 `--replay-request-budget`。该参数只调整离线回放的请求上限，原始回执、线上预算、字节和时间限额仍可核对。验证集先用前一个命令导出，训练时以 `--validation-prepared` 指向该验证集，并用 `--require-validation-gain` 要求候选在同一预算下取得更高的净 EED。

托管平台索引有 87 个主机年度缺少状态码和 MIME，其中 43 项有网页形态的路径。从三个范围各固定 3 项，补查原 URL 与捕获日期。9 次请求核到 6 条历史 404、2 条历史 500 和 1 条历史 200 HTML。2001 年 Tripod 的这条首页记录带有摘要和正长度，本地结算新增 0.6321 EED。每轮只允许 3 次请求时，原策略选择 50megs 2000，获得 0 EED，原先冻结的倒排候选选择 Tripod，获得 0.6321 EED。三组在策略中共用来源、操作及空年份，收益差只能归于本次顺序选择。结合上一批独立验证打平的结果，控制器继续使用原策略。

本文件描述操作选择与固定结果重放。用户进一步要求 RSI 改进自动爬虫和校验器的实现，已新增[年份依据与程序改进设计](TIME_EVIDENCE_AND_CRAWLER_REDESIGN_2026-11-29.md)及实际时间解析程序评价。两种评价任务并存：旧重放测顺序，新任务真正执行候选程序测正确性与成本。不得把旧 policy 搜索说成已能自动修改解析器。

2026-11-29。当前入口是 `creeperman.competition_cycle`；它组织竞赛目标、累计贡献、操作调度、策略比较和采用历史。RSIforme 的 `examples/creeperman_replay/optimize.py` 负责有界候选搜索、独立评价、确认与发布。完整调用链已经用显式合成证据运行；实际竞赛增益需要生产执行机的完整 B/A、原件和裁决回执。

## 1. 固定目标，优化取得贡献的过程

目标为在实际请求、响应字节和操作耗时预算内，最大化全局去重后的合格新增 EED：

`sum(weight(host) for (host, year) in qualified_batch - baseline - previously_reviewed)`。

同年 exact hostname 是身份；www、裸域、子域和不同年份分别保留。候选数、网页数、HTTP 200 数、索引命中数都不直接获得奖励。发现目录的价值可由它实际揭示并最终成功审核的后继操作反馈。

campaign 绑定权威基线、模型、rule_version 和规则文件摘要。未显式提供目标时，使用所绑定基线 EED 的 1%，向上取到 0.0001 EED；这是一项明确记录的参考目标。正式规则不同则初始化显式目标。当前参考值为 764304.4645 EED；实际进度从执行机逐项 `discovery_seen` 读取，不能用公开累计数量编造 A。

`status` 显示累计已审核贡献、prior 后净增、剩余目标、记录到的成本和策略采用历史。最低提交门槛是里程碑，默认达到后继续发现；操作者明确设置 `--stop-at-target` 时才停止新派发。组织者认可与本地审核分别记录。官方批次时间加权排名仍按任务书处理，当前工程目标与实际耗时不冒充已经取得的官方积分。

## 2. 两仓的实际职责

```mermaid
flowchart TD
    A["已观察且声明的操作"] --> B["共享策略选择并预留预算"]
    B --> C["Creeperman 执行与审核"]
    C --> D["唯一贡献、成本和发现关系"]
    D --> E["RSI 比较候选并重新确认"]
    E --> B
    D --> F["累计目标进度"]
```

| 对象 | 负责模块 | 可改变的内容 |
|---|---|---|
| 比赛目标、证据标准、B/A、权重 | Creeperman 的真实任务包与审核账本 | 固定评价依据，变化时建立新的比较范围 |
| 操作及其输入、原件范围、执行器摘要 | `discovery_epoch` | 由真实发现关系登记；已有算子可以恢复原件、解析或取证 |
| 下一步选择 | 两仓逐字节一致的 `strategy.py` / `discovery_strategy.py` | 可观察字段顺序、探索频率、祖先收益衰减 |
| 策略改进 | RSIforme `optimize.py` | 实际比较 incumbent 与有限候选，保存父代、假设、失败和确认 |
| 应用到下一轮 | `competition_cycle` | 核对源绑定和内核后安装精确策略，保留上一版和采用依据 |

v2 优化的对象是**已声明的竞赛操作**。旧 catalog/page `LivePolicy` 仍是资料目录中的下层发现启发式。它缺少真实操作预算和执行器身份，因此没有把旧页面排序与 v2 重放混称为同一程序。

当前候选搜索为确定性有限邻域，不调用模型。它会交错尝试字段优先级、排序方向、探索频率和路径衰减的变化；也可输入已有 worker 产生的具体 policy 文件。下一轮以当前胜出策略为 incumbent，再用新的生产回执比较。解析器实现变化通过新的 operator SHA 区分，不在这次排序评价里偷换执行结果。

## 3. 同一决策语义如何覆盖在线和离线

v2 policy 包含 `schema_version=2`、`order_by`、`explore_every`、`path_decay`。可用字段包括：年份线索、本地可用性、直接证据线索、深度、优先级、操作成本上界，以及来源组已审核收益和请求/字节/耗时。

来源组的身份是 `(source_id, 年份线索, operator SHA)`。年份线索只用于排序，不能给证据赋年。每第 N 次选择探索较少选择过的来源组；其余按策略排序。初始状态冻结此前的实际选择和反馈，新揭示动作只在实际父操作完成后可见。

共享内核保持以下语义：

- `discovery` 完成后消耗成本、揭示后继，尚不形成零收益审核样本。
- `evidence_review` 完成后才接收可信评价端给出的净 EED。
- 后继收益按已观察祖先路径回传，同一祖先组只取最短路径的衰减贡献；同时记录相关操作成本。
- 原始反馈事件保留，调节 `path_decay` 时重新计算，避免沿用旧参数预先衰减的统计。
- 来源组统计可能重叠，只用于排序；总成本和竞赛贡献各自全局计一次。
- 未完成动作保留实耗和原因，从未执行的动作保持未知；二者不进入有效的策略排名。

`choose_action` 先检查先决条件和三维预算上界，再预留一个操作。重复调用会返回同一未完成预留，不额外计数或派发。v2 的 `finish` 要求已有预留。第一条选择冻结初始前沿，后续发现通过真实父关系进入。

缓存依赖必须体现在计划中：初始库存已有的文件可直接解析；本轮下载后才能取得的文件，解析动作须 `requires` 该下载操作。完整反事实比较依赖正确的操作边界和成本回执，不能用未来的缓存状态让前置获取变成免费。

完成一个 `(node, scope)` 不再关闭整个资料节点。已完成的同一审核范围不会重新声明，其他版次、成员和操作范围仍可继续。

## 4. 生产调用顺序

在持有真实任务资产的执行机上操作。以下路径是需要替换的私有执行路径。先按现有工作流导入完整累计 prior，然后初始化竞赛层：

```bash
CREEPERMAN_RUN=/absolute/path/to/private-run
RSIFORME_ROOT=/absolute/path/to/RSIforme

PYTHONPATH=src python -m creeperman.competition_cycle \
  --db "$CREEPERMAN_RUN/frontier.sqlite" init \
  --rules "$CREEPERMAN_RUN/rules.md" --target-eed 764304.4645
```

未提供策略时安装明确标为先验的 v2 初始排序。已有 campaign 重复 init 不会重置策略、奖励或进度。

随后按 [生产回执接合](https://github.com/Qesire/RSIforme/blob/main/examples/creeperman_replay/LIVE_POLICY_BRIDGE.md) 初始化新 `discovery_epoch`。已安装竞赛策略时使用 v2；也可显式传 `--strategy-version 2`。原 v1 epoch 保持历史身份，需要开始新 v2 epoch 才能使用一致选择器。

在第一次选择前声明当前真实可见的初始操作。每个计划绑定实际输入文件、执行器、范围和完整成本上界。选择下一项：

```bash
PYTHONPATH=src python -m creeperman.competition_cycle \
  --db "$CREEPERMAN_RUN/frontier.sqlite" next --epoch-id production-001
```

返回 `action_id`、具体 `plan`、策略身份、选择特征与剩余预算。执行器完成该范围后沿用 `settle`、`import-settlement` 和 `discovery_epoch finish`。只有发现没有年度证据的操作使用 `operation_kind=discovery`；完成收据仍须绑定实际产物。完成父操作前，先登记它真实揭示的子操作。

一批生产回执就绪后运行改进循环：

```bash
PYTHONPATH=src python -m creeperman.competition_cycle \
  --db "$CREEPERMAN_RUN/frontier.sqlite" improve \
  --epoch-id production-001 --rsiforme-root "$RSIFORME_ROOT" \
  --out "$CREEPERMAN_RUN/cycle-001" \
  --max-candidates 12 --walltime-seconds 900
```

该命令实际执行导出、prepare、incumbent 评价、候选评价、新执行确认、发布校验与安装。默认最多比较 12 个 challenger；另计 incumbent 和确认。如提供单独的验证批次，最多增加两次评价。每次开始评价前预留评价器 timeout；研究耗时单列，重放的记录成本不冒充新的网络消耗。

严格改善才采用：同一冻结 epoch 与预算下，候选净 EED 必须高于 incumbent，并在新执行确认中复现。平局、未知、未完成或失败均保留原策略。使用 `--evaluate-only` 可以保留比较结果而不安装。

另有一个已冻结的后续批次时，可增加：

```bash
  --validation-prepared "$CREEPERMAN_RUN/validation-001/prepared" \
  --require-validation-gain
```

这里先在训练范围选定候选，再把同一 incumbent/challenger 在另一范围分别执行。默认验证要求不退化，`--require-validation-gain` 要求严格改善；不根据验证结果反复调参。来源家族和原件重叠会单独列出。同一 epoch 的确认只验证复现，新的生产收益仍由后续审核给出。

新策略安装后，下一次 `next` 使用它。常规流程为声明实际操作、`next` 预留、执行、`finish`、策略比较和初始化下一批。默认每个数据库同时保留一个未完成操作。需要重叠执行不同提供方的发现任务时，可以给这些 epoch 分配同一个预算窗口。

### 不同提供方的发现窗口

在共享本地 SQLite 的单节点上，先从该轮已批准的总预算中划出每个提供方的份额。以下数字为配置示例。每个 worker 都向 `discovery_epoch init` 传入同一份 `--provider-window window.json`，其 `--budget` 使用对应 epoch 的分配值。

```json
{
  "budget": {"requests": 8, "bytes": 4194304, "wall_millis": 120000},
  "epochs": {
    "archive-catalog": {"provider": "archive.org", "budget": {"requests": 5, "bytes": 3145728, "wall_millis": 80000}},
    "academic-catalog": {"provider": "data.law.di.unimi.it", "budget": {"requests": 3, "bytes": 1048576, "wall_millis": 40000}}
  }
}
```

首次初始化会固定所有 epoch 的归属及预算。三种成本分别求和，各自受窗口上限约束。每个 epoch 只声明其提供方的 `discovery` 操作，节点必须具备实际 HTTP(S) URL。Archive、Crossref、DataCite 和 Zenodo 的子域归并到同一所有者。其他站点使用具体主机名，一个窗口中末两段域名相同的主机保守地串行执行。

分别调用 `competition_cycle next --epoch-id ...` 取得计划。只有 `selection.status=selected` 且 `reservation_reused=false` 表示取得新的执行权。选择返回后释放数据库锁，worker 可执行 I/O。执行器沿用对应提供方的限速、失败计数、字节上限与冷却，跨提供方访问需单独预留。重启后 `reservation_reused=true` 返回原计划，应据留存执行状态和响应完成原收据；处于不确定状态的请求按原预算处理。用 `finish --reason ...` 保留中断和已发生的成本。

发现收据除已有 `cost`、`operation` 和输出字段外，须记录 `provider_execution`。例如对 Archive 发出两次请求时，此字段含 `window_sha256`（取自 `selection`）、`epoch_id`、`action_id` 和 `requests_by_host: {"web.archive.org": 2}`。主机计数包括失败请求和实际跳转请求，合计须等于收据的请求成本；零请求使用空对象。各 worker 调用 `finish` 时只追加本操作的成本和历史事件，恢复重提不会重复记账。证据审核与结算继续使用排他操作以及发现之后冻结的累计台账。

### 跨轮发现与后续审核

上一轮已经完成发现，下一轮才开始审核时，可在新声明中设置 `prior_parents=[{"epoch_id":"previous", "action_id":"discovery-001"}]`；CLI 使用可重复的 `--prior-parent EPOCH_ID ACTION_ID`。父动作必须是本轮冻结反馈中已完成的 v2 发现，其保留输出摘要必须等于新声明的输入摘要，并有对应的资料节点关系。

新动作按当前已持有的库存进入初始前沿。历史父动作只用于已发生的发现归因，不作为需要重新执行的依赖，不把旧获取成本重复收进本轮预算。输入经过转换时，显式记录转换操作及产物，再建立后继关系。不会从来源名称或共享域名推测历史父关系，也不倒填旧请求的事前声明。

### 零收益结果的含义

`improve` 结果新增 `learning_signal`：区分 `discovery_only`、`no_weighted_reward_in_recorded_scope`、`incomplete_recording` 和 `positive_recorded_support`，并保留各类操作数量。前两者需要区别处理：完成发现还未产生审核标签；完整审核的零增量则反馈一次真实审核及其成本。

只有全部声明操作都有完整结果、经过冻结 B/A 去重和权重计算后，其净 EED 并集上界为零，才跳过后续 challenger 评价。仍真实评价并保存 incumbent、费用、候选文件与停止理由。任何未知或未完成结果都会使这个上界保持未知。正收益支持也不保证某种排序能够改善；仍需实际比较。该诊断只描述当前冻结范围，不报告来源耗竭。

```bash
PYTHONPATH=src python -m creeperman.competition_cycle \
  --db "$CREEPERMAN_RUN/frontier.sqlite" status
```

## 5. 运行产物与恢复

每次 cycle 保存 incumbent、完整生产导出、候选源码、评价档案、验证对、确认版本、策略包、结果与前后进度。策略采用同时校验完整 policy、共享内核摘要、语义版本、规则/模型/基线和当前 incumbent。数据库中的策略指针、采用历史和 cycle 状态在一个事务中更新。

执行数据库还绑定 `data_kind`。`recorded` 和 `synthetic_fixture` 使用不同数据库，不能通过新 campaign、另一个 epoch 或旧 v1 入口混用。已有明确类型的历史记录用于迁移检查；无来源类型的旧反馈不能重新标成真实竞赛数据。

所有候选和主机记录只存私有运行目录。公开仓库仅提交实现、合成测试和汇总。相同输出目录不自动重跑；中断或失败先查看该次 `state.json`、`events.jsonl`、`failure.json`，不能通过新目录把已发生的执行消耗变成零。

`next` 的选择本身不发请求，实际网络权限和提供者预算仍由既有执行器承担。campaign 的目标达到状态不自动发送竞赛提交。

## 6. 本轮验收的含义

首次合并的 Python 3.12 本地完整离线回归 **148 项全部通过**，已设置 `RSIFORME_ROOT`，跨仓测试实际执行。该版 RSIforme 完整测试 **149 项：145 通过，4 项原生 Harness 依赖测试明确跳过**；CPU demo、持久控制器、portable reproduction 和 canonical assets 检查通过。Temporal 原生服务测试由仓库 CI 独立运行，本地没有将它计入 148 项。随后依据 PC Press 报告补充的跨轮归因和零收益诊断，验收见[跟进记录](PCPRESS_BATCH1_REVIEW_2026-11-29.md#7-本次工程跟进验证)。

验收覆盖：同一输入下 live/replay 的动作、探索模式和全部选择特征一致；发现父动作的完整成本与延迟收益；跨动作重复贡献；warm 状态；作用域关闭；真实候选比较、确认、安装；安装后下一项选择改变；写入失败时指针回滚；未知范围保留 incumbent；重放不改变生产 EED。

合成材料用于验证控制与数值语义，不计入竞赛贡献。当前公开生产累计沿用 155 项、100.9875 EED（组织者未复核）；这次实现没有新增历史取证。只有将执行机的新原件与逐项裁决接入，才能评估下一轮真实的 EED 和成本改善。

首次实现汇总见 [公开验收记录](../audit/competition_rsi_20261129.json)。共享内核摘要与 RSIforme 证据一致；当前 Creeperman CI 固定检出已发布的 RSIforme `ff06786fd6d6aa78f55fbc048002c952c19a1614`，包含后续的学习信号诊断，并防止用旧 v1 peer 跳过 v2 集成。
