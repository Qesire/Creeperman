# Pages 相关性、旧队列维护与原件交付

## 1. 本次故障及证据范围

用户报告截至 **2026-12-05 13:53（北京时间）**：清理重启后的约 52 分钟内，Pages 发起 103 次请求，其中 99 次指向 Hugging Face；样本包含 Counter-Strike 地图标签目录和 SVG。Pages 尚有 6,810 个排队任务、1,696 个被拦截任务，两台来源消费者均为本次启动后领取 0、提交 0。完整口径见[用户报告](../audit/pages_supply_reported_20261205.json)。本轮没有独立复测生产库或云节点。

12,271 是当前 pending 候选库存，3,925 是累计 parsed 来源数。pending 可以包含网页、缺少原件依据的对象和已经解析过的文件；库存总数不变也不能证明没有新增与状态变化。没有新原件下载完成时，释放计数为 0 不能独立证明回收故障。净 EED 的 `null` 保持“当前无可报告合格净增量”的含义。

源码与合成复现确认，主要缺口位于 **Pages 请求授权、历史配置生效范围、旧队列维护和调度公平性**。Hub 的基本交付链并未整体断开。

## 2. 四个根因及对应修改

| 已确认机制 | 后果 | 本轮修改 |
|---|---|---|
| 旧 `source_retirement` 只枚举 Catalog 的 `tasks`；取得 `.pages` 锁却不处理 `page_tasks` | Catalog 清理完成后，旧 Pages 待办仍可运行 | 同一维护入口默认评估两类队列，分别报告受影响项与实际状态变化 |
| `page_scopes` 只追加历史配置，`configured_scopes()` 将所有历史 scope 当成当前配置；旧 seed 可直接获得请求资格 | 从配置移除或收窄的范围仍能授权旧请求 | 保存完整的当前配置快照；历史 scope 只保留出处，当前快照决定有效范围 |
| 普通链接只因位于 `Datasets` 列表、是首个条目链接，就被分为 `collection_listing`；Pages 对未知年份的弱对象信号放行 | 普通数据集、地图目录及 SVG 可继续扩展，继承的 family 标签使路径看似有关 | 请求前检查对象自身的目标相关性或真实的对象关系；数据列表标题、pending 状态和 family 不独立授权；资源附件退出页面消费 |
| 每个动态 URL 生成独立 scope，其请求数从 0 开始；默认排名窗口按 scope 请求数排序，探索也只取同一窗口的首项 | 持续新增的动态 URL 可挤掉已有请求成本的有用 scope | 默认网络探索轮次按任务持久创建顺序选择最老合格任务，避免新 URL 重置计数形成长期排挤 |

新的 Pages 准入逻辑由 `source_page_relevance` 提供，服务与维护使用相同的判定。当前明确配置的入口可以作为 finding aid；后续页面必须由具体相关对象或其声明关系支撑。明确属于目标期外的对象不会借父页或路径标签获得许可。现代发布的历史馆藏说明仍可进入发现，文件消费继续要求对象绑定的目标时期。

请求、已存页面复用、旧页面重新扩展及候选路由均受当前判定约束。升级和配置变化将相关旧任务加入增量复核，后续真实新见证可以重新评估自动阻断。旧请求收据、正文和已完成解析保持原有身份；任务退出调度不等于删除这些证据。已经得到的拒绝决定直接用于状态更新，避免同批再次完整评估。

## 3. 交付链与学习信号

只读审计使用临时合成库与 mock HTTP 验证了现有基本正例：一个明确的互联网目录 Dataset 描述 1996 年覆盖和 CDX distribution，1 次 Pages 请求得到 2 个候选，Hub intake 入队 1 个文件，Worker 实际领取 1 个任务。这个正例没有生产来源或净 EED，说明消费者等待可以由上游缺少合格文件供应造成，不能仅据领取 0 判断 Hub 没有接通。

本轮集成验收沿同一条路径检查：旧无关页面退出 → 合法 finding aid 取得具体文件描述 → 年份未知时暂停消费 → 新的对象年份见证唤醒 intake → Worker 领取并提交解析结果。已完成文件的后续元数据见证不得触发重复下载；子文件自己的目标期外范围不得借用父集合的宽泛年份。

HTTP 200 和新增 `collection_listing` **不会直接训练正收益**。Pages 记录实际请求成本；Catalog 记录请求和候选产出。消费者已接受的解析结果才产生 `source_located` 标签，目标年内容与可审核证据使用各自的结果条件，净 EED 仍来自审核结算。历史误消费的 finding-aid 可能留下来源已取得的正标签，但当前未读取生产学习账本确认其数量。相关性决定先于排名，旧分数不能授予请求资格；本轮不把候选数量改作奖励，也不清空真实结算记录。

## 4. 在现有控制节点维护两类旧队列

按仓库 `AGENTS.md` 的现行分工，本轮修改仓库，由用户部署云节点；本机生产节点保持关闭。以下参数使用节点已有的实际路径，继续使用同一个发现库、Hub 状态和完整当前配置。

维护在实际持有发现库的控制节点执行。先停止所有写该库的旧 Catalog、Pages 进程，以及同节点会写入该发现库的 Hub 回流；现有节点监督器的停止命令覆盖其管理的组件。不要在另一台消费者节点另建发现库。

```sh
python -m creeperman.node_supervisor --config EXISTING_NODE_JSON stop

# 更新本轮仓库版本，并沿用现有环境。
git pull --ff-only
python -m pip install -e '.[source,parsers,transfer,local]'

# 两个配置参数均为当前完整配置；不是此次保留条目的增量列表。
# plan 是可选的只读预览；已经明确执行清理时可直接使用下面的 apply。
python -m creeperman.source_retirement plan \
  --db EXISTING_SOURCE_DB \
  --seeds CURRENT_SEEDS_JSON \
  --page-scopes CURRENT_PAGE_SCOPES_JSON

python -m creeperman.source_retirement apply \
  --db EXISTING_SOURCE_DB \
  --seeds CURRENT_SEEDS_JSON \
  --page-scopes CURRENT_PAGE_SCOPES_JSON \
  --backup NEW_STATE_BACKUP.sqlite

python -m creeperman.source_queue \
  --state EXISTING_HUB_STATE --source-db EXISTING_SOURCE_DB intake
python -m creeperman.source_queue \
  --state EXISTING_HUB_STATE --source-db EXISTING_SOURCE_DB status

python -m creeperman.node_supervisor --config EXISTING_NODE_JSON start

python -m creeperman.source_performance \
  --source-db EXISTING_SOURCE_DB --queue-state EXISTING_HUB_STATE --window 3600
```

`plan` 只读。`apply` 在写状态前保存受影响调度状态，备份不复制原件，也不是整库备份；`NEW_STATE_BACKUP.sqlite` 必须是新文件。默认维护同时处理 Catalog 和 Pages；显式传入 `--task-id` 时，只关闭指定 Catalog 操作及其续取，不顺带关闭 Pages。

检查维护输出中的 **`queues.catalog` 和 `queues.pages`**，分别核对 `affected_tasks`、`changed_tasks` 与 `by_reason`；Pages 分开报告阻断／恢复动作，`plan` 还列出保留中的请求。不要只看顶层总计。重复执行时 `changed_tasks=0` 可以表示状态已经符合当前规则，需结合原因和旧 URL 的当前状态判断。

## 5. 用原件交付验收运行结果

`source_performance` 默认包含 `source_supply` 的只读诊断。按下面的对象分别核对：

| 检查对象 | 对应字段或记录 | 判断用途 |
|---|---|---|
| 旧 Pages 待办 | `catalog.page_tasks_by_state`、页面相关性原因、具体 URL 的后续请求收据 | 确认原来的无关 URL 已退出调度，合法待办可以继续存在 |
| 当前合格文件 | `intake.bound_file_candidates`、`blocked_file_candidates`、`blockers_by_reason` | 区分缺少文件、缺少时期或解析器绑定等实际阻塞 |
| 文件是否有消费者任务 | `intake.bound_candidates_without_job_witness`、`bound_candidate_job_states` | 识别可入队文件尚未交付，以及 pending 中已完成的文件 |
| 任务是否实际被处理 | `consumption` 的队列、租约，Worker 的领取与提交收据 | 核实具体文件交付和完成，不能用网页请求数替代 |
| 结果是否合格且为净新增 | 审核及结算收据 | parsed、引用数和文件数不计作新增网站或净 EED |

`source_handoff.delivered` 的方向是“发现候选进入 Pages”，不代表“Pages 交付原件给消费者”。`queued_ready_by_time` 也只说明任务时间条件满足，仍需与 Worker 格式、原件准入和实际领取相核对。

诊断增加了 `page_discovery_backlog_without_ready_source_jobs` 和 `admitted_file_candidates_without_consumer_jobs`，使 Catalog 已清空但 Pages 仍在积压、或合格文件没有任务时能够直接指出断点。已有 3,925 条解析结果及 12,271 条 pending 库存继续按各自的累计口径保留。

## 6. 最终验证状态

本地完整回归 **2,047 passed、19 skipped**，耗时 146.96 秒。跳过项为 17 项原生 Windows 用例和 2 项 Temporal 测试服务用例；1 项 warning 来自既有 anyio pytest 插件弃用提示。运行代码在验收期间未改变。

同一链路的合成验收结果为：2 个旧无关 Pages 任务退出调度，HF 请求 0；目标站 robots 与历史目录页面各请求 1 次；原件入队 1、领取 1、实际解析并提交 1。新证据和重启没有触发已解析原件的重复下载，审核仍为 `pending_review`，净 EED 未申报。另有反例覆盖同域目标来源、父子年份范围、撤回授权、旧配置关闭状态和 140 个新动态 scope 下的默认探索公平性。

维护使用同一事务处理两类队列，页描述在备份后变化时，Catalog 状态和当前 Pages 配置一并回滚。状态备份不复制正文，摘要随写入计算；已移除写后另扫整份备份的 `quick_check` 和摘要复读。实际修改前仍绑定当前任务，防止改写正在完成或已变化的工作。

完整代码身份和验收收据见 [pages_supply_validation_20261205.json](../audit/engineering/pages_supply_validation_20261205.json)。运行代码为 [`e4499dd`](https://github.com/Qesire/Creeperman/commit/e4499dd055358218bff657947c9755679c5cdcbb)，[CI 第 82 次运行](https://github.com/Qesire/Creeperman/actions/runs/47506351355) 的 Linux、原生 Windows 与 Temporal 三项作业均成功。本轮未宣称云节点已部署、6,810 条旧 Pages 已在生产库清理，或已产生新的净 EED。


| 远端环境 | 实际结果 |
|---|---|
| Linux / Python 3.11 | 2,038 passed、20 skipped；离线命令串联样例通过 |
| 原生 Windows / Python 3.11 | 2,046 passed、12 skipped；独立节点挂载步骤 18 passed |
| Temporal 服务与分发 | 5 passed |

不同环境按平台、可选依赖和工作流入口收集测试，不将上述计数相加为不同测试总数。最后的 CI 收据补记仅修改文档与审计 JSON；运行代码与已验收提交完全相同。
