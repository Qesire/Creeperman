# 来源发现的在线学习与样本口径

本轮基于 `c6ebfee`。修改仓库，由用户部署；没有读取生产数据库、启动采集或写入权威账本。

## 当前系统原本已经能学习什么

Catalog / Pages 已经读取 `discovery_feedback` 的真实反馈进行排序。已接纳的解析结果可以提供“原件已得到”“观察记录含非引用核心年”，明确规则下的审核结果可以提供“有可审核键”；独立结算才提供净 EED。成本由实际 HTTP、解析和审核收据归集。未知日期、待审核、规则为空和传输失败不构成核心年负例。

旧路径的主要不足是：词分数直接累加 `log((1 + positive)/(1 + negative))`。类别数量不平衡时，正负类同样常见的通用平台词也会获得正分；较长路径可重复累积相似通用词。与此同时，原件级 `pos/neg` 虽然保留，却没有用于估计来源族的中间目标表现；AUK / Parquet 两个文件和多个解析版本也可能被误读为独立训练支持。

## 本次实际接通的模型

新 `discovery_learning` 保留三个完全独立的目标：

| 目标 | 监督来自哪里 | 不能代替的结论 |
|---|---|---|
| `source_located` | Hub 接纳的实际原件解析结果 | 不代表年代适用或有净增量 |
| `core_year_content` | 已接纳、带覆盖信息的 parser profile | 不代表整个集合已扫描、逐条合格或基线外 |
| `evidence_bearing` | 明确规则与 authority 下的审核键 | 不代表已扣除权威 B∪A |

每个目标在正、负类都存在时采用增量 Multinomial Naive Bayes。路径词来自实际 URL、标题/上下文和真实祖先路径；祖先仍用现有 `path_decay`。每个训练单元的词向量按 L1 归一化，平滑参数为 1。充分统计和推断公式是 scikit-learn `MultinomialNB` 的标准形式，测试使用实际安装的 scikit-learn 1.8.0 作数值对照；生产运行不额外引入 NumPy / scikit-learn。[R1][R2]

只有一个已知类别时，使用到该类别词向量中心的 cosine 相似度。单个成功路径能够立即指导后续发现；模型不会假装已经有可靠的双类概率。第二类反馈到来后转入规范化 NB。这个分支有真实 Pages 网络派发、本地复用和第五次探索回归，避免纯 NB 在单类冷启动时退化为全体同分。[R3]

各 `(family, year, operator)` arm 还记录 Beta(1,1) 平滑均值、加权支持量和模型标准差。推断使用已有观测的正负贡献，实际核心年失败会降低该来源族的排序。路径衰减、来源重叠和选择偏差都意味着这些量不构成 IID 置信保证；也没有在此实现 Thompson sampling 或宣称它的 regret 界。[R4]

实际排序先保留时间适用线索和已独立结算的 EED／真实成本指标，再使用证据、核心年和取件三个模型。未知来源仍保留队列位置；默认每第五次的既有探索继续执行。已安装的显式策略不被替换；新的模型字段可由显式策略选用。模型从不修改 robots、冷却、请求预算或审核规则。

## 一个来源只提供一次模型支持

原始逐文件收据不合并、不删除。派生模型使用以下单元：

1. 可明确匹配的发布者版本 record；当前复用 `source_identity` 的 Zenodo record 校验，concept DOI 不代替版本 record。
2. 无明确 record 时使用保留原件 SHA-256。
3. 仍无原件身份时使用实际来源节点。

同一 record 的 AUK 和 Parquet 至多提供一个目标单元。重新审核、重复 ACK、同原件重解析不增加支持。不同输入 SHA 不会因复用节点名而继承旧原件的身份。

一个 record 已观察到的成员都没有目标性质时，模型仅记“这些已观察范围”的负例；之后某一实际成员出现目标性质，就撤回该单元旧负贡献、加入一个正贡献。它表达“至少一个已观察范围含有目标”，不推断未读成员，更不关闭整个集合。先前原件 SHA / 节点回退后来获得有效 record 绑定时，合并单元而不增加样本数。

record 提示保存在附加的 `discovery_outcome_learning_bindings` 中，原 `discovery_source_outcomes.payload_sha` 完全保持。模型重建仍能恢复旧 bucket URL 的 record 身份；显式未知或冲突的 record 不按 URL 猜测分组。每个单元保留用于撤回的词与 arm 快照，替换与原始收据处于同一事务。合并后零质量词保留在历史词表，避免每次调整都重定义特征空间；这一点已体现在模型公式和数值对照中。

## 学习开销与可见诊断

模型只维护词、arm 和目标汇总。选择时按本批候选词和 arm 做索引查询，不扫描全部历史反馈。额外修复了每个候选一次的节点查询：128 个已有节点通过一次查询解析，真实选择样本的 SQL 次数从开发前测的 137 降到 10。

`discovery_feedback.learning` 现在展示：

- 每个目标的正／负训练单元数量、词质量、词表大小和当前 `path_model`。
- `waiting_for_known_labels` 或 `learning_from_observed_scopes`。
- `backfill_pending`、训练单元口径，以及未宣称校准、独立样本或新 EED。

旧反馈启动时回放 128 个 scope，剩余由既有 Hub feedback 循环继续分批处理；128 是工作批量，不是总量限制。新收据直接更新模型，游标只跨过连续已处理的事实。原件、原始 HTTP、审核和 EED 成本账本保持原样。已有图关系的历史模型重建使用当时仍保留的节点/祖先描述，不冒充当年决策时保存的模型。

## 验证证据

`tests/test_discovery_learning.py` 覆盖模型参考一致性、单类冷启动、实际 Frontier 的选择改变、未知/失败不作负例、同 record 衍生物、原件重解析、record 身份升级、不同输入版本、模型重建、事务回滚、有界迁移及显式策略保持。原 Pages 的已学习网络顺序、本地优先、探索、robots 和冷却回归继续通过。

14 个相关测试文件的本轮执行为 **142 passed**。新增学习模型测试中的 scikit-learn 数值 oracle 在本地实际执行；未安装该可选测试库的环境会明确 skip 这一项，其余测试使用标准库。

可重放命令：

```bash
PYTHONPATH=src python scripts/benchmark_source_learning.py \
  --out audit/engineering/source_learning_20261204.json
```

工程样本有 106 个训练单元和 128 个待选任务；30 次完整 `Frontier.choose` 中位约 **4.40 ms**，训练 106 个 scope 约 **15.2 ms**，每次选择 10 条 SQL。精确数值和代码 SHA 见[工程收据](../audit/engineering/source_learning_20261204.json)。

负对照故意构造类别不平衡与多个相似平台词：旧规则选择泛化平台描述，新模型选择 `capture` 线索。这个样本证明已定位的计分缺陷被区分，不是现实检索精度提升的估计，更不是生产 EED。网络请求和生产净 EED 均为 0。

## 启用

未安装显式策略的 Catalog / Pages 自动使用这条学习路径。已有自定义策略继续按其原排序执行。需要显式启用同一模型字段时，可使用本轮新增配置：

```bash
python -m creeperman.discovery_policy --db work/source-frontier.sqlite configure \
  --policy config/discovery_policy_source_learning.json
```

这里的 `work/source-frontier.sqlite` 是示例，部署时使用节点现有来源库；不创建新的生产账本。当前仍是轻量在线路径和来源族学习：不会自行制定审核政策、自动制造日期、训练大型语言模型或改写程序。真实标题缺口查询与已观察 URL 的扩展复用上一轮已接通的查询规划器。

## 一手参考

- [R1] [scikit-learn Naive Bayes：充分统计、增量训练与概率局限](https://scikit-learn.org/stable/modules/naive_bayes.html)。
- [R2] [MultinomialNB 官方接口与实现](https://scikit-learn.org/stable/modules/generated/sklearn.naive_bayes.MultinomialNB.html)。
- [R3] [cosine_similarity 官方定义](https://scikit-learn.org/stable/modules/generated/sklearn.metrics.pairwise.cosine_similarity.html)。
- [R4] [Russo 等，A Tutorial on Thompson Sampling，Beta–Bernoulli 模型](https://web.stanford.edu/~bvr/pubs/TS_Tutorial.pdf)。本实现仅借用其可解释的计数模型，不移植 Thompson 选择或套用理论保证。
- [R5] [Barbosa 与 Freire，An Adaptive Crawler for Locating Hidden-Web Entry Points，WWW 2007](https://archives.iw3c2.org/www2007/papers/paper429.pdf)。本轮采用“实际结果反馈→路径学习→后续 frontier 重排”的结构，资格 critic 仍由任务已有解析/审核出口提供。
