# D140 按来源实绩调整任务顺序

主控的 `Controller.feedback()` 在期刊反馈完成后调用 `report["pricing"] = source_price.tick(self)`。投影文件位于 `controller.status.parent / "source-price.sqlite"`。无需启动额外服务，也不需要访问原件、发起网络请求或改动 Worker。

| `source_policy.mode` | 作用 |
| --- | --- |
| `off` 或没有策略表 | 直接返回 `state=off`，不创建投影 |
| `learn` | 写入分组实绩与评分，保留原有派单顺序 |
| `rank` | 对当前可领取且能力匹配的子组应用评分 |

使用现有的 `potential.activate(db, mode, now)` 切换模式。回滚时切回 `off`，不改任务、优先级、请求预算、解析器、基线或账本。已租出的任务继续执行。读写策略时均核对版本，回滚与重评分相遇时，以最后一次策略变更为准。

## 计量口径

每个子组按 `source_tree.classify` 重建。来源、载体、角色和系列均相同时，才可在不同年份、子页或类别间借用历史。先扣除当前子组，`potential.rating` 最多借用相当于四次尝试的统计。对照组与其他方向分开计量。

| 字段 | 来源及含义 |
| --- | --- |
| `attempts`、`requests`、`bytes`、`seconds` | Frontier 已报告的实际花费。迟到报告保留开销，未决、未知开销、部分完成、失败分别记录。未知开销不以授权上限折算。单独结算且已发布的目录审核和年度补证补入其独立开销 |
| `screened`、`records`、`dated`、`dated_novel`、`undated` | 必须匹配当前只读 B 身份、完整、按时、非恢复且符合原计数资格。当前 Worker 只有 CDX/CDXJ 的明确日期可以贡献 `dated_novel`。无 B 回执与合格零产出可以区分 |
| `leads`、`explicit`、`followed` | 从 `series.sqlite` 的有效审核版本关联 `issue_points`。一个 B/A 外待查主机与刊期年仅记一次。另计明确网址和对应该年已实际补证的目标。刊期年只用于选择查询，不自动认定网站年 |
| `trusted`、`trusted_units` | 取自 `corroboration.sqlite`，归入两份独立材料中实际观测更晚的一份。排除缺年、待重建和在指定已发布版本中已入 A 的主机年。互证随当前状态重新计算 |
| `net`、`eed_units` | 仅采纳权威指针已发布的、非历史、完整结算。核对发布表、结算批次、指标事件、原始批次、任务来源和交付状态。正式净 EED 为 `eed_units / 10000`，不能再加互证分、B 外候选或线索 |
| `series_annual` | 与期刊投影游标和锚点吻合的 `periodical-live.json` 已归因年度补证累计值，单独展示，不再叠加到评分 |

`source_arms.evidence` 保存 `facts`、排除本组后的 `parent` 与 `service`。零值通常省略。评分使用有量纲的原始花费和实绩，结果 `strength` 仅用于排序。各活跃方向按 `portfolio.SHARES` 调节探索份额，网络任务按请求量计服务，本地任务每次至少计一份服务。此策略不会让冷却、资源或能力不符的任务提前获准。

## 增量与一致性

- 统计窗口覆盖当前小时及之前 23 个 UTC 小时桶。实际花费按领任务时刻归桶，已结算实绩按发布时刻归桶。冷启动先读最近记录，后续优先读取新记录，用剩余额度向前回填。尝试和发布批次各自每轮最多 8192 行。未报告尝试单独轮询，每轮最多 512 行。
- 期刊和互证各自按索引取最近最多 1024 条，作为可变的近期样本。旧审核版本、已入账互证或已挂起线索退出时，不会永久留在评分里。低于窗口边界的样本剔除。两项均不代表全库总数。
- 活跃子组按主键轮转，每轮最多 1024 组。超出单页时，保留每个已发现方向的一条活跃分组标识，逐轮按主键确认是否仍活跃。首次出现的新方向到达对应页时加入。计算、查库、序列化均在 Frontier 写事务外进行。最终每批最多 64 个有变化的条件更新，条件包含策略版本、时间、旧分组证据和活跃状态。
- 投影绑定数据类型、权威身份、Frontier 身份、B 身份及来源树版本。若历史锚点改变、权威指针后退或身份不匹配，先核查恢复来源。确认已恢复到正确的一致版本后，在反馈进程停止时一并移走该独立投影文件及其 WAL/SHM，再重建。不要移走 Frontier、系列投影或账本。

## 检查结果

`tick` 返回的 `attempts.read`、`awards.read`、`awards.net`、`awards.eed_units` 均是本轮投影新增读取或归因量，可能包含回填历史。全局实时净 EED 应读取权威账本。缺少可核对原始任务的结算记入 `awards.unmapped`，不按来源名猜测。未成功补证的外部请求成本、缺少明确归属的独立审核成本尚未全量分摊到子组。

`pending` 表示游标前方尚未消费的行号差，`older` 表示尚待回填的旧行号边界。若长期有积压，先核对反馈角色实际调用周期和每轮新增量。`more` 表示活跃分组尚未轮完。`conflicts` 表示条件更新前分组退役、被其他更新覆盖或策略已经切换。

本地离线验证可在仓库根目录执行以下命令，夹具统一使用隔离的临时数据库。

```shell
python -m pytest -q tests/test_d140_source_price.py tests/test_d140_potential.py tests/test_d140_series_yield.py tests/test_d140_corroboration.py tests/test_d140_edition_awards.py
```
