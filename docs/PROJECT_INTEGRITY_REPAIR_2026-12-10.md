# 全项目链路复查与状态边界修复

本轮从 `c6e442b` 继续，在 `refactor/evidence-pipeline-plan-20261210` 修复。
检查围绕发现、准入、租约、原件保管、解析、审核、补证、结算和 Agent 维护的接口展开。
仓库在本轮起点有 183 个 Python 模块；这是一轮主链路与状态边界审查，不代表每个模块都已被形式化证明。

## 1. 四类实测断点

| 位置 | 修复前的可复现行为 | 修复后的约束 |
|---|---|---|
| Pages 的 robots 等待 | 有 60 秒有效期的拒绝被写成永久终态；61 秒后重启仍不请求，watch 假报来源耗尽 | 保留实际到期时间；到期重评现有任务，继续检查当前 scope、相关性和 robots |
| SourceQueue / 保管 / 链接 outbox | 操作等待写锁时租约已过期，仍按等待前的时间续约或完成；新租约、退避间隔被锁等待吃掉 | 取得 SQLite 写锁后读取时间，再检查所有权、分配期限或开始退避 |
| settlement → discovery feedback | 不同 data kind、未经批准 policy 或损坏 sidecar 的 review，在报错前已经写入发现标签与成本；粗筛缺件甚至成为永久待审 | 先验证准入与 sidecar，再发布反馈；缺件、损坏使用现有失败重试 |
| Agent 显式解析工作单 | 规则升级后重复相同问题仍得到旧 superseded/adopted 工作单，没有下一轮待办；锁等待也可能绑定旧规则 | 身份绑定 incumbent，锁后复核当前规则与样本；新规则版本开启新工作，旧 ACK 保持 |

这四类问题分别影响供给恢复、任务所有权、策略学习输入和维护循环。它们不会仅通过增加并发或放宽正文正则消失。

## 2. 状态与事务约束

### 2.1 发现：有限拒绝不是来源耗尽

`source_pages.py` 使用现有 `page_robots_decisions` 保存正有效期拒绝的 `retry_at`。
任务仍可显示 `robots_disallowed`，但 watch 能报告 `robots_wait`、等待数和 `next_ready_at`。
到期只把原任务交回已有调度入口；站点若仍拒绝，记录新的真实判断；若允许，再继续页面获取。
同站允许的其他路径不必等待被拒绝路径。

旧终态迁移只采用实际保留的 robots 正文、HTTP 状态、正有效期和相容请求 variant。
缺这些资料的旧终态不推测出一个重试时间。`max-age=0`、`no-cache`、`no-store` 的单次拒绝也不变成零间隔循环。
配置重新声明同一 URL 时可以重新绑定 scope，但不会借此跳过仍有效的拒绝。

当前配置移除、相关性否决和已关闭来源范围仍在正常准入及实际请求之前检查。
保留原请求日志，不删除 robots 拒绝历史，也没有新增抓取队列。

### 2.2 执行：所有权按拿到写锁时的时刻判断

回归测试使用真实的两条 SQLite 连接与线程事件，固定以下顺序，不依靠 sleep 或机器速度制造竞争：

1. 租约在时刻 100 创建，105 到期。
2. 操作在 102 发起，另一条连接仍持有写锁。
3. 写锁在 106 释放。
4. 原实现用旧时刻 102 续约到 107，或接受完成、安排失败重试。
5. 新实现取得锁后读取 106，返回 `stale`，后继 owner 按正常机制领取。

对应修改覆盖原件 `renew/complete/fail`、`handoff/block_input`、保管转移与压力新鲜度、来源链接 outbox 以及评审重试。
入队创建时间与新的 retry deadline 也在写事务内确定。
原来依靠隐式 UPDATE 事务的链接续约/释放，改为短 `BEGIN IMMEDIATE` 事务。

这些检查限定的是授权后续动作的租约；已发生事实仍保留：

- 迟到的 `acquired` 可以记录原件获取事实，但不续活旧租约。
- 已完成、失败、handoff 和链接完成的 ACK 重放返回原收据，不改后继租约或累计成本。
- 旧 review 的失败回报仍受 result SHA / policy SHA 条件约束，不能延迟新版本评审。
- 正常返回、提前返回、冲突异常都结束新写事务。

### 2.3 审核：合格输入先于策略反馈

`source_settlement.py` 的 `_admit_review` 统一核对 data kind、已声明 authority、合格 review 的 policy 及当前配置资产。
这些检查发生在发现标签、学习反馈或结算副作用之前。

合格 review 复用原有 `_records` → `_directory` 流式阶段验证 sidecar 的完整内容、摘要和字节数。
通过后才写发现反馈，不额外扫描一次完整合格 sidecar。
粗筛 review 则在进入 `review_pending` 之前完成同样的 sidecar 完整性核验。
缺失或损坏继续留在现有重试队列；恢复同一份已经接受的 sidecar 后可正常继续。

合法的同类别粗筛 review 仍能记录真实的 source/core 事实与已发生成本。
它没有足够网站年度证据时继续待审，不被伪装为 `evidence_bearing`。
本轮阻止新的污染反馈；不自动删除历史反馈，不重算历史 EED，不改原 parser、完成或审核收据。

### 2.4 维护：工作单跟随所评估的规则版本

相同 scope、goal、evidence 在相同 incumbent 下继续去重并合并有限样本。
incumbent 改变后使用新身份，从而能够提出下一轮维护、独立验收并采用更新。
旧工作单内容和旧采纳收据不覆盖；旧 ACK 重放也不会重新激活旧规则。

已有旧算法生成的 task ID 仍可使用。请求重试只有在旧任务的 incumbent 与当前完全一致时才复用旧 ID。
请求先作输入预检，取得写锁后再核对当前规则、正文仍保留、导入完整和实际作用范围。
不会在等待写锁期间样本已经释放后，创建一个声称样本可用的新任务。

这些规则作用于现有 HTML Agent 工作单；上轮接通的正文 DSL、RE2、独立 holdout 和 `adopt-text` 保持原合同。

## 3. 测试与验收

本轮所有新增用例都是明确的合成原件与隔离账本。SQLite 锁竞争使用真实连接，sidecar 故障使用真实文件删除/字节变化。
测试对原基线失败、修复后通过；没有用生产流量代替可复现验收。

| 范围 | 本轮验收 |
|---|---|
| 租约/时钟新增 26 例 | 原基线 21 failed / 5 passed；修复后 26 passed |
| 结算准入新增 12 例 | 原基线 11 failed / 1 passed；修复后相关组合 83 passed |
| Agent 代际新增 7 例 | 原基线 6 failed / 1 passed；修复后连同原工作单 28 passed |
| robots 恢复新增 11 例 | 原基线 6 failed / 5 passed；修复后相关组合 105 passed |
| 生命周期相关 10 文件 | 158 passed |
| 独立交叉审查 | 生命周期与 Agent 工作单均无阻断项；锁释放另作实际断言 |
| 本地完整离线套件 | 3148 passed / 19 skipped / 0 failed，292.45 秒；启用实际 HFS reader 和固定 RSIforme |

相关组合存在重叠，不能把这些通过数相加。全库 JUnit 已逐项确认本轮新增 56 例全部通过。19 项跳过为 18 项原生 Windows 用例和 1 项缺少 xorriso 的用例；不将它们写成已在 Linux 验证。Temporal 在本地这条命令中明确排除，另走 CI。最终 CI 的精确提交与实际结果记录在 PR 中。

可单独执行本轮四组回归：

```bash
python -m pytest -q \
  tests/test_source_lease_transaction_time.py \
  tests/test_source_settlement_admission.py \
  tests/test_source_pages_robots_recovery.py \
  tests/test_parser_task_generations.py
```

完整离线套件仍使用 `python -m pytest -q tests --ignore=tests/test_temporal.py`。
实际 HFS helper 和固定 RSIforme checkout 的启用情况应随结果报告，缺依赖跳过不能写成该能力已验证。

## 4. 采用与生产判据

本轮沿用既有分支与 PR。没有新增生产服务、数据库队列或必需外部组件。
更新代码后使用已有状态库：Pages 在正常 run 时恢复有依据的有限期拒绝；队列按新时间边界处理后续请求；settlement 对尚待消费的 review 使用新准入顺序；Agent 请求按现行 incumbent 生成任务。
不需要清空状态库、重置已完成任务、重下载已经消费的原件，或重写历史结算。

部署后的判断应分别查看：

| 要回答的问题 | 对应证据 |
|---|---|
| Pages 是否有真实供给进展？ | 当前允许路径的请求/解析/交付；robots_wait 与具体到期时间单独列示 |
| Worker 是否持有当前授权？ | 当前 token、lease_until、后继领取与 ACK，不能只看进程仍运行 |
| 提取结果是否可读且未损坏？ | 已接受 sidecar 的实际 hash/size；缺件重试不得等同年度证据不足 |
| 策略是否从有效结果学习？ | 通过准入与完整性验证后的反馈；拒收 review 不产生正标签 |
| Agent 是否进入下一轮维护？ | 当前 incumbent 的 open 工作单、独立 QA 和新的采用收据 |
| 是否形成净 EED？ | 明确裁决的 exact hostname-year，经完整 B 和最新 A 差集后计权 |

正文提取成功仍不自动授予网站年度。最终新增集合仍为 `Q \ (B ∪ A)`，按官方权重核算。
本轮没有访问用户报告的 26 次续读、10 次 HFS、19 项待审对应生产收据，没有部署或新增生产结算，也没有验证 30 万净 EED/日。

收据：[project_integrity_validation_20261210.json](../audit/engineering/project_integrity_validation_20261210.json)。
