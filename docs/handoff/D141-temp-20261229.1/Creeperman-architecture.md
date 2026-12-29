# D141 封版架构与运行角色

**截至北京时间 2026-12-29 20:18:06**　主控及执行独立目录 HTML 任务的三台 Spot、Windows 已在 D141 主链上。接收、写账、年度审核、反馈和目录常驻服务按角色使用不同构建。沿用 `creeperman.d140` 和 `creeperman-d140-*` 的名称。识别现场版本应核对启动入口、实际导入模块、心跳能力和回执。

[返回交接](../../../HANDOFF.md) · [版本与测试清单](VERSION.json) · [封版验收](ACCEPTANCE.md) · [待修复问题](D141-issues.md) · [常驻服务运行说明](../../../scripts/d140/station.md)

## 独立目录如何进入账本

```mermaid
flowchart TD
  Plan["目录计划与历史收益"] --> Search["常驻搜索 Wiby / Mwmbl"]
  Search --> Card["原始卡片与实发回执"]
  Extra["补充检索 · 单独归因"] --> Card
  Card --> Probe["发布方去重、来源核验、原件探测"]
  Probe --> Rule["条目位置、年份范围与原生规则复验"]
  Rule --> Diff["冻结基线 B 与已接收集合 A 差集"]
  Diff --> Frontier["Frontier 任务、来源预算、租约"]
  Frontier --> Worker["HTML Worker · 三台 Spot 与 Windows"]
  Worker --> Inbox["实物交付与接收回执"]
  Inbox --> Review["版次审核与批准书"]
  Lead["仍需补证的独立线索"] --> Annual["年度队列与精确归档核验"]
  Annual --> Writer["唯一正式写账服务"]
  Review --> Writer
  Writer --> Ledger["已发布修订与首次入账权重"]
  Ledger --> Feedback["实收归因与增长反馈"]
  Feedback --> Plan
  Ledger --> Export["按冻结指纹复验与导出"]
```

图中年度补证是独立路径。主机可信、某一年度已获证明、正式首次入账和通过导出复验是四种不同状态。已入账记录仍可能在冻结指纹复验或更严格的实收复算中被隔离。

| 观测环节 | 源码入口 | 现场先核对什么 |
|---|---|---|
| 常驻循环与搜索 | [directory_station](../../../src/creeperman/d140/directory_station.py) · [directory_engine](../../../src/creeperman/d140/directory_engine.py) | `station.json` 五个步骤的最后执行时间、结果，以及计划、实发、补发、短查询各自的原始卡片 |
| 独立发布方与规则 | [directory_forager](../../../src/creeperman/d140/directory_forager.py) · [directory_pattern](../../../src/creeperman/d140/directory_pattern.py) · [directory_found](../../../src/creeperman/d140/directory_found.py) | 首见发布域、来源资格、原件摘要、原始地址、条目位置和可适用的日期范围 |
| 任务与派发 | [directory_edition_flow](../../../src/creeperman/d140/directory_edition_flow.py) · [directory_fresh](../../../src/creeperman/d140/directory_fresh.py) | `delivery.ready_due` → `with_quota` → `origin_ready`，再查匹配 Worker、实际领取与交付 |
| 版次结算与年度补证 | [historical_review](../../../src/creeperman/d140/historical_review.py) · [edition_awards](../../../src/creeperman/d140/edition_awards.py) · [annual_fair](../../../src/creeperman/d140/annual_fair.py) · [annual_awards](../../../src/creeperman/d140/annual_awards.py) | 分开核对目录资格、年度队列首验、见证与指纹绑定 |
| 反馈与导出 | [directory_attribution](../../../src/creeperman/d140/directory_attribution.py) · [directory_feedback](../../../src/creeperman/d140/directory_feedback.py) · [冻结复验](../../../scripts/d140/frozen_reconciliation.py) · [导出](../../../src/creeperman/competition_export.py) | 对齐同一正式发布指针。按精确主机名和年份核对首次净值、排除项和导出资格 |

### 主控状态从哪里读

以下均为既有运行目录的相对路径。接手时先读取现有报告，`directory_fresh.report()` 会重建归因并可能写回历史，不能用作纯只读查询。

- `private/cloud/search-factory/` 下的 `program.json`、`station.json`、`fresh.json` 分别提供模块清单、循环执行结果、库存与收益。首见基准取自 `initial.json` 和 `earlier-publishers.json`。卡片在 `cards/`，候选和规则在 `candidates.sqlite`。
- `state/directory/indexes/` 下核对搜索计划与历史。维护 `growth.sqlite` 对应的生成流程，避免改写派生画像或拼接历史。
- `state/frontier/frontier.sqlite` 核对任务、提供方预算、尝试、下载及交付记录。年度队列和网络见证分别在 `state/annual/followup.sqlite` 与 `state/annual/annual.sqlite`。
- `state/consumer/authority/` 下的 `current-reviewed.json` 指向已发布账本，`frozen.json` 约束审核身份与策略，`ledger.sqlite` 提供首次入账和修订关系。先核实三者的身份与修订，留意后续写入。

## 从 18:20 复核到 20:18 封版

| 北京时间 | 角色 | 最后确认的变化 |
|---|---|---|
| 18:14–18:20 | 主控与实际 HTML Worker | 基础构建 `1a197e73c876`。当时完成 17 个目录任务，账本修订 3117 |
| 18:36 | 写账与年度审核 | 先后切至 `review-policy-760d76f4a766`。后续回执增加策略指纹绑定，年度验证每四个位置为到期的可信非显式目标保留一次首验机会 |
| 18:41 | 目录常驻 | 清单 `6f0722aa315e`。补发欠执行的计划，复核日期作用范围 |
| 19:50、19:55 | 目录常驻 | 先补后缀年份检查，再加长查询空结果后的短查询。最终程序清单 SHA-256 为 `0d5b6922a52a2e40e4712a725fb5015eb60917f45f6675988a628d77fbe9522f` |
| 20:18:06 | 封版取数 | 写账、年度审核和目录常驻均为 active。修订 3131，目录任务累计交付 23 件，其中三台 Spot 分别 4、11、4 件，Windows 4 件。到期 READY 为 0 |

完整程序及测试摘要见 [VERSION.json](VERSION.json) 的 `qualification`。各角色启动入口和发布时间见 `active_roles`、`rollout`，其中时间用 UTC。常驻清单仅覆盖列明的模块。全角色可重建性与重启依赖仍见 F07、F11、V01 至 V04。

## 18:20 的实际运行路径（后续更新见上表）

| 环节 | 现场识别 | 核实结果 |
|---|---|---|
| Frontier、Supply、Pages、Carriers、Catalog | `1a197e73c876` | 启动脚本指向同一基础运行目录。计算 428 个 Python 模块的摘要，全部与 0057ccc 的基础代码和当时的发布包吻合。 |
| e1b、w1b、w4a | `1a197e73c876` | 三台 Spot 的部署登记为 active，心跳版本一致，各完成 4、8、2 个任务。 |
| Windows | `1a197e73c876` | 观察到一个 windows_mixed.py 进程，win-heavy 心跳与主控同版，完成 3 个任务。 |
| 独立目录与常驻搜索 | `973f4e04c17d`、`8bbe2fbcd732` 和常驻模块 | 目录以主控发布包为基础。按常驻导入顺序合并模块文件后共 448 个，相对基础包变更 16 个、新增 20 个。 |
| 接收与写账 | `3cee1731d4a6`、`9f3c1a4a84d2` | 主控运行接收和正式写账服务。两者均使用各自的运行目录。 |
| 年度计划与审核 | `b3ba61d5b391`、`8ee9e6c0c80d` | 各有独立入口，审核包的 inbox.py 与主控有差异。 |
| 反馈 | `bbb9574666be` | 独立入口，另有常驻目录服务的逐条收益回写。 |
| AWS、SY2 | `47ac2e50c6c8` | 现场入口所指运行目录均含 247 个 Python 模块，当前能力列表为空。 |
| Azure | `e6bf7494fdf3` | 入口对应 350 个模块，只申报 cdxj 与 periodical。 |

## 如何识别重构版本

12 月 24 日主控执行 D141 切换，12 月 26 日应用兼容构建 `193d4edc23b6`。12 月 28 日切换到 [36c55d2 构建](https://github.com/Qesire/Creeperman/commit/36c55d24001f7ea9bbe79943cb7ec5da44cba46c)。[切换记录](https://github.com/Qesire/Creeperman/blob/0057ccc5c44c0c9c8c16e568921e9373add4868d/docs/operations/D140_DIRECTORY_ACTIVATION_20261229.md)列出了发布包、主控、三台 Spot 和 Windows，迁移时待替换数为 0。包名 `creeperman.d140`、systemd 前缀和旧工作目录名继续使用。分支中早期 README 的版本描述与生产现场不一致。

前一基线 `9b24d66` 有 351 个 Python 模块。新版本修改 58 个，新增 77 个。按模块相对路径比对 [0057ccc](https://github.com/Qesire/Creeperman/commit/0057ccc5c44c0c9c8c16e568921e9373add4868d) 的 Git 对象、36c55d2 源码包、发布 wheel 及主控入口所指安装目录，统一 CRLF 为 LF 后四份清单完全一致。

- 发布包 SHA-256 为 `1a197e73c8761311e373ffd46ec246059932abcb2a5a15480494a59db7b67049`。
- Python 文件清单 SHA-256 为 `89646d9f8157753b4f392668184e8fe58a18339f24e10a5b107dc5b0dc6d53f3`。

独立接收、写账、年度计划、年度审核和反馈构建的 protocol.py 均与主控一致。按 Python 函数语法树对照，native.py 的差异集中在 version 与 reservation。该差异涉及解析版本标识与重复任务预留，不能凭此断言结算受到阻塞。实际检查时主控 Inbox 中 284,089 条 incoming 均为 PROCESSED，正式账本可读到修订 3117。该计数涵盖历史任务，不能计作新目录的产出。

## 核验范围

主控检查了运行进程指向的文件及安装目录。Spot 和 Windows 的版本依据实时心跳，另对 Spot 交叉核对部署记录。其余三台现场读取启动入口及所指目录。没有逐台对进程内存做快照，也没有因服务名沿用旧前缀而重装或重复迁移。本页保留汇总，生产逐任务记录留在受控环境中。
