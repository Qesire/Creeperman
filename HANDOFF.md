# Creeperman · D141-temp-20261229.1 交接

**开发分支续接**　[架构审查、部署和生产复验](docs/operations/D141-growth-20261229/README.md) · [本轮 63 项清单](docs/operations/D141-growth-20261229/issues.md) · [完整小时序列](docs/operations/D141-growth-20261229/hours.md)。下文保留原封版记录。

**当前结论**　独立目录链路已有正式入账，尚未做到连续两个完整小时都从当小时首次发现的独立发布方取得正净 EED。封版时到期可派目录任务为 0。优先查清新发布方从搜索卡到首笔入账的损失，并同步处理账本与导出的差异。

封版取数为北京时间 2026-12-29 20:18:06，账本修订 3131。以下数字和角色状态均以该时点或注明的更早时点为准。封版后常驻服务按原窗口运行，接手时请重新读取状态。

> **推送后发现一项 Windows 兼容性问题。** 见下方 [AdmiNet 标题解析复验](#adminet-标题解析复验)。请与 D01、G02 一起跟进，原始 63 项清单保持封版时的内容。

| 接手需要 | 入口 |
|---|---|
| 逐项状态、证据、缺口及验收条件 | [完整清单](docs/handoff/D141-temp-20261229.1/D141-issues.md) · [CSV 含原审计定位](docs/handoff/D141-temp-20261229.1/D141-issues.csv) |
| D141 主控、Worker、分角色构建与数据流 | [封版架构](docs/handoff/D141-temp-20261229.1/Creeperman-architecture.md) · [切换记录](docs/operations/D140_DIRECTORY_ACTIVATION_20261229.md) |
| 每小时实收、排除口径与验证队列 | [验收记录](docs/handoff/D141-temp-20261229.1/ACCEPTANCE.md) |
| 补丁树、测试清单、模块及角色摘要 | [VERSION.json](docs/handoff/D141-temp-20261229.1/VERSION.json) · [常驻服务说明](scripts/d140/station.md) |
| 竞赛条款、数据边界与仓库约定 | [正式任务包](docs/competition/README.md) · [AGENTS.md](AGENTS.md) |

## 检出与版本核对

```bash
git clone --single-branch --branch handoff/d141-temp-20261229.1 https://github.com/Qesire/Creeperman.git
cd Creeperman
git rev-parse 'de31d161e38bd0cfa8fec708118f94d12bc68220^{tree}'
```

基线为 [0057ccc](https://github.com/Qesire/Creeperman/commit/0057ccc5c44c0c9c8c16e568921e9373add4868d)，来自 `fix/d140-production-wiring-20261226`。其后的[源码提交](https://github.com/Qesire/Creeperman/commit/de31d161e38bd0cfa8fec708118f94d12bc68220)包含封版补丁全部 67 个文件，树应为 `194a798026b05a194b8fec0e4048e852617ac4a4`。后续交接提交只补充文档和版本资料。直接使用分支中的代码即可，重复应用旧补丁会造成冲突。

版本清单的 `source_files` 统计原封版包内的 1,161 个选定文件，本分支还保留基线中其余受版本控制的文件。临时包 SHA-256 为 `e5a5ec3f37d20a3ab5ca73d8d7d26bb9073a40424616e955a5c81cfb031e61ae`。公开分支不包含原始搜索卡、生产证据、候选池、数据库、密钥及带逐键明细的压缩包。核对生产结果需使用有权限的现有环境。

## 接手第一轮

1. **先只读确认现场。** 对照架构表检查实际启动入口、导入顺序、程序摘要、心跳能力与已发布修订。主控和执行目录 HTML 的 Worker 已切至 D141，`d140` 是保留的包及服务前缀。保留单写者、现有额度和窗口。先核查 V01、F10 的干净启动和心跳异常风险，避免靠重启试错。
2. **核实入账和导出。** 从 D01、D02、E01、E02、E03、E06 开始。用 [frozen_reconciliation.py](scripts/d140/frozen_reconciliation.py) 对齐同一发布指针与冻结策略。分别核查 511 条冻结复验退回和 15 条本轮实收剔除，按精确主机名与年份求并集。验证修复后的首条真实年度归档回执能带完整策略指纹进入导出。保留旧裁决，不追填指纹或猜改链接。
3. **定位新供给损失。** 从 Q01、Q06 的计划词、实发词、引擎、页号、原卡摘要出发，分开统计补发、短查询和正常检索。选同一批首见发布方，逐步核查原件、日期作用范围、来源资格、基线差集、任务、物理交付及首次正式入账。用 Q05 区分无新任务、预算不足、时钟和 Worker 不匹配。把可复用的发现、规则验证与收益反馈写进常驻流程。
4. **另查年度补证。** 依 A01、A02、A08 核对独立发现时间和年份证据，追踪 55 条已尝试仍在等待的目标。分清未尝试、空结果、分页未完、退避中和已经覆盖。单列这条链的收益，避免把旧目标补证混入新目录增长。
5. **按 Q02、Q05 重新验收。** 延续既有首见时间与窗口锚点，记录每小时的版本、可派库存、同窗首见发布方、同窗正式净 EED 和排除原因。至少连续两个已关闭窗口中，纯常驻同窗净 EED 均须大于 0。对照 [验收记录](docs/handoff/D141-temp-20261229.1/ACCEPTANCE.md) 逐项更新清单，保留编号和复验时间。

## 离线复验

使用 Python 3.11 或以上版本，在仓库根目录的隔离环境中运行。已有依赖可跳过安装。以下为 POSIX shell 示例，资格脚本要求新的输出文件名。

```bash
python -m pip install -e ".[test,d140]"
mkdir -p work
export PYTHONPATH="$PWD/src"
python -B scripts/d140/qualify_station.py "work/station-$(date +%s).json"
python -B - <<'PY'
import json
import subprocess
import sys
from pathlib import Path

manifest = Path("docs/handoff/D141-temp-20261229.1/VERSION.json")
suites = json.loads(manifest.read_text(encoding="utf-8"))["test_suites"]
subprocess.run([sys.executable, "-B", "-m", "pytest", "-q",
                "-p", "no:cacheprovider", *suites], check=True)
PY
```

封版时常驻资格测试 13 组 261 项，回归 42 组 658 项，二者有重叠。将新回执的 `pin`、`program` 和 `suites` 与清单内 `qualification` 对照。离线测试只核验代码行为。生产验收还须依据实际发布回执。

## AdmiNet 标题解析复验

推送后在隔离检出中用 Windows Python 3.11.18 重跑，261 项资格测试与 658 项回归均通过，资格摘要与封版一致。[GitHub Actions 运行记录](https://github.com/Qesire/Creeperman/actions/runs/52521608439) 对应提交 [9202e1d](https://github.com/Qesire/Creeperman/commit/9202e1db15313a1df8e3637d23c7e64d2c2cdb6d)。Linux 和 Temporal 通过。[Windows 全量检查](https://github.com/Qesire/Creeperman/actions/runs/52521608439/job/162492173689) 使用 Python 3.11.9，8,304 项通过、49 项跳过、1 项失败。

```bash
python -B -m pytest -q tests/test_d140_adminet_directory.py::test_redundant_title_opener_preserves_exact_issue_date
```

失败点在 [测试第 53 行](tests/test_d140_adminet_directory.py#L53)。含重复起始标题的样本要求提取 1 条版次为 `2000-04-30` 的记录，Windows CI 返回 0 条。[标题读取](src/creeperman/d140/publisher_directories.py) 要求恰好一个标题元素，随后 [AdmiNet 版头校验](src/creeperman/d140/adminet_directory.py#L43) 才去除文本开头的冗余标记。

本地 3.11.18 按默认方式读到 1 个标题元素和 1 条记录。仅在隔离进程中将 `title` 从解析器的 `RCDATA_CONTENT_ELEMENTS` 移除后，同一输入得到 2 个标题元素、空标题和 0 条记录。这个对照可复现漏提，尚未直接记录失败运行器的解析事件。请在两个解释器上分别核对标题数量、文本和原始字节摘要，并保留年份冲突及夹杂正文时拒绝授年的负例。此次交接只记录问题，未修改解析器或降低测试要求。

## 状态与操作边界

- `growth.sqlite` 生成 `profile.json`。保留原始搜索卡、生产回执、`initial.json` 和 `earlier-publishers.json`。不覆盖派生画像，不拼接实验搜索历史，不重置首见时钟。
- 不扩容，不恢复已退役的副本、旧快照或定时器，不并行启动第二个写账进程。对仍有引用的原件、未完成交付和冷备按实际依赖与生命周期处理。
- 生产 `recorded` 与 `synthetic_fixture` 分离。公开报告只保留汇总和代码定位。正式竞赛提交、上线和新联网窗口均不属于本次分支发布。
