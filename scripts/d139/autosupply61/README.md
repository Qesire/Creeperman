# Azure 期刊自主补源程序

这里保存 Azure 在 2026-12-20 核验时执行的 D112 生成器。D61 是服务入口名，D64 引入双端分发，D112 增加了基于历史回执的续页选择。外层 D139 是接收这些版次的调度版本。GCP 通用 Catalog、Azure 期刊生成器和期刊发送端各有自己的入口。

## 运行路径

1. `creeperman-source61.timer` 触发同名的单次服务。Linux 上的 [source61.py](source61.py) 通过 `main()` 检查部署目录、权限和单例锁。程序在 `queue.sqlite3` 中维护检索记录、暂存与分配状态。一次激活至多请求一页。
2. `step()` 以 573 个历史交接版次加 `editions` 行数、减 `registry.sqlite3` 的 `jobs` 行数估计云端余量。通常低于 2,500 时开始补给，达到 4,800 后退出连续补给。Windows 在 600 秒内有效的需求、反馈命中的缺货系列可另外触发检查。先分配 `shelf64` 中已有候选，避免重复请求。
3. [feedback61.py](feedback61.py) 核验本机历史库、召回收件与索引，用已确认的数据生成系列统计。`choose69()` 先检查 D112 的 `gain112()`。它只选择有对应目录摘要、历史样本稳定、上一页新增足够且下一页尚未尝试的续页。至少留两轮常规选题，低收益或失败的探查另有退避。未命中时继续 D106 及原有主题、系列、年份和翻页策略。内置历史统计是策略的输入，不会写成新发现。
4. `request()` 在原有访问控制下读取 IA 的公开检索页，保留冷却、服务商暂停和响应大小检查。[recall_catalog.py](recall_catalog.py) 校验目录摘要与行数，[recall_editions.py](recall_editions.py) 检查出版日期。`candidates()` 要求可用的 DjVuTXT 标记，过滤受限内容、日期冲突和已预约版次。出版日期只用于选择材料。
5. `publish()` 和 `route()` 在事务中将候选分给云端 `editions` 和 Windows `win64`，余量暂留在 `shelf64`。跨表约束按版次 ID、别名和目录定位防重。云端 [periodical_fleet.py](../fleet/release139/periodical_fleet.py) 的 `append61()` 只读已发布的云端版次。Windows 通过独立交接程序按序取回本机份额。

## 离线复核

在仓库根目录用 Python 3.11 和 pytest 运行。测试使用临时 SQLite 和合成目录页，无须访问 IA 或生产账本。

```bash
python scripts/d139/verify.py
python -B -m pytest -q scripts/d139/autosupply61
```

[集成测试](test_discovery.py) 通过真实 `step()` 执行续页选择、解析、预约过滤、双端分配和重放防重。测试替换网络、外部反馈和机器状态输入。其余测试覆盖既有 D106、D112 和反馈校验逻辑。完整发布检查还可执行 `python scripts/d139/verify.py --tests`，依赖见[根目录说明](../../../README.md#离线复现)。

## 生产字节比对

[SHA256SUMS](SHA256SUMS) 固定四个公开模块。[PRODUCTION.sha256](PRODUCTION.sha256) 记录同一时点从 Azure 读取的四个文件摘要。只有 `source61.py` 和 `feedback61.py` 各有一处 `@EDGE_ROOT@` 占位符。其他两个模块保留原字节和行尾。请勿通过编辑器重新保存这些固定版本文件。

在原 Azure 环境中，`EDGE_ROOT` 指向包含 `fleet56`、`periodicals` 和 `recall` 的既有边缘节点工作目录。下面的命令仅在内存中替换路径并验证四个生产摘要，不读取该目录或启动服务。

```bash
python -IB scripts/d139/autosupply61/reproduce.py --edge-root "$EDGE_ROOT"
```

要导出已验证的四个文件，可加 `--out` 并指定一个尚不存在的暂存目录。路径不匹配时拒绝输出。此工具只用于还原已核验版本，不安装服务，也不覆盖正在运行的程序。

## 接续既有状态

生产服务依赖 Linux 文件锁和信号、`requests`、既有 systemd 配置与传输版本校验。以下私有状态均留在原部署侧。

| 位置 | 用途 |
|---|---|
| `fleet56/autosupply61/seed.json` 与 `reserved.gz` | 原检索模板、历史反馈与预约摘要，二者哈希必须匹配 |
| `fleet56/autosupply61/queue.sqlite3` | 检索回执、已分配目录序号、暂存、策略状态 |
| `fleet56/autosupply61/win64.json` | 可选的 Windows 需求、导入游标与偏好，有效期届满后不再代表当前需求 |
| `fleet56/registry.sqlite3` 和既有采集状态库 | 云端归属、完成回执和停机信号 |
| 召回库、历史索引与已核实的收件 | 供反馈模块计算系列统计 |

排查时先看 `latest.json` 和 `searches` 的状态及新增量，再核对 `shelf64`、`editions`、`win64`、`jobs` 与 `done`。[monitor112.py](monitor112.py) 可从现有 `fleet56` 目录只读汇总 D112 续页、分配与回执。不同端有独立的交接进度，不能用空数据库替代原序号或历史回执。
