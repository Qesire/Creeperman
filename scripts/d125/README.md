# D125：离线分配计算与结算服务恢复

基于已合并的 D124；GCP 为当前唯一 authority，部署由用户执行。

## 复算

在仓库根目录运行（以下输出在终端，不操作节点或业务数据库）：

```sh
python scripts/d125/allocation_model.py report
python scripts/d125/allocation_model.py example
```

第一个命令只用 Python 标准库。第二个输出明确标注假设的 CPU 比较优势例题。将其 JSON
保存到项目忽略的 `work/d125/example.json` 后，用可选 SciPy 求解：

```sh
python scripts/d125/allocation_model.py solve --profile work/d125/example.json
```

项目运行时没有增加 SciPy 依赖。完整模型输入契约见
[D125_ALLOCATION_MODEL.md](../../docs/operations/D125_ALLOCATION_MODEL.md)。

## 回归与角色核验

```sh
python scripts/d125/verify.py
```

验证覆盖 D124 任务生命周期、许可成本及迁移边界，并加入分配器、观测与真实 SQLite
锁竞争恢复回归。生产行为只修改 `source_settlement.py` 和 `ledger_write_watch.py`。

在干净 checkout 构造相应角色后核验新清单：

| 角色 | 继承的角色补丁 | D125 核验清单 |
|---|---|---|
| GCP Hub / settlement | `scripts/d122/cloud-hub.patch` | `scripts/d125/hub.sha256` |
| AWS / SY2 cloud Worker | `scripts/d123/cloud-worker.patch` | `scripts/d125/worker.sha256` |
| SY2 AWS 通知桥接 | 沿用 D124 脚本 | `scripts/d125/bridge.sha256` |

角色补丁作用于干净源码；已有对应变体不能再次叠加。新清单沿用 D124 的十二个模块并
加入两项本次运行时改动。桥接源码未改，新清单用于本次整体核验。历史清单保持原值。

## 部署顺序

先部署结算恢复与低频观测，再按同一窗口的角色需求分配消费者；具体位置、保管排空、
基线证明和验收条件见 [D125_MEASURED_ALLOCATION.md](../../docs/operations/D125_MEASURED_ALLOCATION.md)。
本目录不包含远程部署器，不迁移 authority，不调整检查槽数。例题解和角色分工建议没有
自动写入线上配置，`solve` 输出的分配也不是已经实现的任务路由机制。
