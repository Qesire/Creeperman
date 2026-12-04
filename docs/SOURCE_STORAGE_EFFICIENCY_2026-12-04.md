# 原件保管与空间台账的实际开销

> 后续完成的[原件消费后回收](SOURCE_RETENTION_2026-12-04.md)已将已解析原件改为提交后释放，最后一份也可删除。本文的索引和空间计账优化继续有效；“必须有另一份原件”的副本回收条件仅描述原有保管路径。

本轮只修改仓库，部署仍由用户完成。这里的前后对照使用隔离的 SQLite 和小型真实文件，明确标记为 `synthetic_fixture`；没有抓取生产来源、修改生产账本或新增 EED。

## 已定位并修复的问题

原件保管存在三条彼此叠加的开销。`source_cache_jobs` 只有 `(job, sha)` 主键，维护时却不断按 `sha` 查询是否仍有待解析任务；该方向不能靠原主键定位，每个原件都可能扫描全部历史映射。`maintain` 又把节点全部 `present` 原件先读成 Python 列表、排序；已经选够 128 份授权后，仍对余下原件继续查询。另有独立活性缺陷：已有授权只取最早 128 项，如果这 128 项当前都 busy，后面的可执行授权不会返回。

现在为 `(sha, job)` 建立覆盖索引，为节点库存和已有授权建立与选择顺序一致的索引。新原件候选每次只载入 128 项，以真实的 `(bytes, sha)` 位置续取，选够本次响应即停；同尺寸的尾部和较小尺寸分别进行索引查找，避免 `OFFSET` 或混合排序方向导致再次扫描已跳过的同尺寸前缀。忙碌或没有另一份有效副本的对象依旧不能回收，但不会挡住后续可执行授权。128 是单次响应与内部读批大小，不是原件消费总量限制。

索引使用独立的 `source-cache-access` schema 安装，旧 Hub 升级不会因为这个改动重放全部 acquisition/review 历史。被新前导列覆盖的两个旧索引同时移除；来源、收据和保管状态不改写。

空间台账还有一条频繁 I/O：每个 `consume` 更新都重新打开、配置和关闭 SQLite。没有其他连接时，每次关闭都走 SQLite 的末连接 checkpoint 和 WAL 文件清理流程。现在每份活动 reservation 持有一条连接，现有锁串行化 `ensure/consume/trim/close`；每个更新仍独立提交，不持读写事务跨越下载或解析。正常退出、准入失败、任务异常都会关闭连接；上下文结束后拒绝再使用旧 lease。线程调用继续支持，spawn 子进程仍创建自己的 `SpaceReservations`，不把 SQLite 连接传入子进程。

`synchronous=FULL` 和 SQLite 默认自动 checkpoint 保持不变。更新失败不再提前推进 Python 侧已消费计数。原件的完整 SHA 校验、接收方持久化以及删除前再次确认保管副本的协议均保留。

## 同机前后测量

基线为 `2bcd5e5993eec94ffca4f39db47ba5f0a13ba2a5`。同一脚本、Python 3.12.16、SQLite 3.53.1，各执行三次；下表耗时和 Python 峰值取中位数。

| 场景与指标 | 基线 | 修复后 |
|---|---:|---:|
| 20,000 历史 job、1,024 原件两份副本：一次维护耗时 | 1.070553 s | 0.015887 s |
| 同次维护 SQLite VM 工作量，约数 | 61,514,000 步 | 33,000 步 |
| 同次维护 Python 峰值分配 | 633,839 B | 173,120 B |
| 同次维护返回的授权 | 128 | 128，SHA 顺序摘要相同 |
| 工程 SQLite 已分配空间 | 11,554,816 B | 13,672,448 B |
| 512 次 reservation 更新耗时 | 0.073506 s | 0.003893 s |
| 512 次更新与其进入/退出的连接打开次数 | 514 | 1 |

维护阶段耗时比为 67.38，空间台账更新耗时比为 18.88。反向索引的代价是这个样本额外占用 2,117,632 B；这是用较小元数据索引减少反复扫描，没有把磁盘增长隐藏为“空间零成本”。Python 峰值不包括 SQLite/native 内存；VM 计数以 1,000 步为粒度。

这些数字只说明对应维护路径的成本变化，不能外推为下载速度、整机吞吐或 EED 产率。尝试用 `strace` 计数 `fsync/fdatasync`，执行环境拒绝 `PTRACE_TRACEME`，因此没有声称测到同步次数。实际测到了连接数、WAL 生命周期、SQL VM 工作量和耗时；末连接 checkpoint 的机制由 SQLite 官方文档核实。

完整收据：[前测](../audit/engineering/source_storage_before_20261204.json)、[后测](../audit/engineering/source_storage_after_20261204.json)、[验证与边界](../audit/engineering/source_storage_efficiency_20261204.json)。

## 回归和复现

三组定向回归分别为 26 passed、29 passed、132 passed / 7 skipped。覆盖了真实小文件保管、安全释放、原件传输与解析、并发空间承诺、连接异常清理、跨线程调用以及旧索引升级。三个新增用例在干净 `2bcd5e5` 上确定性失败：反向查找扫描历史、前 128 份 busy 授权饿死后续授权、连接在 payload I/O 开始前已被关闭。原生 Windows 结果以最终合并提交的 CI 为准。

同一脚本可以分别指向旧 checkout 和新 checkout：

```bash
PYTHONPATH=/path/to/baseline/src python scripts/benchmark_source_storage.py \
  --label baseline --out work/storage-before.json
PYTHONPATH=src python scripts/benchmark_source_storage.py \
  --label current --out work/storage-after.json
```

输出路径必须尚不存在。脚本只建立临时工程对象，结束后清理；不会访问 publisher URL。

## 采用的成熟机制

- [SQLite Query Planning](https://www.sqlite.org/queryplanner.html)：按实际查询方向设置覆盖索引，让过滤和排序使用同一个索引。
- [SQLite Row Values / Scrolling Window Queries](https://www.sqlite.org/rowvalue.html)：按上次位置继续读取，避免 OFFSET 随历史增长。这里的大小降序、SHA 升序使用两次明确索引查找实现同样的有界续取。
- [SQLite WAL](https://www.sqlite.org/wal.html)：核实末连接关闭触发 checkpoint/清理、自动 checkpoint 与长事务的边界。连接复用保持短事务和完整同步，不通过关闭持久化换取速度。

升级使用既有服务停止/启动流程即可；自动补充的是索引，没有运行旧源库的正文紧凑迁移，也不需要重采或重新解析原件。
