# 本机档案流水线的运行与实测

现有原件分三条路径处理。已落盘的光盘镜像可以直接取成员；已经取过的远端扇区可以从 Range 缓存恢复；现成的 CDXJ 可以在本机完成投影、年度差集和待审原行导出。最后进入来源裁决和 `settle --reviewed`。竞赛操作仍用已有预算、既定范围和累计审核账本，处理吞吐与新增 EED 分别记录。

## 执行入口

| 手头的输入 | 可以直接执行的操作 |
|---|---|
| 本地 ISO 或受支持的 BIN/CUE | 安装 `.[media]`，用 `python -m creeperman.media_reader --local "$IMAGE" --source-id "$SOURCE" --origin-family "$FAMILY" --member "$MEMBER" --out "$OUT"`。BIN 另加 `--cue "$CUE"`。当前 CUE 支持同名 BINARY、单轨 MODE2/2352、INDEX 01 从零开始；访问的 XA 扇区必须为 Form 1。 |
| 以前取得的 Range 缓存 | 将上式的 `--local "$IMAGE"` 替换为 `--url "$URL" --cache "$RANGE_DB" --size "$PHYSICAL_BYTES"`，使用原块大小。默认只读缓存；缺块会记为未完成。已有授权窗口内，可以显式给 `--allow-network`、累计请求和字节上限。 |
| 已提取的 HTML 与映射 | `python -m creeperman.media_mapping` 沿用原件 manifest、mapping member 和已冻结的 scope；观察、待审项及输出摘要在写入时累计。 |
| 本地 CDXJ 和冻结 B/A | `python -m pip install -e ".[local]"`。使用 `python -m creeperman.local_node --config work/node/node.json` 的 `init`、`run-local` 和 `export` 子命令。已有同一来源的目录可用 `run-directory` 自动分批导出和续跑。生产服务可继续用 `submit`。完整参数见[本机部署手册](LOCAL_NODE_DEPLOYMENT.md)。 |
| 一批已经裁决的证据 | 照常运行 `creeperman settle`。默认在输出目录的同级 `.creeperman-cache/baseline` 建立可复用索引。希望与本机 Hub 共用索引时，传入 `--baseline-index "$NODE_STATE/baseline-index"`。 |

整目录运行示例见下。目录的直属 `*.cdxj`、来源和审核快照在首轮固定，后续按持久收据恢复。输出目录包含编号待审队列、各批收据和终态 `complete.json`。

```sh
python -m creeperman.local_node --config work/node/node.json run-directory \
  --directory "$CDXJ_DIR" --source-id "$SOURCE" --origin-family "$FAMILY" --out work/review-batch
```

`run-local` 与 Temporal 的显式单批接收同一来源的 1–8 个分片，每片最多 16 MiB。整目录入口还会对大量小文件自动合批，最多 512 份、合计至多 16 MiB。小批直接处理，大批可以复用进程池。重提同一任务时读取持久收据。更换累计台账后，已校验的分片投影仍可复用，中心对新台账重新选取原行。每条待审原行保留来源、物理行号、捕获字段与原件摘要。

## 本地静态资产验收

500 条/秒用新输入衡量。每轮在独立目录放入 500 个不同主机，分散在有序的百万条合成年度基线中，相邻的基线键夹住待查键。合成既审台账含 487 个不同主机。每个输入都应导出，脚本在新进程运行正常 `run-directory`，计时至持久收据和队列写完、进程退出。随后逐行核对原始 URL、主机、年度、原件 SHA-256、物理行号及待审状态。新批之间只复用年度索引，输入投影和收据复用都不能计入成绩。

| 工作量 | 首批含建年度索引 | 索引就绪后中位耗时 | 就绪后最慢一批 | 核验后的输出吞吐 |
|---|---:|---:|---:|---:|
| 同一逻辑核，1 文件 × 500 行，10 个新批次 | 0.907 s | 0.246 s | 0.327 s | 1,939 条/秒 |
| 同一逻辑核，500 文件 × 1 行，10 个新批次 | 1.325 s | 0.524 s | 0.579 s | 951 条/秒 |
| 对照 `ec50d06`，500 文件 × 1 行，3 个新批次 | 10.541 s | 9.269 s | 9.745 s | 53 条/秒 |

在大分片测试中，16 个合成分片共 1,048,576 行、228,322,319 字节，其中约 1% 需要导出。四个逻辑核，每轮使用新节点状态，三轮中位 3.921 秒，即 **267,405 输入行/秒、55.53 MiB/秒**。逐行核对的 10,486 条待审证据和 16 条隔离均符合预期，三轮输出 SHA-256 与对照相同。该测试用 10 万条年度基线及空既审台账。单独测光盘树时，32,896 个条目的相同清单从 112,401 提升到 148,158 条目/秒，峰值 RSS 从 54.27 降至 19.84 MiB，实际读取 1,581,056 字节目录数据。

500 条与百万行两组在 Linux、CPython 3.12.14、DuckDB 2.0.1 上运行，输入、临时文件、快照及输出均在 ext4 虚拟块设备上。允许操作系统使用页缓存，来宾系统未暴露底层介质类型。测试不包含网络拉取、来源资格裁决或竞赛结算。独立批次的逐次耗时、字节数与输出摘要见[机器测量记录](../audit/local_static_scan_performance_20261201.json)。

下面的命令把原件、节点状态、临时文件与导出放在指定卷。两个 500 条测试分别运行首次建索引的一批和其后十个不同的新批，`--check-target` 会在任一就绪批次低于 500 条/秒时返回失败。在生产节点上可先用 `prepare-baseline` 准备已挂载的年度 TXT。在 Linux 以外的平台运行基准时省略绑核参数 `--one-cpu`。

```sh
python scripts/benchmark_static_assets.py --work-dir "$SSD_WORK" --files 1 --one-cpu --check-target
python scripts/benchmark_static_assets.py --work-dir "$SSD_WORK" --files 500 --one-cpu --check-target
python scripts/benchmark_static_scan.py --work-dir "$SSD_WORK" --workers 4 --runs 3
python scripts/benchmark_iso_inventory.py --work-dir "$SSD_WORK" --runs 5
```

完整遍历本地 ISO 时，`python -m creeperman.media_reader --local "$IMAGE" --walk-local --source-id "$SOURCE" --origin-family "$FAMILY" --out "$OUT"` 会生成带路径、字节数和原始目录日期的 `inventory.jsonl`，并在清单中记录条数与摘要。需要抽取正文时可同时传入 `--member`。目录条目、CDXJ 输入行和最终审核通过的主机年度分别计量。

## 改动减少了哪些工作

- Range 读取在单次逻辑读取的范围内合并连续缺块，每次最多 1 MiB。遇到已有块或剩余预算不足即缩短请求。线上续读核对资源 URI、强 ETag、Content-Range 和实际字节，保留每个物理请求的收据。公共服务的限速、冷却与预算所有者继续生效。[HTTP Range 语义](https://www.rfc-editor.org/rfc/rfc9110.html#name-range-requests)
- 有序年度 TXT 首次建索引时逐行规范化，检查排序、唯一数和全年 SHA-256，给约 64 KiB 的行对齐块记录末键和摘要。索引复用绑定本地文件身份与冻结年度摘要，命中的原件块仍验哈希。中心对有 TXT 且单年不超过 512 行的稀疏查询用此索引，较大输入和只有 Parquet 的年度沿用 DuckDB 的批量差集。512 是当前路由参数。并发冷建共享同一年度锁。
- 边缘端按原件 SHA 与解析器版本复用投影，隔离记录流式写入。中心用一次按分片和行号排序的连接回读所需证据；键哈希、待审原行和大队列导出分批处理。小队列继续使用原有单对象收据，大队列保留有序分片与总摘要，缺件或校验失败时不发布导出文件。
- `source_pages` 把新增、修改或删除的文档 ID 记在 SQLite 变更表。重开旧库时补建一次索引，以后只归一化变更文档的 URL。查询已排队页面时核对正文存在性和版本；冲突、撤回或替换会更新任务绑定并保留旧出处。
- 本地内容寻址存储对已有同名对象核查长度和 SHA 后直接复用；复制时边写边验，JSON 清单可从本地对象直接读取。不同路径的可变文件与归档对象保持独立。投影并行使用本机进程池，公共档案请求仍由对应 provider 的所有者执行。[Python 进程池](https://docs.python.org/3/library/concurrent.futures.html#processpoolexecutor) · [SQLite 事务提交](https://www.sqlite.org/atomiccommit.html)

## 同一输入的对照

参照版本为 `629dca2`。以下各行有各自的工作负载，倍数不能相乘。测试使用 Linux 和 CPython 3.12。冷建或冷读表示该应用索引或缓存尚未建立，文件系统可有页缓存。

| 输入与计量范围 | 对照 | 本次实现 | 一致性或适用条件 |
|---|---:|---:|---|
| PC Press 实际缓存中的 3.75 MiB 连续区间，离线重放 HTTP 206 | 15 次 Range | 4 次 Range | 两边拼出相同的 3,932,160 B；热读均为 0 次。实际广域网延迟未测。 |
| PC Press 可完整恢复的 24 份 HTML、2 份目录索引，合计 153,215 B | 61.8 ms | 63.3 ms | 5 次交错，均为 75 条映射、726 条观察、116 条待审；3 份 JSONL 逐字节相同。小样本未见解析速度收益。 |
| 合成六年基线 360 万 host-year；480 条既审、64 条本批记录，完整结算 | 4.340 s | 首建 2.439 s；热结算 0.088 s | 3 次热运行中位；8 份结算输出逐字节相同。独立重复同一脚本得到 4.377 → 0.091 s，两次暖结算加速为 48–49 倍。 |
| 合成单年 100 万主机，Hub 查 4 个键 | DuckDB 全扫 98.23 ms | 首建 729.04 ms；热查 6.72 ms | 5 次交错中位，3 个命中相同；热查读 196,623 B 原文和 34,454 B 索引。 |
| 同一批 240,004 行，经真实回环 Temporal 服务从提交到取得收据 | 旧版单 Worker 3.337 s | 新版四进程 1.240 s | 3 次冷任务中位，约 2.69 倍；重提中位 70 → 41 ms。逐轮完整收据摘要相同。 |
| 合成 4 分片、240,004 行、21,315,724 B。从分片入库到待审收据 | 新版单进程 2.091 s | 新版四进程 1.256 s | 同一批重提 0.032–0.033 s。两种进程数和回环 Temporal 均得到相同的 24 行待审、4 行隔离及同一收据。 |
| 合成 192 页 × 192 链接的媒体映射，整进程 RSS 三轮中位 | 60.38 MiB | 20.75 MiB | 输出 36,621,854 B，三份文件摘要相同；墙钟中位 1.639 → 1.501 s。 |
| 本地目录含 20,000 条合成 HTML 元数据及 20 个任务，重启后复用 | 503.4 ms | 0.532 ms | 5 次暖跑中位。一次新增 1 行时，归一化调用从 40,002 次降至 1 次，任务绑定相同。 |
| 重复发布同一 64 MiB 本地对象 | 写 64 MiB，173.95 ms | 写 0 MiB，98.05 ms | 5 轮中位，每次仍读取来源和已有对象核对 SHA。 |
| 6 万个残差键、18 万条原行，中心结果游标的 Python 堆峰值 | 19.00 MiB | 1.69 MiB | 相同键摘要和行数；该数字不包含 DuckDB 或解释器的原生内存。 |

目录恢复另以仅安装 DuckDB 的环境实测。17 个合成分片合计 374,017 行，第一批收据发布后强制终止进程组。重跑保留第一批队列的摘要与修改时间，补齐第二、三批，共导出 17 条待审原行。第三次运行复用三份批次收据。默认大队列阈值另以 512 MiB + 1 字节核验，分成两件后可导出相同的总摘要。

实际缓存还重放了一个有留存历史收据的四成员批次，53 条观察、75 条映射与 75 条审核项逐字节吻合。本次工程测量没有产生新裁决。竞赛累计及剩余来源以[当前证据总表](CURRENT_EVIDENCE_AND_DECISIONS.md)为准。完整生产年度基线与当前私有审核台账未在本轮机器上联跑。

## 在同一台机器复现对照

在当前检出根目录执行，旧源代码只读，基准在临时目录生成输入与结果。媒体基准在支持 `resource` 的平台报告进程 RSS。

```sh
git worktree add --detach ../Creeperman-before 629dca2
python scripts/benchmark_baseline_index.py --reference-src ../Creeperman-before/src --hosts-per-year 600000 --repeats 3
python scripts/benchmark_media_mapping.py --compare-src ../Creeperman-before/src --pages 192 --links 192
```

已有本机 Temporal CLI 时，还可安装 `.[worker,local]` 后在同一台机器重放提交与确认。两个服务均监听回环地址，首次耗时从 Worker 就绪后开始计。比较两次输出中的 `receipt_sha256`。

```sh
python scripts/benchmark_local_node.py --temporal-cli "$TEMPORAL_CLI" --checkout ../Creeperman-before
python scripts/benchmark_local_node.py --temporal-cli "$TEMPORAL_CLI" --checkout .
```
