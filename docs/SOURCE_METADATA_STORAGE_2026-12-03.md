# 来源元数据存储与扫描优化

本次修改针对用户报告的旧版 `862ec1b` 来源库增长和已经耗尽的发现队列。这里只修改仓库；没有连接生产库，没有新发起来源请求，也没有新增合格 host-year 或 EED。实际来源选择仍服从 [当前来源范围与关闭记录](CURRENT_EVIDENCE_AND_DECISIONS.md)。

## 已确认的成本

旧 `Frontier.observe` 把同一规范化 JSON 完整写入 `resources.body` 和 `observations.body`。资源身份与独立出处本来就需要分开保存，但两者不需要各复制一份正文。用户报告的 283,692 个资源、289,495 条观察不能视为同等数量的可消费来源；来源候选当时只有 222 个。

文件描述还有一条独立的查询热点：候选分类逐个查询来源节点、详情任务和父目录记录，即使对象是明确的 JPG 附件。旧网页复用在索引已经追上后，仍对全部 `reused_local` 任务检查快照是否过期。这些操作没有请求新的原件，却占用磁盘、解析和数据库时间。

## 当前实现

`source_metadata_payloads` 以 SHA-256 识别**原样 JSON 字节**，每份 payload 只保存一次。`source_resource_refs` 保存资源当前展示版本与排序；`source_observation_refs` 保存每个 `parent / resource_id / locator` 的独立出处。不同版本、不同父响应和不同定位仍然存在；两个出处恰好引用相同 JSON 时，只共享正文。

`resources` 与 `observations` 保留原列名的 SQL 视图。只读 SQLite 工具、导出、文件 precheck 和 witness 查询可以继续使用原查询。通过新 `Frontier` 连接进行的兼容 INSERT/UPDATE 也有对应触发器；主写入路径直接批量更新引用表。大 JSON 使用普通 rowid 表，小引用与来源边使用 `WITHOUT ROWID`，避免大正文进入聚簇索引的内部节点。

`observe_many` 按内存批次写入，默认每批 512 行；这只是内部写入颗粒，不限制一个来源的总行数或采集数量。同一响应的父目录与来源上下文只查询一次。明确的非源附件仍保留 raw、资源、观察和出处，只跳过无意义的工作节点和候选查询。资源类型计数以小型计数表维护，状态查询不再为此解析全部 JSON。

原件完成解析后保存 `source_document_parses`。相同 SHA、来源 URL、格式的再次导入直接复用结果；若实际正文已丢失，显式重新提供该正文可以恢复存储。原先只有原件、没有完成标记的输入仍可处理，不把原件留存等同于解析完成。

网页复用新增 URL 变化队列。文档新增、替换、移除及正文可用性变化只触发受影响 URL 的重查；空闲 tick 不再扫描全部已复用任务。新增文件候选仍使用既有的增量 feed，未知解析格式保留阻塞理由，后续新 witness 可以使其重新进入描述流程。

## 旧生产库的停机迁移

**新库默认使用紧凑存储；旧库不会在服务启动时自动全量重写。** 旧库在显式迁移前仍使用原布局，同时可获得批量写入、父上下文缓存和网页增量更新的改进。

所有读写该来源库的源服务停止后，用当前 `node.json` 的同一个 `source_db` 设置 `CREEPERMAN_SOURCE_DB`，并给 `CREEPERMAN_SOURCE_BACKUP` 指定一个尚不存在的备份文件。然后执行：

```bash
python -m creeperman.source_storage measure \
  --db "$CREEPERMAN_SOURCE_DB" \
  --out work/source-storage-before.json

python -m creeperman.source_storage compact \
  --db "$CREEPERMAN_SOURCE_DB" \
  --backup "$CREEPERMAN_SOURCE_BACKUP" \
  --vacuum \
  --out work/source-compaction.json
```

迁移先根据实际 JSON 字节、键字节、行数及数据库页数估算临时空间，包括引用表复制、WAL、可选备份和 VACUUM；空间不足时，在复制前结束。备份使用 SQLite backup API，并拒绝覆盖旧文件。不要用只复制主 `.sqlite` 文件的方式代替一个仍可能带 WAL 的数据库备份。

备份在校验后以不截断的可写句柄执行 flush/fsync，兼容 Windows 的句柄权限要求；发布新的备份目录项后，POSIX 还会同步父目录，然后才允许源库继续迁移。

复制、表与视图切换、逻辑校验处于同一写事务内。提交前逐表核对 `bodies`、`attempts`、`resources`、`observations`、`documents`、`edges`、候选、witness 和人工决定的行数及逻辑 SHA-256。原始 BLOB 按块读取核对。失败会回滚到原表；正常提交把校验收据写入 `settings`，并输出完整报告。若已有自定义元数据触发器或索引，命令会保留原库并指出需要检查的对象。

`--vacuum` 在已验证事务提交后回收空闲页。如果这一步中断，紧凑库已经可以读取；关闭遗留读连接后，可以对同一库再次运行 `compact --vacuum`，完成空间回收。再次运行时为 `--out` 使用新报告名，并省略已经完成的 `--backup`，避免覆盖旧备份。

**SQL 读取兼容不意味着旧二进制写入兼容。** 迁移后应统一使用包含该功能的新版本。`862ec1b`、`38c8f65` 的旧 `resources` UPSERT 不能继续向视图写入；若要回退这些版本，应在停止服务后恢复迁移前的 SQLite 备份。

## 批级业务指标

Catalog 在唯一 HTTP attempt 提交时写一次 discover 指标，包括真实请求、收到的字节、新候选和观察数。Pages 的 HTTP receipt 写 download 指标；完整原件解析提交时写 parse 指标。指标与业务写入在同一事务，解析回滚不会留下虚假的成功计数。旧原件补建完成记录进入历史统计，不据此生成当前来源获取速度。这里的 `sources_discovered` 与 `parsed_sources` 都不表示合格年度网站，更不表示净 EED。

## 可复现的结构样本结果

[基准脚本](../scripts/benchmark_source_metadata.py) 生成明确标记为 `synthetic_fixture` 的 IA metadata schema：10,000 个文件描述，其中 9,900 个 JPG、100 个 CDXJ。提供者响应由本地函数返回，不访问网络。两次运行使用同一机器、Python 3.12.16、SQLite 3.53.1；原始响应 1,280,207 字节、SHA-256 完全一致。完整数字见 [工程收据](../audit/engineering/source_metadata_storage_20261203.json)。

| 指标 | `38c8f65` | 当前改动 |
|---|---:|---:|
| 摄取耗时，单次测量 | 1.8371 秒 | 0.8634 秒 |
| SELECT trace 次数 | 20,512 | 157 |
| SQLite 已分配空间 | 25,616,384 字节 | 15,396,864 字节 |
| 保存的规范化 JSON 字节 | 12,621,644 | 6,310,822 |
| 资源 / 观察 | 10,001 / 10,001 | 10,001 / 10,001 |
| 候选 / 工作节点 | 101 / 101 | 101 / 101 |

该样本的分配空间减少 39.89%，单次耗时比为 2.13。SELECT 的下降来自上下文复用；SQLite trace 的 INSERT 总量包含触发器派发，不能把它当作独立磁盘写次数。单次受控结果不能预测生产机器吞吐，也不能证明新增来源质量。

同结构旧库的独立副本完成 `compact --vacuum` 后，从 25,616,384 字节变为 14,565,376 字节，耗时约 0.675 秒；逐表逻辑指纹全部相同。这是小型迁移样本，不是对用户 1.04 GB 生产库的实测或空间承诺。

可以用同一脚本、不同 checkout 的 `PYTHONPATH` 重做对照：

```bash
PYTHONPATH=/path/to/baseline/src python scripts/benchmark_source_metadata.py \
  --out work/source-metadata-baseline --label 38c8f65

PYTHONPATH=src python scripts/benchmark_source_metadata.py \
  --out work/source-metadata-current --label current
```

输出目录必须不存在。回归覆盖旧 `862ec1b` 表结构、兼容 SQL 读取与更新、独立 witness、复制和校验阶段失败回滚、低磁盘预检、不可覆盖备份、解析幂等、批级指标回滚以及正文移除后的网页任务重开。测试样本与生产台账分离。

## 参考的成熟实现

- [Heritrix `BdbContentDigestHistory`](https://github.com/internetarchive/heritrix3/blob/3892c17b56c409c10e46eb0951ca18296d3d31f2/modules/src/main/java/org/archive/modules/recrawl/BdbContentDigestHistory.java)：读取了按内容摘要加载、保存历史的实现，文件 blob 为 `0c96995fcffbd85c9d98dcfedd81b14e62e98864`。这里采用内容身份与独立出处分开的思路；没有照搬其 BDB 延迟写入配置，也没有根据摘要删除证据。
- [OutbackCDX `Index`](https://github.com/iipc/outbackcdx/blob/1f6ec7b8690a60fe70eb765fa226b9e4d2044083/src/outbackcdx/Index.java)：读取了 `WriteBatch`、同步提交、分批升级以及递增序列入口，文件 blob 为 `83552a406e1d16573e8f81051f9bfac48d3d9a0f`。这里采用批处理、增量游标和明确迁移边界；没有引入 RocksDB 或重新规范化 hostname。
- [SQLite `WITHOUT ROWID`](https://www.sqlite.org/withoutrowid.html) 明确区分小型复合键记录与大正文的适用情形；[INSTEAD OF trigger 文档](https://www.sqlite.org/lang_createtrigger.html#instead_of_triggers) 说明了视图写入和 changes 计数边界。因此核心批写直接操作引用表，不依赖视图触发器的 `rowcount` 判定是否新增 witness。

上述组件只作官方源码与文档核查，没有宣称运行过这些上游工程。实际保存一致性、查询数量和体积变化由本仓库回归与工程样本分别验证。
