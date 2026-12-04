# 原件解析的重复计算与输出开销

本轮只修改仓库。以下测量使用隔离的 `synthetic_fixture`，没有下载生产原件、改变来源资格或增加生产 EED。既有 AUK、Parquet、ISO、ARC 等适配器继续使用原来的格式与证据合同。

## 已定位的开销

对完整 `parse_to_file` 路径运行 100,000 行 AUK 的 `cProfile`，发现同一个 URL 被解析两遍：`_csv_records` 先核对 AUK 的 domain 与 URL，再由 `_row_records` 再次调用 `url_host`。本次 profile 中，200,000 次 `url_host` 调用累计约 3.236 秒；每行八位日期调用 `strptime` 的 `capture_date` 累计约 1.509 秒。整个带 profiler 的运行是 9.409 秒；这些包含嵌套调用的累计时间不能相加，也不作为正常吞吐测量。

结果写出还有两项重复开销：每一行都把相同的原件摘要、来源 URL 和来源定位重新序列化；每一行都复制完整进度计数，即使五秒回调间隔尚未到期或根本没有进度监听者。

## 实际改动与边界

- **AUK 复用当前行已经验证的 hostname。** `_csv_records` 仍先验证 domain 与实际 URL；只有这一内部调用可以把验证结果传给 `_row_records`。源记录中的额外字段不能提供这个快捷凭据。错误端口、domain 不匹配、Common Crawl 排除和日期错误继续按原顺序产生相同拒绝原因。
- **八位日历日期使用 Python 原生 ISO 解析。** 仍先要求精确的八个 ASCII 数字，再调用 `date.fromisoformat`。失败时退回原 `strptime` 路径，保留既有拒绝记录中的诊断文本；没有从文件名或元数据标题推断年份。
- **编译固定 JSONL 包装。** 原件 identity、来源 URL、来源定位和三种 record type 的固定片段每个原件只序列化一次；每行的动态 record 仍通过同一个 `canonical` 编码器。所有键排序、换行、非 ASCII、浮点、特殊浮点和大整数行为保持一致。没有采用另一个 JSON 编码器重新定义结果身份。
- **只在实际发布进度时复制计数。** 没有监听者时不为逐行输出读取计时器；五秒回调节奏和强制的输入验证、输出完成状态保持不变。ISO 卷元数据仍先进入 manifest，与是否有监听者无关。

这些变化不减少输入行、输出行或证据字段，也不对记录做有损抽样。Parquet 的已有列投影、4096 行内存批次、单线程 Arrow 读列，以及 TAR 单成员暂存继续保留；本轮没有把这些既有能力重复列为新实现。

## 匹配条件下的完整解析测量

[脚本](../scripts/benchmark_source_processing.py) 从指定 Git revision 读取旧的 `source_packages` / `source_execution` 两个模块，再与工作树交替运行。其他代码、Python、依赖和原件字节相同。每个来源运行三轮，先后顺序交替；计时覆盖原件完整校验、解析、JSONL 写出和 `fsync`，不包含 fixture 创建与代码载入。每轮输出另做完整 SHA-256 检查。

最终对照基线为 `1eda240`，已经包含远端新增的 AUK tuple framing 修复；本轮优化在合并该提交后重新运行。Python 3.12.16、Linux。本地文件系统缓存可能为热，不能用这组结果推算冷盘、网络获取或整套生产系统吞吐。[合并后完整记录与代码摘要](../audit/engineering/processing_efficiency_merged_20261204.json)。较早对 `2bcd5e5` 的测量保留在[初轮记录](../audit/engineering/processing_efficiency_20261204.json)，不把初轮代码摘要改成合并后的身份。

| Fixture：各 100,000 行 | 原件字节 | 原版中位秒数 | 当前中位秒数 | 同工作量速度比 |
|---|---:|---:|---:|---:|
| AUK 短正文 | 8,115,628 | 3.3700 | 2.5336 | 1.330× |
| AUK 长正文 | 416,115,628 | 5.4360 | 4.3883 | 1.239× |
| Parquet 元数据投影 | 959,084 | 2.7180 | 2.2155 | 1.227× |

三种 fixture 的各轮旧、新输出 SHA、字节数、统计、日期 profile 均完全相同。这里的行数与 fixture 核心年日期数量不表示唯一 hostname-year、资格裁定或生产 EED。AUK 长正文的改进较小，因为仍须逐字扫描 CSV 分隔与引号并消费整份输入；没有通过跳过正文区的语法验证获得加速。

复现命令（输出文件应尚不存在）：

```bash
PYTHONPATH=src python scripts/benchmark_source_processing.py \
  --reference 1eda240 \
  --rows 100000 --repeats 3 \
  --out work/source-processing-comparison.json
```

本地针对性回归 **169 passed / 7 skipped**；七项为 native Windows sharing semantics，需由 Windows CI 验证。新测试覆盖真实 AUK 的单次 URL 解析与隔离诊断、全部 provenance 字段组合、不同 record type、Unicode、浮点和大整数的完整输出字节一致性。额外为调度聚合补充了固定 seed 的 1,000 步混合写入/更正/删除对照，每一步均与原始收据的 COUNT/MAX/JOIN 结果核对。

## 成熟实现的使用与核查

- 使用 [Python `date.fromisoformat`](https://docs.python.org/3/library/datetime.html#datetime.date.fromisoformat) 的原生日历解析。其八位 basic ISO 支持自 Python 3.11 起提供，与本项目最低版本一致；类型和年份语义仍由本项目入口明确约束。
- 保留 [Apache Arrow `ParquetFile.iter_batches`](https://arrow.apache.org/docs/python/generated/pyarrow.parquet.ParquetFile.html#pyarrow.parquet.ParquetFile.iter_batches) 的列投影与批次边界，避免为小幅 Python 层优化改变大原件的内存需求。
- 参考 [orjson `Fragment`](https://github.com/ijl/orjson#fragment) 的已序列化片段复用方式。此处复用的是我们自己通过现有 `canonical` 生成的固定片段，不接受外部未校验 JSON；没有引入 orjson 依赖，也没有改变历史结果摘要所依赖的数字或字符编码规则。

