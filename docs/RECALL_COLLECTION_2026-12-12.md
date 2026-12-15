# 历史线索增量收集

`python -m creeperman.recall_collection` 从已解析结果和外部批次读取观察，在单独的 SQLite 库中建立可追溯的候选索引。该命令以只读方式打开中心队列、冻结基线及已审账本。它不提交竞赛结果，也不将线索写进年度主表。

## 运行方式

```sh
python -m creeperman.recall_collection --node /path/to/node.json --state /path/to/recall --max-mib 384 --reserve-mib 3072
```

- 外部数据放在 `<state>/inbox/<digest>.jsonl.gz`。文件名中的 SHA-256 对应解压后的逐行 JSON 原始字节。每行至少保留 `hostname`、`source_url`、原件 `sha256` 和 `locator`。保持原始日期、角色和版本字段，并用 `year_basis` 解释候选年份。独立材料可先加 `--inbox-only`。
- 外部批次传入的整数 `year` 是用于查差的年份线索。光盘成员写入年、目录年份、条目更新时间和刊期可以互不相同。单列 `year_evidence_for_target=false` 与来源日期，避免把载体年份解释成网页抓取年份。对于中心原始解析结果，读取器只有在目标年字段有相应绑定时才保留年份。未定年的记录不向六年扩展。
- 对于离线工作端，可以用 `--jobs /path/to/jobs` 读取留存清单。不传 `--node` 时只收集观察，不计算冻结基线差集。
- 已提交的输入按内容摘要复用。相同摘要不同任务分别记录来源。流式读取最后一步的字节数、SHA-256 和计数校验如失败，该文件整体回滚。失败记录进入一小时重试队列。每轮优先处理外部文件和小文件，单个大文件可以超过轮次预算，磁盘预留仍生效。

## 核对与导出

`run.json` 给出最近一轮的读取量、排队量、失败数及耗时。`latest.json` 记录基线标识、已审修订号、快照文件名及压缩文件哈希。输出目录保留最近三次生成的候选快照，SQLite 原观察与外部输入保留。

- `unreviewed_year` 指同主机同年在 B、A 中均未找到的待判项。
- `undated_or_other_year` 指未能定位至六年某一年、且该完整主机在 B、A 六年中均未出现的线索。
- `known_keys` 只影响查差清单。原观察仍保存在 `sightings`。格式异常的主机名以空索引键留存原始载荷。
- `conditional_eed_by_year` 用冻结模型按后缀折算，假设相应候选全数收录。`qualified_eed` 始终为空。

按主机回溯原始观察时读取 `SELECT digest,seq,y,payload FROM sightings WHERE h=?`，用 Python 的 `json.loads(zlib.decompress(payload))` 还原各行。中心结果还可用 `result_sha256`、`record_line` 在原始结果包中定位。需要确认精确的外部批次时，以 `digest` 和 `seq` 复取解压后从 1 起算的行。

## 采集与调度回归

HFS 保留分区、文件标识与数据分支，ISO 视图缺少根目录记录时继续尝试独立的分区。中心同一工作端的同一请求仅允许一份扫描在途，已完成请求仍由原回执幂等重放。空扫描约四秒后在让出写锁的位置保存当前目录和成员，下一请求在新的权限、容量与租约状态下继续。此时间预算不包含排队等锁和单个慢操作的时间。

线上入口分批读取变更、文档、角色与重检任务。单批 16 项，存在后续游标时连续处理。常规离线调用保留默认的 512 项。工作端使用模块限定的入口，确保原件检查与调度代码捕获同一组异常类型。

```sh
python -m pytest -q tests/test_recall_collection.py tests/test_recall_retained.py tests/test_intake_quantum.py tests/test_claim_continuation.py tests/test_source_claim_inflight.py tests/test_source_worker_entrypoint.py tests/test_source_media.py tests/test_source_hfs.py
```


当一次普通申请因容量跳过任务时，下一次新申请先探测一份本机已持有的完整原件。这个探测不包含只有检查进度而没有完整原件的任务。即使探测结果为空，也回到普通申请。未完成的原始申请继续使用原有的请求标识。工作端和中心需要同时运行支持该功能的版本才能完整生效。

## 芬兰登记日数据

本机脚本 `scripts/recall_fi_register.py` 只取 Traficom 公开的 Name 与 GrantDate。新抓时指定空的来源目录并添加 `--fetch`。重放保存的分页时省略该选项。接口列出组织名下仍在公开清单中的 .fi 域名。记录使用带时区的原日期，仅生成授予年一行，不向未来外推，也不补 www。

```sh
python scripts/recall_fi_register.py --source work/fi --inbox work/recall/inbox --baseline /data/merge261121-3 --model /data/equivalent_english_domain_calculator/q2_tld_top_langs.json --audit audit/baseline_summary.json --cache work/baseline-index
```

在已安装 Creeperman 的环境中执行。离线重放要求来源目录包含 sources.json 和各页原始 JSON。逐页核对 URL、摘要、计数、下一页位置、时区、标签和重复项。失败时不发布批次。按六年基线预筛后，把压缩批次交给 recall_collection 复核基线和最新已审账本。原始 Name 是标签，构造键时保留 raw_field 并添加一次 .fi。每项标为 registration_date，未裁定网站存在与否。

## 旧光盘的异常目录

ISO 主目录树缺少父目录项时，PyCdlib 的默认查找可能跳过首个真实成员。原始查找报路径不存在才尝试逐段匹配原始字节，需要命中被跳过的位置。仍记录损坏目录，保留原始物理区间，不推定完整覆盖。版本切换需验证 HFS 助手的环境和心跳。

```sh
python -m pytest -q tests/test_recall_fi_register.py tests/test_source_iso_missing_parent.py
```
