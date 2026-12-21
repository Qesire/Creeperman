# D140 期刊适配器升级与元数据复核

## 为什么会在第一个 HTTP 200 后停止

D112 搜索页证明馆藏可供核查。Worker 仍须用同一条目的 IA 元数据选出可读原件。原版在 D139 的 `fetch85` 中要求文本尺寸严格大于 2,000 字节。公开且具备 SHA-1 的短件也会被拒绝。另一类失败来自同一刊期在搜索结果与原件元数据中的不同表示。旧代码把两类失败、访问限制、内容校验错误都汇报为 `invalid_or_restricted_edition`。

升级后的 Worker 复用已解析的元数据，把具体原因写入 `attempts.reason`。诊断不增加请求，不把原件、标题或异常文本写入错误码。查看失败率时分别统计 `periodical_ocr_*`、`periodical_publication_*`、`periodical_restricted`、`periodical_collection_excluded` 和服务方返回的 HTTP 状态。一次尝试、一个原件、一条待查主机年和一笔净 EED 要分别计数。

## 当前规则

* D112 的选择条件和目录见证保持不变。新任务允许大于零且小于 6 MiB 的公开 `_djvu.txt`。保留集合、私有状态、文件名唯一性、长度、SHA-1、其他声明摘要及实际授权边界的检查。若有多个候选，仍取满足条件的最大文件。短件可能完全没有网址，必须按后续补证结果评价该系列。
* 定年必须绑定同一条目的搜索记录和真实 `metadata.date`，检索年限为 1996–2001。可匹配 `23-Feb-1999`、`8/15/00`、`2000/04` 等格式。两位年份必须与目录四位年份的末两位一致，月日顺序由同条目的完整日历日期消歧。
* `2001-04-00` 可以与该条目搜索时的 `2001-01-01T00:00:00Z` 对应。原件只给出月份，回执保留 `2001-04-00`、`date_precision=month` 和 `date_missing_parts=true`。不会据此补出 1 月 1 日或 4 月 1 日。明确日历日冲突、跨年区间、无效日历和非零时差不会由新增规则放行。
* 任务书正文第 45–47 和 195–196 段区分出版日期与网站存在证据。普通刊物引用保留原始字节位置与出版年，输出 `observed_year=null` 和 `year_evidence_for_target=false`。若有带权威出处、明确年据和精确主机名的目录条目，另走[逐条目录认证](D140_PUBLISHER_DIRECTORIES.md)。单独的文字提及不能直接变成网站年。

## 版本、回放和升级

Worker 继续使用 `periodical` 能力。主控与 Worker 使用同一升级包时，`native.versions(["periodical"])` 同时公布两个适配器。旧键 `periodical` 对应 `84e1eb73cd7e6d2fdbe62616e63a78e0807ff8ecc7c489f5bd683ddd6a6d8bf0`，新键 `periodical-v2` 对应 `native.version("periodical")`。升级主控、回执消费端和 Worker 后再迁移已有任务。旧 Worker 只接收匹配旧版本的任务。新提交的任务自动使用 v2，旧回执继续按照原始 ID 校验。原有任务若已预约同一物件，不因适配器变更自动重发。

离线重放需要一份 JSON 数组，每项含原始 D112 `edition` 字段。也可以使用含 `examples` 数组的诊断导出。元数据目录中按 `<identifier>.json` 保存原始响应。以下命令在仓库根目录执行，要求当前环境已安装该版本。

```sh
python scripts/audit_periodical_v2.py sample.json metadata
```

脚本在请求 OCR 正文之前终止。输出中的 `ocr_selected` 仅表示已选到原件，字节数来自文件声明。缺件单列。若元数据来自后续复查，结果只能反映复查时的内容。

## 将旧 collector 原件与现有任务比对

在本机只读核对旧目录中的元数据、摘要收据和正文收据。输出目录必须是旧目录以外的新目录。已完成版次、访问受限、缺少公开正文、超出当前解析范围或摘要错误的记录分别标记。

```sh
python scripts/audit_periodical_inventory.py COLLECTOR INVENTORY
```

第一份压缩键表只含未读期刊的原件身份摘要。第二份只含同时保有元数据和已核对正文的原件身份摘要。可在现有 GCP 主控上使用标准库脚本只读比对这两份键表。

```sh
python3 scripts/read_periodical_unread.py FRONTIER.sqlite lookup-keys.gz > unread.json
python3 scripts/read_periodical_unread.py FRONTIER.sqlite pair-keys.gz > pairs.json
```

把结果带回本机，用已有目录再次核查原件摘要和版次日期。

```sh
python scripts/audit_periodical_inventory.py COLLECTOR INVENTORY --unread unread.json
python scripts/audit_periodical_inventory.py COLLECTOR INVENTORY --unread pairs.json
```

核查只关注有 GCP D112 发现记录、查询 URL 摘要和响应摘要的既有未读任务。结果优先标出完整本地原件和疑似目录的标题，标题仅用于排查。全部脚本均不投放任务、不启动旧池、不发出 HTTP 请求。快照无法替代迁移时的原子状态复查。

本地元数据摘要不能替代当前访问许可。现有 HTTP 重试缓存只为同节点、同任务、已计费且正文请求返回 500 时保存小型元数据，最长有效 4,500 秒，实际受响应缓存期约束。旧本地文件不注入该缓存。若两份原件均存在，优先离线复核。只有元数据而没有当前重用依据时，保留旧计费，沿现有任务完成必要的有效性复核。

## 分页交接

给已配置的 `Frontier` 实例传入现存元数据对应的 IA 标识符。已有原件单独离线复核。以下示例仅预览一个分页。

```python
from creeperman.d140.edition_upgrade import migrate_v2

retained = {p.stem for p in metadata_directory.glob("*.json")}
pending = migrate_v2(frontier, retained_ids=retained, blocked=False)
stopped = migrate_v2(frontier, retained_ids=retained, queued=False)
```

确认批次后给同一调用显式传入 `apply=True` 才会替换任务。用返回的 `next_after` 作为下一页的 `after`，直到其值为 `None`。交接会再次核对已选任务，跳过并发变化的记录。实际数量看 `replaced`。旧状态、原始描述、历史请求费用和查询见证全部保留，旧任务与替代任务通过 `edition_replacements` 关联。迁移本身不发请求。替代任务由正常调度器派发，新增请求仍要计费。

可交接范围包括尚未尝试的 READY、DEFERRED 和只完成一次已知元数据检查的特定 BLOCKED 任务。后者须有一次带缓存规则来源的请求，或两次未复用规则的请求，末次状态为 200，且没有复用元数据、未知费用、迟报、历史交付或正文收据。已知访问拒绝、可能读过正文、已交付和已租用任务都保留原状。旧版笼统原因可能包含尚未细分的受限条目，重试时依然执行全部访问检查。

若需停止新版派发，先暂停新增与交接并等待已租任务回报。保留双版本消费能力，直到 v2 的未决回执和恢复任务处理完毕。不要把 v2 任务或回执的解析器 ID 改写成旧版本。
