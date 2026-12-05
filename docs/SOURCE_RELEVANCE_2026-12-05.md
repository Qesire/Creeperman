# 来源原件在获取前筛选用途与目标时期

本轮把来源相关性变成原件消费的准入条件。用户报告实际已解析队列中有 **3,657 份 `iipc-finding-aids` HTML**；该数字来自用户核查，本轮没有访问生产队列重新计数。仓库级复现确认了对应机制：Pages 已经解析过的发现页面，因为保存在 `documents` / `bodies`，会被通用队列再次当成可消费原件。另一方面，候选的状态和格式曾足以取得消费资格，时间语义未约束全部入口。

当前修改只交付仓库，由用户部署。合成验收不代表生产队列已清理，也不改变既有累计 host-year 或 EED。

## 1. 获取条件

新原件必须同时满足：用途明确属于待消费来源；时间依据绑定实际获取对象；范围与 1996—2001 相交；其余既有来源、格式、校验、许可和网络条件通过。相关性准入不等于逐条网站年度证据合格，更不等于有基线外净贡献。

| 输入或声明 | 处理方式 |
|---|---|
| 明确的历史原件，自己的内容范围为 1998—2000 | 可以进入原件消费 |
| 2026 年上传、扫描或保存的明确 1998 年版次 | 按历史版次判断；现代处理年不冒充捕获年 |
| 目录的真实 distribution / file member，没有更具体的文件年份 | 可以继承绑定的目录范围 |
| 文件自身声明 2018—2019，父目录范围很宽 | 采用文件范围，暂停获取 |
| 同一文件的有效见证分别明确覆盖目标期与目标期外 | 记录冲突，暂停获取 |
| 只有文件名、URL、普通引用页年份或裸汇总字段 | 缺少对象时间依据，暂停获取 |
| finding aid、导航、联系页、工具、教程或普通 href | 保留已观察线索；不因此创建原件消费任务 |
| 真正的馆藏、数据集或声明的元数据关系 | 可进入发现路径；原件下载仍需通过独立准入 |

两个离散年份，例如 “1990 and 2010”，不解释为连续覆盖 1990—2010。否定表述和复制到标题的文件名也不能提供正年份。一个无年份见证不会抹去另一明确范围，但有明确反向范围的有效见证不能因为解析器优先级较低而被忽略。[时间语义](../src/creeperman/source_semantics.py) · [准入规则](../src/creeperman/source_relevance.py)

## 2. 关闭的绕行入口

候选解析会先验证见证实际保留、对象绑定、原件用途和元数据出处，再合并其时间依据。缺少可验证元数据正文或已提交解析见证的旧声明，以及工具链接或普通 footer 链接，不能给另一份无日期原件提供年份。完整且已提交的解析见证可以在其原件释放后继续有效。JSON-LD 分发项和不同版次保留自己的日期字段；普通外链不继承整页或整库的年份。

旧版 JSON-LD 投影可能复制父对象说明并丢失子对象日期，因此旧投影先以 `metadata_projection_upgrade_required` 阻断。Frontier 从已保存 HTML 离线生成 v2 见证后重新评估，不为升级重新获取网页，也不改写旧观察。候选 ID 还需与任务的已知摘要、长度和明确版本相容；不能给同 URL 下另一个版本借用范围。Common Crawl 排除也在实际重定向目标和旧任务入口执行。

同一决定约束 `pending_sources`、手工 `enqueue`、保存文档的 intake、旧任务领取、源站 GET 许可、Hub 原件读取及缓存副本传输。Worker 获取或续用原件前调用 Hub 当前准入；已保存 `raw_cache` 的恢复任务也先经过 I/O 复核，之后才可取得解析槽。该许可不写成跨重启有效的本地标志。

已经收到的 HTTP 成本、已完成的解析结果和提交 ACK 仍按原事实记录。重审已提交解析结果不需要重新取得原件下载许可，也不恢复永久保存原件的要求。[候选与 intake](../src/creeperman/source_intake.py) · [队列复核](../src/creeperman/source_queue_relevance.py) · [Worker](../src/creeperman/source_worker.py)

普通网页的同站链接也接受用途筛选，站内范围不再自动批准每个 href。`Metadata`、`Download` 之类锚文本不能覆盖工具/教程/导航排除条件。明确配置的 finding-aid 种子仍可用于发现；它的正文不会因此取得原件资格。具有明确历史用途的 HTML 原件仍然可以处理，规则没有按 HTML 格式或 `iipc-finding-aids` 家族一刀切。[Pages](../src/creeperman/source_pages.py)

## 3. 旧队列与增量恢复

升级时把旧的待执行任务加入增量复核。每轮处理有限事务批次，后续轮次继续推进；这不是生产总量限额。不合格任务转为可恢复的 `relevance_blocked`，保存原因和依据。空闲轮次不扫描全部历史或反复打开原件。候选元数据、文档用途和范围的变更通过 changefeed 触发相关任务复核。

新证据补全后可以恢复 `queued`。已经尝试过的任务保留原规范 JSON，因为在途 parser manifest 绑定了其摘要；补充依据单独保存。新规则不会把历史 `parsed` 记录改写成从未发生。明确相关的新候选也可以复用最初由 Pages 取得的相同字节，避免重复获取。

主要诊断字段：

| 位置 | 含义 |
|---|---|
| queue status 的 `relevance.blocked_jobs` | 当前已转入 `relevance_blocked` 的原件任务数；待复核或仍有活动租约的任务另计 |
| `relevance.blocked_by_reason` | 缺范围、范围相冲、目标期外、finding aid 等原因计数 |
| `relevance.rechecks_pending` | 是否还有增量复核工作 |
| intake 的 `document_blockers_by_reason` | 本轮保存文档未成为原件任务的原因；不是累计生产数量 |
| `source_relevance_blockers.body` | 当前决定的结构化依据；候选状态阻断含实际状态和原因 |

`pending` 仅表示候选待处理，不代表获准下载。`target_original` 仅表示通过来源级预筛，不表示通过竞赛审核。

## 4. 导入明确历史原件

普通 `import-document` 默认标记 `finding_aid`。若有真实依据证明保存文件是历史原件，可显式指定 `--role original --source-scope SOURCE_SCOPE_JSON`。scope 文件包含绑定实际 URL 的 canonical `source_semantics`，可由 `creeperman.source_semantics.describe()` 根据真实日期字段和元数据定位生成；不要手写一个只有 `state`、`core_years` 的批准摘要。

对于由馆目描述的原件，通常更直接的方式是导入 `file-descriptors`，让文件本身的 `temporalCoverage`、版次描述和实际元数据出处进入同一流程。例如下面是**合成示意**，1998 必须替换为实际已核实的来源声明，不能根据文件名猜出：

```json
{"url":"https://publisher.example/edition.html","format":"html","source_role":"original","temporalCoverage":"1998","description":"Internet directory edition 1998, uploaded in 2026."}
```

范围资料缺失时继续查找真实目录或元数据。改 family、priority、candidate state 或格式均不能替代对象相关性依据。

## 5. 部署与验收

先停止旧消费者领取新任务，妥善结束或持久化当前在途工作，升级控制节点的 Frontier / Pages / Hub，再升级全部消费者并沿用原数据库、原状态目录恢复。这里只处理在途工作；`--drain` 会继续消费整个旧队列，不适合作为这次升级前的筛选步骤。新 Worker 使用 `/v1/admission`，需要配套新版 Hub；旧 Worker 的已缓存恢复路径也必须随版本更新。原件准入升级无需删除消费者状态或重新下载已处理材料。**这一点不代表旧目录队列已经清理**：本版没有退休发现库中的 `tasks`；后续 [目录相关性与旧队列维护](SOURCE_CATALOG_RELEVANCE_2026-12-05.md) 专门补齐该遗漏。

Hub 正常循环会执行增量 intake；也可以在维护时查看同一状态：

```sh
python -m creeperman.source_queue --state HUB_STATE --source-db SOURCE_DB intake
python -m creeperman.source_queue --state HUB_STATE --source-db SOURCE_DB status
```

验收时分别检查：finding-aid 页面不新增原件任务；旧不相关任务已转入 `relevance_blocked`；已知相关原件仍能完整处理；相关性复核有进展且空闲后不热扫；已消费原件仍按既有完成释放协议回收。不要把暂停数量下降解释为新 EED，也不要把历史原件路径解释为文件仍在。

## 6. 可复放工程证据

核心回归覆盖普通网页/工具外链、同站与跨站发现、对象年份绑定、多见证冲突、历史版次、旧队列复核与恢复、手工入口、已保存文档、缓存续传和 Worker 重启。其余原有租约、Range、robots、审核、结算及完成释放测试继续保留。

[合成对照脚本](../scripts/benchmark_source_relevance.py)与[实际运行报告](../audit/engineering/source_relevance_20261205.json)在隔离数据库上重放与用户报告数量相同的 finding-aid 样本，并绑定输入与运行时代码身份。它们证明这些输入下的队列行为，不外推生产节省的下载量、解析时长、磁盘空间或目标证据精度。完整回归和跨平台执行记录见[验证收据](../audit/engineering/source_relevance_validation_20261205.json)。

源码提交 [`783a9ce`](https://github.com/Qesire/Creeperman/commit/783a9ce6ae0b5a1bd4555b88b10f5e76b7f0dab7) 的最终验收全部通过：

| 执行环境 | 通过 | 跳过 | 失败 |
|---|---:|---:|---:|
| 本地完整离线回归 | 1,906 | 19 | 0 |
| 原生 Windows 完整回归 | 1,913 | 12 | 0 |
| Linux CI 完整离线回归 | 1,905 | 20 | 0 |
| Temporal 冒烟 | 5 | 0 | 0 |

本地跳过项包括未安装的可选 Temporal 模块及原生 Windows 场景，分别由远端作业验证。Windows 光盘附接冒烟另有 18 项通过，这些项目已包含在完整套件中，不重复相加。Linux 的后续命令行冒烟也通过。[完整 CI](https://github.com/Qesire/Creeperman/actions/runs/47381408316)

已完成原件继续遵守[消费后释放](SOURCE_RETENTION_2026-12-04.md)：持久解析结果和完成收据形成后释放原件，包括最后一份副本。相关性筛选负责避免不必要的消费，完成释放负责结束必要消费的原件生命周期。
