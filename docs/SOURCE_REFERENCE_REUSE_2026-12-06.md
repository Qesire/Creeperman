# 不同容器的引用内容复用

## 已确认的问题与依据

用户在 2026-12-06 23:35（北京时间）报告：`8639236` 的两份 WWWYP 镜像虽然原件哈希不同，按 hostname、原始 URL 和原始引用文本比较，7,858 条观察完全重合；Mecklermedia 同馆藏的 ISO 与 ZIP 也重合，共 27 条。该逐条比较是**用户实测**。本轮没有取得其生产队列，也没有在本机重新比较两组完整 parser，更没有重复下载镜像。

公开 IA 馆目提供了精确文件身份，用于把报告限定到具体对象。关系记录在 `src/creeperman/source_equivalence_specs/reported_2026_12_06.json`，明确标记 `basis=user_reported`、`local_comparison_executed=false`、`parser_view=reported:8639236`。

| 表示 | 馆目声明大小 | 馆目声明 SHA-1 |
| --- | ---: | --- |
| [new-riders-www-yellow-pages-1997 / WWWYP.ISO](https://archive.org/metadata/new-riders-www-yellow-pages-1997) | 18,585,600 B | `b4245441534ed23223f92708ba1cb286b1edae63` |
| [WWWYP / WWWYP.iso](https://archive.org/metadata/WWWYP) | 18,589,696 B | `3bb8aed64bfa504a7f01c4f91dc5a3e8d3cf90b3` |
| [Mecklermedia / Internet World WWW Yellow Pages 1996.ISO](https://archive.org/metadata/mecklermedia-official-internet-world-www-yellow-pages-1996-edition-cd-windows-macintosh) | 42,076,160 B | `3780207828f47472d0990f567fad431a451553d9` |
| 同馆藏 / WWW Yellow Pages (Windows - Folder Version).zip | 11,144,596 B | `1f63b4f6969eb7a3088744e77a140808db337de6` |

Mecklermedia 馆目明确说 ZIP 是 Windows 文件的展开，ISO 则同时有 Windows 与 Macintosh 分区。因此不能说 ISO、ZIP 的全部内容相同，也不能说未支持的 Macintosh 内容已经处理完。馆目标题中的 1996 版与 `date=1995-10-09` 也没有在这里转成网站年度资格。两组关系只描述此前解析出的引用内容。

原任务键及 `source_queue_groups` 的 file fingerprint 包含 URL、格式与获取身份。这能避免同一获取任务重复提交，却不能判断不同 ISO、ISO 与 ZIP 产生的是同一份引用列表。publisher record 分组也只是轮转调度，不能据此删除同一馆藏的其它文件。

## 现在的三个处理边界

### 解析时登记内容

`source_equivalence.ReferenceSignature` 在已有逐条输出循环中，对 `(hostname, original_url, raw_reference)` 累加 SHA-512 行摘要，再连同总条数形成多重集指纹。记录顺序不影响它，重复次数仍保留。不会保存一个全量 hostname 集合，不排序全部结果，不增加原件扫描、成员摘要或新的正文副本。

完整文件、边下载边解析以及未知长度的临时记录流使用同一投影。manifest 增加 `reference_content` 和 `parser_view`；原有逐条 JSONL、成员位置、原始年份和源标识保持原样。签名相同只说明这组三字段相同，不能把某份来源的年份或审核结论传给另一份。

`parser_code` 复用既有 `PARSER_BINDING_REVISION`，加上明确列出的少量适配器文件摘要；`parser_view` 再包含 Worker 的解析依赖版本。两者每个进程只计算一次，包含 InstallShield、WinHelp、ISO 与格式分发；不同字符集、第一页选择和载体 profile 另外进入精确文件绑定。代码身份和运行库身份分开，使没有安装全部解码库的 Hub 也能识别同代码的 Worker。新增解析能力不能沿用旧的“27 条全同”结论来阻止读取新支持的成员。

### 提交后登记关系

Hub 在已有结果校验循环中同时取得引用指纹，在原完成事务中登记内容关系和精确字节绑定。不同来源的任务、原始 parser 结果、获取收据、审核与结算历史都继续独立保存。两份原件都已完成时，新增的是关系；其 `parsed` 数量和已实际发生的下载成本不改写。

旧生产结果通过现有小 manifest 和任务描述迁移。用户报告的两组比较直接作为有来源的历史关系导入；**不为了补签名自动遍历旧的全部 parser 或重新下载原件**。新增 InstallShield 能力与 `reported:8639236` 不同，旧关系不会压制扩大后的解析范围。

### 获取前复用已知参考视图

Worker 的领取请求携带可选 `parser_view`。旧 Worker 缺少该字段时，照常领取，不猜测其能力。Hub 只有在已知关系与请求能力相同、精确文件绑定匹配、供体已完成且完整 parser 结果仍在 Hub 可用时，才把尚未领取的替代表示记为 `reference_reused`，保存供体任务和 parser 结果指针。该任务不产生租约、原件 GET、解析完成回执或新年度键。

同一明确关系若已有同能力任务在途，另一个暂时等待供体；供体失败后，替代表示可以正常领取。只有相同题名、馆藏、文件数量或观察数量时，没有这个行为。

跨不同原件还保留必要的日期边界：供体含实际 `observed_year`、目标时期不同或版次不同，都不会仅凭引用三字段相同抑制独立消费。相同精确原件的新馆目描述可直接引用已有完整结果。后来出现不同的时期/版次见证，或 Hub 升级解析能力，会重新开放尚未获取的引用别名；旧复用收据仍保留。

代码升级恢复的别名要求当前 `parser_code`。旧、新 Worker 交替请求，不会把它再次封回旧参考视图，也不会反复用旧解析器领取同一恢复任务；缺能力时明确返回 `parser_capability_wait`。其它不需要该升级能力的任务仍可正常调度。

## 精确恢复旧零提取结果

仅改格式绑定版本不会让已经 `parsed` 的 ISO 自动重新执行；其 `(acquisition_key, format)` 身份仍命中旧完成记录。为已经实际查明的 Harley Hahn 光盘新增固定操作 `harley-hahn-1997-installshield-v1`：`source_parser_upgrades.pending` 只检索精确 URL、41,598,976 B、SHA-1 `e4daaf4efe1812ca66dc3dcdfc68da8ef692984f` 对应的旧零观察结果，并要求旧成员格式未包含 InstallShield、保留的 `/DATA.Z;1` unsupported 记录，或该精确对象已实测的 112 条拒绝完成收据。

新操作复制旧来源的准入与确定原件身份，保留 `previous_job_id`，用固定 `operation_id` 取得独立任务身份。原 parsed、parser、审核和完成收据不改写。已知原件缓存可继续复用；已释放原件则进入正常获取与完成回收流程。操作要求 Worker 同时广告 `installshield-v3` 与 `winhelp`，旧节点不能再提交一份相同能力的零结果。

此操作通过普通 intake 自动入队，只执行一次；排队、在途或已完成任一状态存在时，不再打开旧 receipt。其它光盘、已有观察、不同 URL/大小/摘要、已经用当前适配器处理的结果均不重置。本轮生产队列未挂载；新任务在真实云端是否领取、完成，由部署后的实际收据确认。

## 状态、存储与结算

`source_queue` 状态增加 `reference_reused`，与 `parsed` 分开。`reference_content_reuse` 提供已登记指纹数、相同引用结果数、复用决定和按已知大小计算的原件字节节省。已经有原件缓存或 retained 输入时，不把该大小记成省下的下载；事后发现重复同样不记作已节省下载。

详细关系在 `source_reference_groups`，任务关联在 `source_reference_members`，复用收据在 `source_reference_reuses`。收据含 `independent_evidence_review_required=true`、`inherited_year_keys=0`。`source_settlement` 继续只处理原有真实解析与审核结果，这个引用别名不会产生另一批 EED。引用供体有年份审核需求时，仍由其真实 retained parser 和具体来源规则处理；这里不复制其年份给别名。

当前获取前复用要求 Hub 能读取完整供体 parser。只有远端 Worker 的 parser-cache 声明、Hub 没有可用正文时，不假定其可用性。未知、失败、不同能力或缺供体的候选保持普通处理路径。

原件回收协议没有改变：完成并持久化结果后释放原件，最后一份也不保留。复用只需要较小的 parser、描述和收据，不需要供体原件继续占盘。

## 本地验收范围

新增合成测试覆盖：乱序与重复次数的签名；不同年份/位置保持独立；供体原件已删除后的复用；明确替代的并发单飞；供体失败后的替代领取；旧 Worker 与新解析能力不被旧关系阻断；不同原件年份暂等后继续领取；字节变化、供体缺失与后来的时期见证；升级能力后的别名恢复及 Worker 交替；两份均已完成的结果只登记关系且不虚报节省；精确零提取操作的一次入队、能力门控、实际本地提交和旧完成记录逐字段不变。

相关既有测试覆盖队列、HTTP Hub、Worker 管线、来源准入、ISO、流式解析、完成重放、指标和原件释放。它们验证本地实现，不构成云端部署、线上新领取、新解析或新增净 EED 的证据。

本模块工程验收记录见 `audit/engineering/source_reference_reuse_20261206.json`。Harley Hahn 原件内 DATA.Z → HARLNET.MVB 的实际区间解析与成员/版次裁决由另一项实物审计记录；这里的队列提交测试使用明确标记的微型合成输入，没有把其一条测试 URL 当成真实原件成果。
