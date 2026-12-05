# ISO 原生日期与历史目录审核

2026-12-05 扩展：`dated_media_directory` 增加 `entry_format=pdf_review_first_page`，让已核定版次中的确切 PDF 评测首页使用同一审核入口；默认 HTML 行为保持。真实文字或 URI 均可作为条目，双渠道用于合并出处，不是额外资格条件。完整成员列表每个边界编译一次。Luckman 实际版次、范围恢复和解析器接合见[PDF 续修](LUCKMAN_PDF_AND_PARSER_COVERAGE_2026-12-05.md)。下文保留原 HTML 入口形成时的说明。

## 本轮确认的缺口

用户报告 `Ques_Mega_Web_Directory_Que_Corporation_1996.iso` 已解析 16,767 条观察，全部没有 `observed_year`，全部标为 reference-only。本次只检查仓库和隔离 fixture，没有读取该生产 ISO 或其 parser JSONL，因此不能据文件名确认成员记录时间、原件版次，或宣称这些观察都可进入 1996 年结算。

代码中确认了两处具体缺口：

1. ISO 适配器已经保留 `media_member.iso_recording_date_raw`，但只给出 7 字节 hex，没有解码、汇总，也没有保留卷日期和卷标等可核查元信息。
2. 现有 `dated_directory` 只接 DMOZ，且 reference-only 的提前返回使 ISO 中经过明确核定的权威目录也没有对应审核入口。

正式任务书 §IV 接受逐项、可追溯、具明确日期依据的权威目录。ISO 的成员记录时间与卷创建时间描述文件系统和介质；它们可以帮助核查原件，但不能单独替代目录版次和目标网站年度关系。本次把这两层分别接通。

## 日期保留与空间成本

采用 PyCdlib 读取 ISO 目录和成员范围。成员的原始日期字节继续保留，并增加 `iso_recording_date`：

- `valid`：保留带原 UTC 偏移的 `recorded_time`、当地 `recorded_year` 和对应 `utc_time`。
- `unspecified`：ECMA-119 定义的七字节全零，明确表示未指定。
- `invalid`：日历字段、长度或 UTC 偏移不合法，保留原因及原字节，不发明年份，也不因此丢弃实际链接。

跨年时保留两种表达。例如 `1996-12-31T23:45:00-01:00` 对应 `1997-01-01T00:45:00+00:00`。两者都是成员记录时间的表达，均不自动写入目标的 `observed_year`。

卷创建、修改、到期、生效日期，以及卷标、发布者、制作程序等元信息，连同原字节和确切字节范围，**每个 parser manifest 只存一次**，字段为 `media_metadata`。它不随每条 URL 观察重复膨胀，也不反复进入 heartbeat。`member_recording_dates` 按所选 namespace 的每个文件首条目录记录汇总；它不是唯一网站或 EED 计数。

已有按 Rock Ridge / Joliet / ISO9660 选择单一命名视图、成员原件内读取、多 extent 完整读取的行为保留。成员日期、卷日期、ISO 下载 URL 和文件名中的年份分别记录，不混成一个网站捕获日期。

## 已保留的 ISO 结果如何立即检查

旧 parser JSONL 已经保留了原始成员日期，所以无需重下 ISO，也无需重跑原始格式解析，就可以运行：

```sh
python -m creeperman.source_review_status --worker-state EXISTING_SOURCE_WORKER_STATE --job EXACT_JOB_ID --inspect-parser --summary-only
```

此命令必须在实际持有该 parser JSONL 的节点执行。它顺序读取并验证该文件的 SHA/大小，成功后给出：

- `verified_iso_member_date_observations.by_status`：携带有效、未指定、无效、未记录成员日期的**观察条数**。
- `verified_iso_member_date_observations.by_recorded_year`：这些观察所携带的成员记录年份。
- 原有 target `observed_year` / profile 统计继续单独输出。

同一成员的多条观察会重复计入前两项，因此不能把它们叫作唯一成员数。默认诊断仍只读小 manifest；只有显式 `--inspect-parser` 才扫描正文。它不改写旧 JSONL、manifest、profile 聚合、来源规则或权威账本。SHA/大小不符时不发布其推导日期统计。

对用户当前这张盘，这一步能区分“原件成员确有历史记录时间，但旧诊断没解码”与“成员日期为空、现代重制、混合年份或损坏”等实际情况。若生产原件有标题页、出版信息或其他版次材料，应连同这些字段共同核查；文件名本身不足以完成裁定。

## 受限的 `dated_media_directory` 审核入口

新的 profile 适用于已经核定为权威历史网站目录的**具体 ISO 版次与具体 HTML 成员**。没有给任何生产来源自动安装规则。

规则必须具备现有 reviewer/reason/来源绑定字段，并且同时提供：

| 字段 | 约束 |
|---|---|
| `profile` | `dated_media_directory` |
| `input_sha256`、`edition_sha256` | 都等于本次 ISO 原件 SHA-256 |
| `edition_year` | 明确审核的 1996—2001 整数年份 |
| `date_semantics` | `reviewed_media_directory_edition` |
| `date_locator` | 实际核对过的版次日期证据定位 |
| `year_semantics` | 该目录版次为何能证明所列目标在该年的网站存在 |
| `iso_namespace` | 与 parser 一致的 `iso_path` / `rr_path` / `joliet_path` |
| `member_paths` | 逐个明确的目录 HTML 成员路径，保留大小写和 ISO 版本后缀；无通配、根目录或隐式全盘范围 |

该入口只接所列成员中的 HTTP(S) 导航链接，核对 exact hostname、成员原件绑定、字节范围、HTML 条目位置和 locator。图片、script、表单等嵌入引用、未列出的成员、不同 namespace、不同 SHA、错误日期或不同来源均不能借此批准。

parser 保持 `observed_year: null` 和 reference-only，说明它尚未作来源裁决；明确的目录版次规则在本地 review 中建立年度键。这个受限分支不会改变普通引用在其他 profile 中的行为。决策收据保存原件、成员范围和具体条目，Hub 对收到的 sidecar 会重新执行同一资格谓词。

**旧 parser JSONL 可以直接用于这一入口**，因为所需成员身份、字节范围与 HTML 条目位置之前已保留。规则完成后按现有 `--rereview-only` 流程重审本地保留材料；不需要为了新字段重复下载或重解析。2026-12-04 完成回收协议已允许原件在提交后释放：执行节点持有已确认提交且完整性可验证的 parser、完成回执和审核资产即可重审，不要求为保留最后一份原件重新下载。具体校验和拒绝/成员诊断见[目录版次续查](SOURCE_CATALOG_RELEVANCE_2026-12-05.md#5-四份-1996-年目录如何继续处理)。

## 验证与成熟实现依据

隔离 fixture 覆盖真实 ISO 字节日期、跨 UTC 年界、零值、坏月份和偏移、卷日期偏移定位、原件与普通链接年度分离、旧 JSONL 只读解码、旧 reference-only 记录经确切目录规则审核，以及错误 SHA、路径、namespace、嵌入引用和载体日期拒绝。

技术依据：

- [ECMA-119 第 2 版](https://ecma-international.org/wp-content/uploads/ECMA-119_2nd_edition_december_1987.pdf)，§9.1.5 定义目录记录的记录时间与全零未知值，§8.4.26—29 定义四类卷时间。
- [PyCdlib 官方 API](https://clalancette.github.io/pycdlib/api/pycdlib.html)，复用其 `open_fp`、`get_record`、namespace 和 `get_file_byte_extents`，不自行实现 ISO 遍历器或整盘展开。
- 本仓库正式任务书 §IV / §XIV：日期与 exact hostname 的逐项关系仍由明确来源依据建立。

本轮测试不证明生产 ISO 的目录权威性、具体版次、可回收数量或新增 EED。
