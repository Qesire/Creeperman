# D140 五项留存任务的年度证据与结算边界

**Luckman 标准重审的 5,480 个 1996 年主机键已全部命中基线 B，净新增 0 键、0.0000 EED。** 这是 [2026-12-06 23:35 用户报告的结算结果](../../audit/engineering/history_route_recovery_20261206.json)（`latest_user_reported_operation`）。[早期离线审核](../../audit/retained_directory_processing_20261206.json)缺少 B 和累计已审账本 A，成员关系为未知。后续结算仅覆盖标准重审范围，[尚未覆盖独立恢复附录的两个额外键](../CURRENT_EVIDENCE_AND_DECISIONS.md)。本次离线复核未取得完整 B 或最新 A，无法排除这两个键已通过其他途径入账。

## 五项任务

五份已完成任务共 27,292 条原始观察，均未自带目标网站年份。只有 Luckman 的指定评测首页满足已采用的版次规则。[原件核查](../DIRECTORY_EDITION_REVIEW_2026-12-06.md)与[留存件审核](../RETAINED_RESULTS_PROCESSING_2026-12-06.md)分别记录了版本依据和逐项计数。

| 来源 | 已复核的观察 | 年度依据或缺口 |
| --- | --- | --- |
| Luckman v1.2 | 7,970 条中 7,933 条为评测首页，扣除 2,453 条重复后得 5,480 键。37 条帮助页引用不适用 | [1996 版次规则](../../config/source_review_specs/luckman_v1_2_1996.json)绑定镜像身份和评测范围。已结算部分不重复采集 |
| Que | 16,767 条，8,749 个主机 | 同名 1996 图书及附盘有书目依据。盘内材料涉及 1995 年，仍缺可将此镜像与具体发行版绑定的盘标、清单或摘要 |
| Kids and Parents | 1,914 条。7 个目录页面含 1,744 条、1,492 个主机，另有 170 条软件引用 | 馆目年份与卷创建年均为 1997，缺出版者版次依据。两类条目分别核实 |
| Healthcare | 641 条，排除 7 条词法问题后余 634 条、424 个主机字符串 | 馆目前言转录只涉及多数条目。缺原书版次页和相邻条目扫描，仍须逐项核实拼写及适用时间 |
| Bookshelf | 原任务 0 条观察、414 条拒绝。另一次局部恢复得到 3,552 条、2,524 个主机 | 1996–97 标题和编译时间不能分别给两个年度赋值。恢复件仅有部分镜像范围，须核对成员字节、目录版次和条目角色 |

Bookshelf 的局部恢复件中，3,415 条标有 `directory_access`，其中 3,414 条保留了主机一致的 HTTP 地址，涉及 2,475 个主机。这些是优先复核的条目，未计入原五项观察。现有 `source_review._media_directory_qualification` 的 WinHelp 分支针对 InstallShield 内的 URL 控件，不能直接套用到 M14 显示文本。

## 为什么还有两个键

重算原解析结果摘要，并按原行号核对拒绝原因、镜像成员、页码、定位和原 URI，24 条拒绝记录可复现 12 条引用。仅对 HTTP 主机末尾的单个 DNS 根点作规范化，原 URI 保持不变。12 条均通过 `source_review.qualification_report` 的 1996 版次审核，其中 10 键与标准重审重合。源内并集为 **5,480 + 12 − 10 = 5,482**。

核对[基线审计](../../audit/baseline_summary.json)中的计算器和模型摘要后，用[官方计算器](../competition/equivalent_english_domain_calculator/equivalent_english_domains.py)分别对标准集合与并集计权，扣除 B/A 前为 3,870.5656 和 3,871.6507。两项差额 **1.0851** 是这两个键合计的权重上限。只有两键均通过主控复核且都在当期 B/A 之外，才可能取得该增量。

建议先在受信端只查两键的 B/A 归属。若仍有差集，独立校验完成回执，从原拒绝行重建证据。常规 `Coordinator._records` 消费经验证的 `host_year`，恢复附录使用 `derived_host_year`，不能直接导入。可沿用 `edition_awards.decisions` 的做法，把未定年原观察与新审核的版次证据分开保存，绑定父解析结果摘要和拒绝行，经主控批准后由唯一写者重新核对最新 A。不得覆盖原任务或把普通外链按出版年批量定年。

## 离线复核

在仓库根目录运行[离线复算脚本](../../audit/engineering/check_retained_material_gaps_20261227.py)。将 `D140_REVIEW_REPLAY` 指向五任务私有结果包，将 `D140_PROCESSING_REPLAY` 指向包含恢复附录和 Bookshelf 局部提取结果的私有处理包。以下示例用 `PRIVATE` 表示两个文件所在的目录。

```sh
export D140_REVIEW_REPLAY="$PRIVATE/creeperman-retained-results-20261206.zip"
export D140_PROCESSING_REPLAY="$PRIVATE/creeperman-retained-processing-20261206.zip"
python audit/engineering/check_retained_material_gaps_20261227.py
```

脚本在解压前检查两份固定的文件大小和 SHA-256。缺件或摘要不符时退出。它逐项复核父解析结果、拒绝行和恢复记录，调用现行版次规则与官方计算器，并统计 Bookshelf 的目录字段。输出仅含汇总，不写入账本。`additional=2`、`additional_upper_bound="1.0851"` 与 `exact_http_hosts=2475` 是本次复算结果。脚本没有加载 B/A，因此 `net_eed=null`。

另用以下测试重放五份标准审核结果并校验默认规则绑定。未提供 `D140_REVIEW_REPLAY` 时，首项测试跳过。

```sh
python -m pytest -q -rs \
  tests/test_d140_retained_workload.py::test_recorded_export_all_jobs_and_verified_review_sidecars \
  tests/test_source_adopted_editions.py::test_bundled_luckman_spec_is_exact_and_only_default_in_recorded_policy
```

以上复核均不会重演历史生产结算。
