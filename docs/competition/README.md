# 竞赛任务包

本目录收录 1996—2001 历史网站发现竞赛现有任务包的 23 项文档与计分配套文件。先读主任务书，再对照更新日志。现有主任务书的文内更新时间为 2026-10-20 19:28:34（UTC+8）。第 IV 节末尾有两道研究题，目录中两份同义的提示文件原本均为空。

## 规则与说明

- [正式任务书（2026-10-20 版）](Internet_Digital_Ark_Project_1020_Update.docx)
- [任务书更新日志](Update_Log.docx)
- [题包文件指南](Task_Package_File_Guide.txt)
- [贡献者数据来源与方法汇总](Contributor_Data_Source_and_Methods_Summary_20261003.md)
- [两个开放研究问题的项目解读](https://github.com/Qesire/Creeperman/blob/e60ad8b5d94d147f7ae969ee2d57ca603fc66b3d/docs/OPEN_RESEARCH_QUESTIONS.md)

更新日志提及的较早任务书版本未随现有任务包提供。

## EED 计分

- [官方计分器说明](equivalent_english_domain_calculator/README.md)
- [Python 计分器](equivalent_english_domain_calculator/equivalent_english_domains.py)与[固定英语占比模型](equivalent_english_domain_calculator/q2_tld_top_langs.json)
- 1998 年历史输出示例包含[汇总](equivalent_english_domain_calculator/example_1998_results/summary.json)和[按 TLD 拆分结果](equivalent_english_domain_calculator/example_1998_results/tld_breakdown.csv)。示例对应历史基线版本。
- 英语占比超过各阈值的 TLD 表 [10%](English_share_above_10pct_TLDs.txt)、[20%](English_share_above_20pct_TLDs.txt)、[30%](English_share_above_30pct_TLDs.txt)、[40%](English_share_above_40pct_TLDs.txt)、[50%](English_share_above_50pct_TLDs.txt)、[60%](English_share_above_60pct_TLDs.txt)、[70%](English_share_above_70pct_TLDs.txt)、[80%](English_share_above_80pct_TLDs.txt)、[90%](English_share_above_90pct_TLDs.txt)。

## ISC 专项资料

- [ISC 调查说明](merge261121-3/isc_survey_hostnames/README.md)与[补充来源说明](merge261121-3/isc_survey_hostnames/LiChenyuan_README.txt)
- [ISC 主机名与 IA CDX 抽样验证报告](merge261121-3/isc_survey_hostnames/ISC_DNS_Hostname_IA_CDX_Validation_Experiment.md)

## 版本与完整性

[文件清单](manifest.json)逐项列出任务包原件和仓库副本的字节数与 SHA-256。两份 Word 文档保持原件字节。计分器说明、历史示例汇总、ISC 报告及补充来源说明中的单机路径改为相对路径。

年度基线、候选池、ISC 主机名清单和证据原件保存在任务包数据区。文件身份与计分核查见[来源与核查记录](https://github.com/Qesire/Creeperman/blob/e60ad8b5d94d147f7ae969ee2d57ca603fc66b3d/docs/SOURCES_AND_AUDIT.md)及[基线审计](https://github.com/Qesire/Creeperman/blob/e60ad8b5d94d147f7ae969ee2d57ca603fc66b3d/docs/BASELINE_AUDIT.md)。
