# D95 运行范围与复核记录

2026-12-16，北京时间。Windows 运行 D95，回传运行 D93，Azure 期刊接收端运行 D94，AWS 沿用 D87 客户端。

## 流水线

Windows 在已有许可调度之前预备最多两项工作。活跃传输接近上限、内存样本新鲜且近期请求成功时，增长步长最多为当前窗口的平方根，受成功数和实际可用物理内存、提交余量约束。两类内存各预留 3 GiB。服务端变慢、限流和超时分别抑制增长或降低窗口。普通 OCR 读超时在 12 至 22 秒调整，恢复请求仍为 25 秒。多次失败降到小窗口后，若 OCR 排队且恢复成功，只重开一个旧槽位，仍走原许可时钟。参考 [Scrapy](https://docs.scrapy.org/en/latest/topics/autothrottle.html) 和 [Envoy](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/adaptive_concurrency_filter)。

同一 Windows 站点先后两个 1200 事件窗口耗时 691.8 和 626.6 秒，读超时 59 和 43 次。采样时来源、网络和元数据等待均变化，不能由此推算 EED 增长。后一窗口为 D92。D95 继续收集独立窗口。

## 三项调度修复

旁路冷却时空闲主队列可返回补货。回传基于 Azure 已持久化批次的摘要、行数、序列及本地锚点推进，完整统计仍逐批核验。门户只把完整复核计入已核对。Azure 的租约、代次、离线接管和迟到回执处理保留原重放校验。接管与重放在隔离测试中验证，生产无须强制制造掉线。

## 新来源

每个实际托管主机独立排队，拒绝、挑战和压力只影响对应提供方。只读取明确许可的目录和原件，不跟随重定向，不访问历史目标。按版次日期和目标主机查询冻结基线，保存来源、定位、原文片段和摘要。首见、补证候选与实际资格分开。第三项没有可验证结果时为 null。首见以本机证据池为参照，不能作为全局净增。不同载体仍可能复用内容。来源分数按父目录和处理成本用于同一提供方的后续版次排序，未替换整个云端计分器。

[ERIC](https://files.eric.ed.gov/fulltext/ED425338.pdf)、[GovInfo](https://www.govinfo.gov/content/pkg/GAOREPORTS-GGD-97-86S/html/GAOREPORTS-GGD-97-86S.htm)、[Scout](https://scout.wisc.edu/report/2001/1221) 和 [UNT](https://texashistory.unt.edu/help/faq/programmatic-access/) 为真实入口。GovInfo 印刷清单和 OCR 文字中存在疑似拼写、断行错误。Impress 的 PDF 抽取权限受限，已停止该批后续抽取。UNT 的派生表出现重定向和压力信号，未透传。

## 检查

完整 Git 克隆运行 python runtime/d87/verify.py。Windows 测试需要项目 Python 环境及本机部署依赖。生产密钥、连接参数、工作队列、回执和原件均未包含。
