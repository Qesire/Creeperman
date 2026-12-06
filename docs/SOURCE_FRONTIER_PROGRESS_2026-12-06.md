# 来源断供：让未知范围、目录遍历和 robots 各自推进

## 当前问题及证据边界

用户报告截至 **2026-12-06 14:32（北京时间）**，两台云节点就绪，但自 13:09 提交第六份来源结果后没有新原件入队、领取或提交。Catalog 队列为空；Pages 的 18 次请求中 16 次未通过 robots，2 次 HTTP 200；剩余两条为 `authorization_wait`，四个来源缺目标时期依据。六份已完成结果不构成新的消费库存。

本轮没有读取云端状态库或部署节点。以下代码缺口已经在仓库和隔离合成链路中复现；不能把它们直接写成这 16 次实际 robots 失败的逐项原因。尤其 `source_pages.watch_tick()` 的 `authorization_wait` 来自 401/403，与重定向未被跟随是不同情况。

上一轮修复了 unknown 文件被误当作已经解决、文件级馆目补证未被触发、显式时间范围字段丢失。它仍只向外查元数据：当馆目也没有范围时，系统没有自动读取少量原件以查明范围的执行阶段。因此仍会出现“消费要求已有范围，范围却需要读原件才能知道”的互相等待。

## 对照成熟实现后的修复

| 已复现的机制缺口 | 成熟实现中的对应做法 | 本轮实现 |
|---|---|---|
| 未知时期只有完整消费或拦截两种状态；Catalog 空后没有内容探查 | HTTP 可定位的分块读取、warcio 的流式记录解析，将探查成本与完整获取分开 | 新增 `source_scope_probe`，由 `source_watch` 独立推进。已有明确原件用途、唯一缺口为 `target_coverage_unknown` 的对象可有限读取，得到真实范围后再走统一 intake |
| 已进入正确来源目录，普通 Next 因没有主题词或位于 nav 被拒；head Next 未提取 | ACHE 分开目标页分类与链接跟进策略；Heritrix 的 Scope 是多条规则的组合，不能让局部过滤破坏基本进展 | 显式 `rel=next` 继承限定目录导航关系，不继承文件年份或网站资格；head Next 追加独立 locator，旧 HTML 可增量重投影 |
| Pages 的 HTTP 客户端禁用自动重定向，robots 分支却没有手动跟随 | RFC 9309 建议至少跟随五次 robots 重定向；Scrapy 的 robots 请求经过下载中间件 | Pages 持久保存 robots 重定向进度，每跳使用现有主机节奏、DNS 与请求账本；最终规则适用于初始 origin |
| 内容探查确认了版本 A，完整消费却可能拿到版本 B | HTTP 强 ETag 与 `If-Match` 条件请求；独立完整摘要可绑定镜像 | 探查 ETag 纳入获取身份；消费者只向对应表示 URL 发送条件，412 或明确变更在正文流入解析器前终止；旧版本失败不按 60 秒热重试 |

参考原始文档：

- [ACHE crawling strategies](https://ache.readthedocs.io/en/latest/crawling-strategies.html)：目标页与链接分类、深度和相关性边界。
- [Heritrix configuring jobs](https://heritrix.readthedocs.io/en/latest/configuring-jobs.html)：Scope 的 ACCEPT / REJECT / PASS，以及错误自定义规则会破坏基本进展的提醒。
- [RFC 9309 §2.3.1.2](https://www.rfc-editor.org/rfc/rfc9309.html#section-2.3.1.2)：robots 重定向和原始 authority 的规则适用。
- [Scrapy robots middleware](https://docs.scrapy.org/en/latest/_modules/scrapy/downloadermiddlewares/robotstxt.html)：按 netloc 管理 robots，并通过 downloader 获取。
- [fsspec HTTP 实现](https://filesystem-spec.readthedocs.io/en/latest/_modules/fsspec/implementations/http.html)：HTTP 范围读取与按需块缓存。本项目复用已有 `RangeReader`，没有另加 fsspec 依赖。
- [warcio](https://warcio.readthedocs.io/en/latest/)：WARC / ARC 流式记录。探查与现有解析使用该库，不按任意文本年份猜测捕获时间。
- [RFC 9110 §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1)：`If-Match` 强比较与 412。

这些修复采用对应机制，不等于替换成完整 ACHE、Heritrix 或 Scrapy，也不宣称已经具备它们全部来源发现能力。

## 内容探查的输入、输出和成本

完整消费的对象用途及 1996—2001 范围要求保留。新的探查属于发现阶段，既不生成网站年度键，也不产生 EED。它从已有文件变更 feed 规划工作，逐项保存状态，不依赖 Catalog 当前还有请求。

| 格式 | 可使用的内容依据 | 不使用的替代信息 |
|---|---|---|
| CDX / CDXJ | 完整索引行的原始 URL 和原生捕获时间 | 文件名、上传年、被截断的一行 |
| WARC / ARC | 实际网页 response / resource / revisit 的目标 URI 与捕获日期 | warcinfo、metadata 等包装记录的制作时间 |
| PDF | 前部页面中明确的互联网目录版次文本及页码 | PDF 创建时间、任意版权年、普通引用年份 |
| ISO9660 | 根目录及目录说明中的明确目录版次，保留成员路径与字节范围 | 文件系统时间、软件版本号、镜像上传时间 |
| 其他格式或缺声明字段的 CSV | 保留具体 unresolved 原因，等待相应内容范围依据 | 不因扩展名或 family 放行 |

每个对象默认最多读取 **8 MiB 原件字节、发起 32 次 HTTP 请求**，请求数包含该探查发起的 robots 和范围请求；不是日生产总量上限。HTTP Range 被忽略时不退回下载整件，跨区间读取和后续消费使用强 ETag 绑定版本。服务器没有提供可用的范围响应或版本标识时，这条探查路径保留未解原因，继续依靠明确元数据或其他可处理来源。探查只读到期外内容或前缀不足，结论是本次未查明，不是整个文件与目标期无关。

探查完成后保存小量出处、日期摘录、定位、摘要和请求收据，释放范围正文及其缓存。暂时等待的未完成探查可复用有限缓存；版本变化创建新获取身份。已消费六份原件不重新获取，也不修改旧 parser 或完成收据。

成功探查触发原候选的变更 feed，普通 intake 再次评估。它确认的是“这个具体原件值得完整消费”，不能给其中所有引用自动补年。实际年度资格、exact host 去重、B / 最新 A 差集仍由既有解析与审核结算承担。

## 调度与旧状态升级

`source_watch` 在 Catalog 空时继续执行探查，分别报告 Catalog 与探查请求、探查等待和范围已确认待 intake。探查的真实 `next_epoch` 参与下一次唤醒；单个主机暂不可用不会把其他来源一并暂停。用户配置 `null` 日预算继续运行，`0` 暂停，正整数按实际请求支出保留。

分页修复重用已保存 HTML 和 URL 唯一性。导航关系限制在同 origin、同来源目录路径与当前配置范围内；普通导航、无关文件、跨目录跳转和循环不会借 Next 放行。内置六个 scope 省略 `allow_query`，现在允许经真实 Next 证明的目录续页，普通查询外链仍按原规则过滤；显式 `allow_query: false` 或 `allow_pagination: false` 继续生效。新增 head Next 的定位命名空间不改变已有 anchor 序号或观察身份。

robots 重定向每跳有收据并可跨调度轮次或进程重启继续；共享主机冷却和 429 / 503 处理保留。401/403、实际 Disallow 和网络不可达按各自原因处理，不能用更换身份或放宽整个站点来绕过。

Catalog 原有 seed 再访仍存在，默认 `refresh_hours=168`。本轮不是通过零间隔重复耗尽查询来制造活动，也没有实现动态 SeedFinder。所有已知目录、对象探查与可请求来源实际耗尽时，应明确报告原因与可恢复时间；“服务在线”不能证明有新增原件。

升级使用现有源库、Hub 状态和完成收据，不能重置数据库。保持控制节点与消费者代码一致；由用户沿现有部署流程更新 Azure / AWS，本机生产仍关闭。

## 验收标准

工程验收关注能否穿过之前断开的阶段：空 Catalog 中的相关 unknown 文件，经受限读取取得原生目标年依据，再由真实 intake 形成可领取任务；目录第一页通过明示 Next 找到后续带范围的文件；robots 重定向可跨一次请求预算和重启完成。反例覆盖临时网络失败、无关导航、原件版本变化、包装时间、期外前缀与重复调度。

联合定向回归覆盖二十个相关测试文件，实测 **340 passed、2 skipped，53.35 秒**。随后修复已观察镜像的跨轮次恢复、为探查预算查询增加索引并升级网络 schema；这部分与网络接口的最终回归 **33 passed**。默认服务接线测试直接运行 `run_watch`：Catalog 无请求时，来自 Pages 的 `iipc-finding-aids` 原件仍可探查并送入 Hub；另有真实 SourceQueue 与解析器的领取、解析、提交链路。全部为隔离合成材料。

实现已发布为 [`feb119f1e2caa5126b071ecf9600ac1bf6019c2b`](https://github.com/Qesire/Creeperman/commit/feb119f1e2caa5126b071ecf9600ac1bf6019c2b)。[远端 CI 第 87 轮](https://github.com/Qesire/Creeperman/actions/runs/47641523684) 三项均成功：Linux 完整离线回归 **2,212 passed / 20 skipped**，原生 Windows 完整离线回归 **2,220 passed / 12 skipped**，Temporal 集成通过。Windows 光盘消费者接入检查另有 **18 passed**。没有重新运行生产原件来完成这些验证。

线上恢复仍须由**新原件入队、领取、提交**的收据确认。当前仓库测试不证明四个实际候选均可通过，也不证明云端已经部署或产生净 EED。
