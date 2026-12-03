# Robots 零新鲜期、目录调度与 ISO 日期修复

## 生产报告与本轮范围

用户在 `b13ae6f` 空间修复部署后报告：Azure 可准入约 17.7 GiB、`storage_blocked_jobs=0`，但 Zenodo 47 个文件仍没有一次完成解析。近 600 秒的 136 次准入全是 robots，真实文件准入为零；响应带 `Cache-Control: max-age=0, must-revalidate` 和 ETag。近一小时 robots 739 次，47 个文件对应 25 个发布记录；声明体积仍是库存元数据，不是已下载量。另有 archive.org 的真实冷却未结束。

这一次的直接获取瓶颈是请求状态机：一次成功的 robots 校验之后，源文件因同主机节奏暂时等待；下一次调度把同一源请求重新退回 robots 阶段。零新鲜期导致该循环永远不能跨过文件准入。只增加 ETag，仍可能变成反复 304 的同一个循环。

本轮只修改仓库及隔离测试，由用户部署。没有读取生产原件或修改运行服务、生产数据库、审核规则和权威账本；累计 490 host-year / 317.1713 EED 保持既有证据口径。测试通过不代表已经取得生产文件或达到 300,000 EED/日。

## 1. 把 HTTP 表示缓存与当前请求阶段分开

三个采集入口共用 `robots_http.py`：通用来源 Hub、普通网页、光盘抓取。规则仍由 Protego 解析。

| 层 | 本轮行为 |
|---|---|
| HTTP 缓存 | 保留真实 Cache-Control、ETag、Last-Modified、Date、Age、Expires、Vary；`max-age=0` 仍为零，不伪造正 TTL |
| 条件校验 | 已保留且可匹配的同 URL 表示发送 If-None-Match / If-Modified-Since；304 合并其元数据并复用原规则 |
| 304 身份 | 没有可匹配原表示、条件头或校验器时拒绝；重定向不能把前一表示的 ETag 带给不同表示 |
| 请求变体 | 只在已记录的请求维度匹配时复用；User-Agent 必须与 Vary 相符，未记录的 Vary 维度不能被假定相同 |
| 当前源请求 | 校验成功后持久化该请求的 allowed、robots 延迟和访问时间窗；主机 pacing、预算边界、进程重启都不会把同一未完成请求退回重新校验 |
| 并发请求 | Hub 同一 origin 的进行中校验合并等待者；已完成校验的活跃源请求先使用后续准入机会，新 robots 刷新不会持续抢占它们 |
| 生命周期 | 当前判定在源请求完成时清理；真正的新请求重新按 HTTP 新鲜期检查。已失效租约或已离线等待者不能持续挡住其他请求 |
| `no-store` | 不把正文和校验器放进可复用 robots 缓存；当前操作仍可完成已得到的判定，后续独立请求重新取得 robots |
| 真实约束 | 原有 429、Retry-After、失败冷却、共享主机时钟、robots Disallow / Crawl-delay / Request-rate / 访问窗继续生效 |

当前操作判定有最长一天的有效期，符合本项目 robots 刷新上界；它不是延长 HTTP 缓存寿命。跨越该上界的未完成请求会重新校验。未发送文件的请求状态与已有 HTTP 收据分表，完成后回收；没有增加逐观察记录的控制写入。

网页和光盘入口也保存当前 URL 的判定，跨单请求预算和重启继续。页面从本地快照复用完成后结束该判定，之后重新入队会按新操作校验。普通网页和光盘的原有 robots 重定向处理范围不变；完整重定向链由通用来源 NetworkGate 路径处理。

正文校验也统一：HTML、JSON、XML 等明确的错误页容器与 NUL 正文不会被当成“没有规则，所以全部允许”。空的合法 robots 与 404/410 仍按既有协议处理。HTTP 200 本身不能证明拿到了 robots 文本。

## 2. 消除目录调度额外空等

仓库复现并修正了这些路径：

1. 独立 provider 的 HTTP future 刚完成，而本轮没有新请求时，旧 watch 进入默认 60 秒空闲等待。现在报告 `completed_responses` 并立即补任务；HTTP 错误完成也能驱动调度。
2. 共享主机时钟在请求准入时才发现的 deadline 没有传到 watch。现在返回实际 `admission_waits`，按 deadline 唤醒。
3. provider 的软 pacing 曾被写成 HTTP 失败 `cooldown`；真实上游稍后允许更快时，旧硬期限仍会阻塞。现在共享时钟独立保存 pacing，真实失败冷却继续保留。
4. 同一路由的所有约束取最晚期限，独立路由之间取最早期限；待到期重试也参与下一次唤醒，不能被另一个 provider 的较晚期限盖住。
5. 等待期间用 SQLite `data_version` 感知其他组件提交的工作或速率变更。先进行有界等待再检查，暂停或日预算耗尽时不据此唤醒，避免无关数据库写入造成空转。

新增 `catalog_admission_waits` 输出 provider、action、reason、next_epoch、wait_seconds，以及已知的 catalog rate 来源。它只按小规模路由维度计算，不扫描 observation 正文。

这些是隔离环境里复现的具体空等机制。用户报告的 61% 请求速率下降还可能包含新的实际 pacing、上游响应时间和工作构成变化；本轮没有生产逐请求轨迹，不能声称已完成全部归因或保证固定加速倍数。

## 3. ISO 日期与目录审核接通

旧 ISO parser 已保留 7 字节 `iso_recording_date_raw`，但没有解码汇总，也没有保留卷级日期元信息。现在补齐原生日期的有效、未指定、无效状态，原 UTC 偏移与日期语义；卷日期和卷标等元信息只在 manifest 保存一次。

成员记录时间描述介质文件，不自动成为目标网站的 `observed_year`。新增 `dated_media_directory` 明确规则入口，允许经审核的具体历史目录版次建立年度键；绑定原件 SHA、版次、确切成员路径、namespace、导航条目及日期证据定位。它能够重审旧 reference-only JSONL，无需为了新字段重复下载或解析 ISO。没有给用户这张 ISO 自动填入 1996，也没有安装生产规则。

在实际持有 parser 结果的节点，可以先只读检查旧字节：

```sh
python -m creeperman.source_review_status --worker-state EXISTING_SOURCE_WORKER_STATE --job EXACT_JOB_ID --inspect-parser --summary-only
```

查看 `verified_iso_member_date_observations.by_status` 和 `.by_recorded_year`。这是观察所携带的成员日期分布，不是唯一成员数、合格 host-year 或 EED；原 target 年份 profile 仍单独输出。命令先验证 parser SHA/大小，失败时不发布推导日期统计，也不改旧 manifest。详见 [ISO 日期和审核](SOURCE_ISO_DATES_2026-12-03.md)。

## 4. 状态与计量

Hub `/v1/status` 新增 `network.robots_admission`：

| 字段 | 含义 |
|---|---|
| `zero_freshness_origins` | 当前缓存中新鲜期为零的 origin 数；零本身是合法 HTTP 策略 |
| `validations_in_progress` | 正在进行 robots 校验的 origin 数 |
| `pending_requests` | 活跃且尚未发放文件 permit 的当前操作数 |
| `validated_waiting_for_source` | 已获允许判定、尚未发放文件 permit 的操作数；仍可能等待 pacing 或访问窗 |
| `by_origin` | 各 origin 的上述等待分解、`waiting_for_validation` 和最早请求时间 |

这些是当前任务状态查询，不遍历完整请求历史。新 robots HTTP 批次记录 `perf_counter` 实际耗时和 `not_modified_responses`；304 按实际状态与实际正文长度记账，复用的正文不冒充重新下载的字节。HTTP 成功与资格判定仍分开。

历史没有计时的批次不补造 active_seconds。不同计数器按自己的有效时间覆盖计算速率，旧窗口中 download 请求仍可能缺少 active timing。`committed_payload_bytes` 仍是已接受内容引用大小，不当成网络流量或唯一磁盘占用。

## 5. 升级及验收

使用现有维护/优雅重启流程升级：

1. **先升级 Azure 的 Hub、catalog 和独立 pages 单元。** 三处运行代码都必须更新，避免旧 writer 继续用旧缓存语义写共享库。复用原 state 路径；新表自动初始化。
2. **再升级 AWS 和 Windows 的消费者。** 不改变节点分工、Windows optical 日预算 0、现有令牌、源库或权威账本路径。消费者的 ISO 解析和本地审核入口随这一步更新。
3. 让现有任务按保存状态续行。archive.org 等真实 Retry-After / 冷却期限照常等待；无需清空 robots 表、租约、失败记录或请求收据。

验收顺序应先证明源文件实际得到准入，再看文件完成和解析：

- 同一允许抓取且没有真实冷却的 Zenodo 请求，在 robots 校验和主机 pacing 后应获得 `kind='source'` permit；下一独立请求在需要时使用条件校验。不能只看心跳或 robots 200/304。
- `expires == checked` 可以继续存在；验收的是文件阶段向前推进，不是把 TTL 改成一天。
- 单个大文件尚未完成时，先看 source permit、正在传输字节和进度时间；不能要求 28.7 GiB 文件在一个短窗口内完成解析。
- catalog 有工作时检查 `completed_responses` 和 `catalog_admission_waits`，定位真实等待约束，不把所有等待计成 CPU 瓶颈。
- ISO 检查先解码旧成员日期，再按具体版次证据建审核规则；151 个未知 profile 不变成零日期或零收益。
- 最后核对净 host-year/EED 与权威账本。源文件已能取得仍不代表核心年度合格供给已经足够。

可只读查看近五分钟的真实 HTTP 阶段：

```sql
SELECT host, kind, http_status, COUNT(*) AS attempts,
       SUM(ended IS NOT NULL) AS completed,
       SUM(COALESCE(bytes, 0)) AS received_body_bytes
FROM source_network_permits
WHERE started >= CAST(strftime('%s', 'now') AS REAL) - 300
GROUP BY host, kind, http_status;
```

此 SQL 是 HTTP 收据视图；进行中大文件尚未记录完成字节，不能用它替代 worker 的实时下载进度。恢复前的 739 次 robots 成本继续保留，不会被改写成源文件成功。

## 6. 成熟实现依据与验证边界

- [RFC 9111](https://www.rfc-editor.org/rfc/rfc9111.html)，§4.1、§4.2、§4.3.4、§5.2：HTTP 变体、新鲜度、条件校验、304 合并与缓存指令。
- [RFC 9309](https://www.rfc-editor.org/rfc/rfc9309.html)，§2.4：robots 缓存及通常不超过 24 小时的使用期限。
- [Scrapy HTTP cache 实现](https://docs.scrapy.org/en/master/_modules/scrapy/extensions/httpcache.html)：实际 If-None-Match / If-Modified-Since、no-store 和 304 复用流程。
- [Scrapy robots 中间件](https://docs.scrapy.org/en/latest/_modules/scrapy/downloadermiddlewares/robotstxt.html)：同站点正在取得的 parser 由等待请求共享，取得后继续当前请求；本仓库为跨进程重启增加持久化操作状态。
- [ECMA-119](https://ecma-international.org/wp-content/uploads/ECMA-119_2nd_edition_december_1987.pdf) 与 [PyCdlib](https://clalancette.github.io/pycdlib/api/pycdlib.html)：ISO 字节日期语义和既有读取器。

验证包括真实本地 HTTP 服务完成“200 校验 → 文件 GET → 304 校验 → 下一文件 GET”、并发租约、跨重启、短 TTL、no-store、错误正文、访问窗、真实冷却，以及全部离线回归。工程结果单独保存在 [验证收据](../audit/engineering/source_robots_liveness_validation_20261203.json)，隔离 fixture 不写成生产吞吐。

300,000 EED/日相当于持续约 3.4722 净 EED/秒。用户当前实测为零，不能据此给出有限加速倍数；只有实际核心年度资格、全局差集和结算结果才能验证目标。本轮消除已证实的获取饥饿和调度空等，并让日期核查能利用已有结果继续前进。
