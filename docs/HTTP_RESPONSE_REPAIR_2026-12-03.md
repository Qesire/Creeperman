# HTTP 响应修复、离线恢复与待审核诊断

本轮修改基于 `cc1c037`。用户部署侧报告：当天 913 次请求中，671 次为 HTTP 200、JSON 类型但 `JSONDecodeError`；已逐字节核对 DOI RA 与 Crossref 各一条，发现正文后残留 chunk 结束标记。其他 669 条属于同签名候选，尚未逐条核实。仓库侧没有读取这些生产存体，不能将 671 写成已经确认或已经恢复的数量。

用户同时报告三节点服务存活但队列空闲、145 个来源 `review_pending`，三节点 `source_review.rules=[]`。账本仍为原有 490 hostname-year / 317.1713 EED。本轮只修改仓库和执行隔离测试，由用户部署；未改运行服务、转发器或生产账本。

## 1. 修复实际读取路径

共享 `source_frontier.http_fetcher` 的无上限读取改为 `response.read()`；只有明确设置正整数 `max_bytes` 才调用 `response.read(max_bytes + 1)`，多读一字节用于识别截断。catalog 与普通 pages 共用该实现，生产的 `null` 保持连续、完整读取语义。

旧版 CPython 的 chunked 读取会将负数传入底层读取，已经消费掉第一个块长后直接读到 EOF，使剩余块边界混进正文。这不是 DataCite 或 Crossref 返回的正常 JSON 字段。当前开发环境 Python 3.12.16 已对负数作归一化；因此回归同时使用真实回环 HTTP 和 CPython v3.11.8 的旧负数分支控制，避免只在已修复解释器上测试而漏掉旧部署。依据：[HTTPResponse.read 官方接口](https://docs.python.org/3.12/library/http.client.html#http.client.HTTPResponse.read) · [CPython v3.11.8 实现](https://github.com/python/cpython/blob/v3.11.8/Lib/http/client.py)。

正常网络读取不作 JSON 尾部清洗。无效 JSON、额外对象、非完整正文继续失败；不能用删除尾部字符掩盖服务器错误。未来收据保留 `transfer-encoding`、`content-encoding`，便于区分线上传输与正文问题。

同时修复两个相邻故障：

- `IncompleteRead`、错误状态行等 HTTP 协议异常不再穿透 catalog/pages 的收据处理而导致进程退出。能取得的状态、头和部分字节进入 `transport_error` 收据，按原退避逻辑等待重试。
- 有显式大小上限时，若读到 EOF 的字节不足声明的 Content-Length，仍判传输不完整；正常取得 `cap + 1` 字节则保留既有截断语义。chunk 中途断开时，合并 CPython 异常链中已完成块与最后未完成块的部分字节。

这次改动不增加人为预算或缩小来源范围。恢复后发现新的真实后继任务，正常服务会继续消费，仍服从同一预算所有者、robots、提供者间隔和 Retry-After。

## 2. 恢复已付款取得的响应

新入口 `source_recovery` 默认只读扫描；`--apply` 才将严格验证后的恢复结果提交。它不执行 HTTP，不重新安排原失败请求，不做网站年度审核。

下面的大写路径参数须替换成节点配置中的现有路径。报告目录应已存在，输出文件必须是新文件。

```sh
python -m creeperman.source_recovery --db ACTUAL_SOURCE_DB --out work/catalog-recovery-plan.json
```

候选选择是 `HTTP 200 + invalid_response` 且错误为 `JSONDecodeError` 或 `UnicodeDecodeError`；后者可由 chunk 边界落在 UTF-8 多字节字符中间触发，生产数量未知。继续逐条检查：

1. 存体存在，SHA 与原请求收据一致，保留的 Content-Type 为 JSON。
2. 恢复任务身份与原 provider/action/spec 一致；已保存的长度、编码信息不能反驳 chunked 解释。
3. 只能从完整字节中找到唯一的合法块结构和 JSON 重建。验证后续块长、CRLF、结束块；支持多块和 UTF-8 跨块。
4. 原 provider 的正常解析器接受重建结果。DOI RA 还必须对应这次请求的确切 DOI。

旧收据没有保存 Transfer-Encoding 时，报告明确记为 `null`，并写明判据是唯一结构匹配；不会补造历史响应头。含歧义、非空 trailer、不支持的 chunk 扩展、缺字节、冲突长度或不符合 provider 数据结构的条目保留 `unrecoverable` 及原因。程序不会用 `rstrip` 或“取第一个 JSON 对象”猜修。

停止持有 catalog 锁的采集器后执行：

```sh
python -m creeperman.source_recovery --db ACTUAL_SOURCE_DB --apply --out work/catalog-recovery-applied.json
```

若 catalog 属于合并的 `creeperman-node`，按该节点现有 supervisor/unit 优雅停止。恢复入口使用同一个排他 catalog 锁；仍有采集器持锁时立即拒绝，不等待抢占或绕过锁。只读扫描不要求停机。

每条成功恢复在一个 SQLite 事务中完成：保存独立派生正文、运行与在线请求相同的观察/DOI 注册方/后继任务/分页投影、将当前任务投影置为 parsed、追加不可修改的恢复收据和一次 `recover` 指标。原 `attempts` 的状态、时间、成本、原 SHA 与原始坏存体完整保留。导出会附带 `catalog_recoveries.jsonl`，说明为什么当前任务已解析而原采集收据仍为失败。

再次运行已完成任务只报告 `already_recovered`，不会增加观察、候选、请求或指标。中途退出后重新执行同一命令，已提交事务被识别，其余任务继续；不要删除旧收据、清空队列或全部重置为 queued。可用重复 `--task-id` 参数只检查指定任务。

本入口只处理 catalog 的上述 JSON/字符解码错误。用户已检查的 pages 主机使用 Content-Length、尾部干净，没有证据支持批量改写历史 HTML；未来 pages 已共享正确读取路径。

## 3. 明确审核阻塞，不把元数据数量当收益

490 行 A 是已结算的 exact hostname-year 集合，不是未来来源的允许名单。新 Zenodo 原件、Archive-It 或其他来源能否用现有 `capture_index`、`native_page`、`dated_directory` 等规则，取决于具体记录的出处、原 URL、日期语义、状态/MIME 及定位，不能仅从托管平台名称判断。

`rules=[]` 会使来源资格裁决停在粗筛之后；它不证明全部 pending 来源只差一条配置。无日期、核心年份外、只有引用、格式拒绝或缺基线资产等情况必须分别识别。新只读命令从现有小清单给出这些分支：

```sh
python -m creeperman.source_review_status --queue-state ACTUAL_HUB_STATE --config AZURE_NODE_JSON --out work/review-status.jsonl
```

需要逐键原因时显式读取并验证 sidecar：

```sh
python -m creeperman.source_review_status --queue-state ACTUAL_HUB_STATE --config AZURE_NODE_JSON --inspect-sidecars --out work/review-status-detail.jsonl
python -m creeperman.source_review_status --worker-state ACTUAL_LOCAL_WORKER_STATE --config LOCAL_NODE_JSON --inspect-sidecars --out work/worker-review-status.jsonl
```

输出为每来源一行，末行 summary。`--job` 可定位任务；`--summary-only` 只输出汇总；Hub 默认排除 settled 项，可用 `--include-settled` 包含。报告区分旧审核规则与当前配置，并列出可能适用的 profile、仍需核查的字段及有限定位样例。提纲不是可直接激活的配置，不生成来源放行规则。

默认不读取原件、parser 正文、B/A 或 sidecar，不修改业务状态，不访问网络。显式 sidecar 检查才流式读取、验证 SHA 和字节数。Hub 上远端缓存路径只标记位置未核查；本机仅检查缓存存在和尺寸，不能把这一检查称为完整 SHA 复核。每来源唯一键相加仍可能跨来源重合，全球新增字段保持 null。

审核具体原件并形成来源绑定规则后，再按[节点审核文档](SOURCE_LOCAL_REVIEW_2026-12-03.md)执行 `--rereview-only`。现有重审会重用原件和 parser，跳过能力/策略未变的已完成项；不必把全部来源重新下载。未知政策或证据缺失的来源继续保留 pending，不能一键标为 approved。

## 4. Windows 与持久入口

上游新增 `spawn_context.py`，将四个建池点统一到专用 spawn context：普通来源解析、来源重审、光盘解析及本地批处理。Windows 仅为这些 pool worker 加 `CREATE_NO_WINDOW=0x08000000`；其余进程创建行为不作全局猴补丁。复用当前 Python 的 Popen 构造器与私有 WinAPI 代理，保留 venv、句柄、序列化、其他 flags 和 startup info。其他平台保持普通 spawn。

用户先前在 Windows 上验证的本地补丁不在当前仓库副本中；上游按同一根因实现，并用独立 Windows CI 测试 detached parent → 4 个不同 worker → 12 个任务及所有 console handle 为 0。更新前保全用户已有本地编辑，按 diff 合并，不用覆盖工作树解决冲突。[微软创建标志说明](https://learn.microsoft.com/en-us/windows/win32/procthread/process-creation-flags)。

公平性回归移除固定睡眠及相撞的 10 秒解析等待，改为等待心跳实际出现 parsing 与 downloaded 背压状态，再启动第二 worker。保留所有任务、租约、ACK 和零失败断言；修复已能确认的测试时序问题，不据此宣称解释了用户每一次随机失败。

长期入口采用真正 Hub 所在节点的 `tailscale serve --bg`。当前多来源部署使用 Azure 回环 8790、独立 HTTPS 8443，命令见[多来源升级](SOURCE_CONSUMPTION_2026-12-03.md)。如果实际 bind 不同，使用实际 Hub 地址，不能把未知 Python 转发器的端口直接当作 Hub。

Tailscale 官方说明 `--bg` 配置会随设备重启及 tailscale down/up 恢复。Windows 需要无人登录在线时，还应使用 Run unattended。仅重启 `iphlpsvc` 不能代替验证自建 Python 转发器的启动项、目的地址与健康检查。仓库未包含用户的 `source-hub-forward.py`，本次未改其配置。[Serve 持久化](https://tailscale.com/docs/reference/tailscale-cli/serve#effects-of-rebooting-and-restarting) · [无人值守](https://tailscale.com/docs/how-to/run-unattended)。

保持既有 systemd 单元 enabled，部署维护期间 stop，完成后按已有拓扑恢复。用户的持续生产目标没有改变；不为队列暂时为空而永久取消自启。转发入口就绪后，用真实带令牌状态请求、一次完整来源租约/提交和机器重启验证持久性；单次 TCP 端口可连接不足以证明它。

## 5. 本轮验收与指标

新测试覆盖：真实 HTTP framing 与旧解释器分支、DOI 注册方恢复、明确上限与截断、HTTP 错误/半块失败、离线恢复的幂等及回滚、原收据不变、禁止网络访问、只读审核诊断、真实 spawn pool 和 Windows 无窗口子进程。测试对象全为隔离 fixture，不进入生产累计。

新增 `discover.parsed_responses/invalid_responses/truncated_responses/transport_errors`，避免把 HTTP 200 当作有效消费；离线补回使用单独 `recover` 阶段。都随既有批次事务提交，无逐观察行 instrumentation、后台历史重扫或新指标守护进程。原指标历史不改写，跨升级窗口必须注意新计数覆盖范围，具体口径见[指标说明](PIPELINE_METRICS.md)。

部署后须以恢复报告的 `recovered/already_recovered/unrecoverable` 实际数量、有效新观察/文件候选、请求收据和现有 EED 结算数据验收。671 是待检查签名数量；不能预先承诺 671 全部可修，也不能把恢复的候选数当作新增 EED。
