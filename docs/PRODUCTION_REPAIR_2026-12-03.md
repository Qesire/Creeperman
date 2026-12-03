# 2026-12-03 多来源生产修复

本次交付是仓库修改，由用户部署 Hub 和 cp-aws。未访问生产节点、未发起生产采集、未新增合格 host-year 或 EED。运行命令见[多来源部署手册](STREAMING_DEPLOYMENT.md)。

## 故障依据与修复

下表左栏来自用户提供的运行快照，不是本次重新测量的生产状态。

| 运行快照 | 对应修复与验收依据 |
|---|---|
| 最后 HTTP 为 16:08:43Z，最后进展为 16:06:28Z；到 23:36Z 仍有 tick 6161，`queue_empty`，已空转约 7.5 小时 | 存活心跳、在途 HTTP、持久进展分开；重启恢复旧实际时间；空队列报告耗尽或等待来源。配置根任务幂等入队；新来源可继续进入独立消费服务 |
| 请求从 205 到 279/384；AWS 回传从 31 到 33，全部非空 committed，只有 cp-aws | Hub 状态按实际领取、有效租约、唯一 committed 输入和最后确认时间列 Worker，不根据心跳或旧回执推断新增工作节点 |
| DataCite 60 次请求中 54 次 404，详情 DOI 来自 Crossref；浪费 120/日额度的 45% | 已观察注册方进入 DOI registry；未知 DOI 先查询 DOI Foundation RA，然后只请求对应提供者；完整搜索元数据复用；旧 404 与原响应保留，双路由任务迁移修复 |
| 120 次发现额度五分钟耗尽；24 个 Zenodo 详情因 providers 只有 datacite/crossref 而搁浅 | `null` 连续、`0` 暂停、正整数显式预算；根搜索 providers 与详情 detail_providers 分开。测试覆盖 24 个 Zenodo 详情被消费和第 121 次请求继续执行 |
| Temporal Server 存活，default 零业务执行；实际靠 optical hub/watch/worker 调度 | 通用 `crawler` 明确报告 frontier/lease 调度与实际组件；不启动空载 Temporal。原 Temporal 路径保留给显式提交的工作流 |
| 66 行 CDXJ 全属 `world-trade-center-news-pentagon.com` 的 2001 年 | 原行保留；报告 1 个唯一 host-year、65 条重复待审行；跨包、重启、A 更新后的当前视图不重复累加。资格裁决前净贡献与 EED 为 null |

## 多来源与节点职责

`local_node.runtime_plan` 根据配置组合以下独立服务：

- 控制端 `source_discovery`：Crossref、DataCite、Zenodo、IA、Wikipedia 的元数据发现及观察到的关系。
- 控制端 `source_pages`：普通网页范围、HTML 原件和出站出处；不依赖光盘。
- 可选 `optical_config`：光盘目录、指南及成员解析。
- 传输端 `optical_hub`：原件租约和 CDXJ 残差接收，也能独立于光盘来源运行。
- 消费端 `optical_worker`：原件解析；每个 `replica_workers` 条目则对应一块盘上的 CDXJ 与完整冻结基线。
- 审核端 `replica_hub` 或传输 Hub 内置消费：以当前 B/A 更新待审视图。

迁移先发布新的节点配置，再移除旧光盘配置中嵌套的发现生产者。保留原 `producer_path` / `source_db` 和所有已落盘状态；进程锁防止重复请求所有者。Windows 与 Linux 使用同一个 supervisor；Windows 通过只读系统 API 核对 PID、启动时间和可执行文件，不使用 `os.kill(pid, 0)` 探测。

## 容量、恢复与状态

默认解析槽位按有效 CPU、可用内存、当前解释器 RSS 和解析输入输出估计计算，可显式覆盖。单次 32 项/8 MiB 只是协议包，Worker 可跨包填充总窗口；确认和续租均分包。光盘不同主机的 HTTP 可并行，同主机继续遵守 robots 与真实下一次允许时间。来源 API 和普通网页服务目前各自逐个请求，真实响应头和上游规则决定节奏。

恢复逻辑保留每次物理请求及失败收据。429、5xx、网络中断和遗留 started 请求各有可恢复身份。401/403 不再冷却到 9999 年；授权等待、下一次探测时间与失败原因可见。robots 的 HTML challenge 或非预期重定向不会触发零间隔热循环。共享来源库的首次迁移采用事务锁并在事务内复查 marker。

Windows 首轮 CI 还定位了一个实际调度错误：无访问窗口限制的当前时间经 datetime 微秒舍入后可能略晚于原始浮点时钟，导致零间隔页面被错误延后。修复保持原始就绪时间、使用同一次时钟采样比较，并在零间隔时跳过请求间隔等待。冻结亚微秒时间的两项回归在修复前稳定失败，修复后通过；真实 Crawl-delay 与 Visit-time 继续生效。

所有组件独立刷新存活心跳。慢网络和长时间分片处理不会被误报为进程死亡，心跳刷新也不推进 last progress。停止使用实例独有的 stop file；即使来源种子文件在更新中被移动，已有受管进程仍可排空停止。

## 已执行验证

复现完整本地测试所需的依赖与命令（包括测试环境已安装的 Temporal SDK）：

```sh
python -m pip install -e ".[test,archive,source,parquet,media,transfer,worker]"
RSIFORME_ROOT=PATH_TO_FIXED_RSIFORME python -m pytest -q -rs tests --ignore=tests/test_temporal.py
```

跨仓契约使用已有 RSIforme 检出。测试环境的依赖安装位置与执行路径不写入生产配置。

Linux / Python 3.12 最终完整本地结果：**558 passed，1 skipped，36.46 秒**。唯一跳过项是 Windows 进程身份与 PowerShell 监督测试；实际 Temporal Server 集成由独立 CI job 执行。本地仅有第三方 anyio/pytest 弃用警告。`git diff --check` 通过。

具有实际辨识力的行为验证包括：

- 真实子进程运行纯 catalog/pages 控制节点，无光盘配置和 Temporal；幂等启动、单组件退出后恢复、保留数据库、无效新种子配置下仍可停止。
- 真实本地 HTTP Hub 同时发出 40 个解析任务，超过旧 32 项总上限；4096 字节窗口容纳 40 份、280 字节窗口仅容纳 20 份 14 字节输入，证明总字节背压仍有效。
- 正确 DOI 注册方单路由、旧错误队列迁移保留 404、跨旧两页限制恢复 cursor、暂停后恢复日预算、详情 provider 与根搜索独立。
- 66 行/1 host-year；两包 67 行仍为 1 个唯一项，重启不累加，A 接受后为 0，撤销后恢复。
- robots 异常正文四轮只发起一次请求，后续等待真实冷却；长 Crawl-delay 和 UTC Visit-time 得到可观察的下一次允许时间。

Windows 原生进程/PowerShell 与实际 Temporal Server 集成由仓库 CI 单独执行。CI 结果以该提交对应的 Actions 为准。本地回环、测试 fixture 和行为回归均不作为生产吞吐或采集收益。

## 工程数据与生产证据

12 份历史合成基准或工程回放报告移至 `audit/engineering/`，保留原内容和可追溯性。主 README 与部署文档不再把这些数据当作生产速度或来源贡献。耗时 Windows 合成性能对照仅在 workflow_dispatch 显式启用时运行；通常 CI 继续运行功能、恢复、计数及跨仓契约测试。

实际原件、候选池、凭据和请求账本留在执行节点；没有把测试输入接入默认生产来源。已有正式历史结算数字没有因本次修复改变。

## 保留的业务边界

元数据发现、普通网页和目录解析会提供真实待办与原件；文件下载、其他格式解析及年度资格审核仍按来源适用的入口执行。`annual-cdx` 已有完整年度分页和断点，`competition_cycle next` 负责预留，执行后 `finish` 回写，`settle` 读取明确裁决与当前 A。不能从进程存活、搜索成功、原件解析或待审数量推导整个资格判断链已经自动完成。

官方接口依据：[DOI 注册方解析](https://www.doi.org/the-identifier/resources/factsheets/doi-resolution-documentation)、[DataCite 游标](https://support.datacite.org/docs/pagination)、[DataCite 限速](https://support.datacite.org/docs/rate-limit)、[Crossref 访问与限速](https://www.crossref.org/documentation/retrieve-metadata/rest-api/access-and-authentication)、[Zenodo API](https://developers.zenodo.org/)。
