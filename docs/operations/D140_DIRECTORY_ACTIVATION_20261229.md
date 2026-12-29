# D140 云端目录切换状态与暂停点

北京时间 2026 年 12 月 29 日。本文记录本轮实际切换、目录激活和暂停修复时的证据边界。**新版已经上线，但持续发现、有效回执、可派发库存和结算收益尚未完成端到端核验；每日 300,000 EED 目标不能宣称达到。**

## 已完成的切换

候选源码为 `36c55d2`，其前一项提交为 `9e44c08`。两次确定性构建得到相同 wheel SHA-256：`1a197e73c8761311e373ffd46ec246059932abcb2a5a15480494a59db7b67049`。构建覆盖 428 个模块，labels 与 portal 均启用；独立 writer、备份和 group publication smoke 已通过。

- 主控已切换到上述 wheel，并通过 Unix socket 与 TLS 核验。
- 三台 Spot（e1b、w1b、w4a）均已实际切换，主控 `deployments` 记录再次确认版本一致。
- Windows 保持唯一实际实例。切换前恢复了旧实例未完成 journal 和 slot 24 CLAIM，没有启动第二个 publisher。
- 正式 wiring migration 已完成：eligible、replaced、previously_blocked 均为 0。无需也不应重复迁移。
- 第 215–385 批保持已完成状态，没有重启或重放。

候选构建记录中已有 343 项回归通过；本轮目录专项为 69 passed / 81.13 秒。本轮另行启动的完整回归在约 16% 处主动停止，避免与生产 Worker 争用资源，因此不能声称本轮完整套件通过。

## 八个目录服务已正式激活

2026-12-29 00:52:32（UTC+8），正式 apply 完成并登记八个独立服务：

| 服务 | generation |
| --- | ---: |
| directory-ariadne | 1 |
| directory-crln | 2 |
| directory-dlib | 3 |
| directory-education | 4 |
| directory-impress | 5 |
| directory-tidbits | 6 |
| directory-ukoln | 7 |
| directory-w3 | 8 |

登记使用同一历史清单快照扣账。新服务继承当前窗口的请求、字节、next_epoch、interval 和 backoff；旧 provider 保持暂停，没有重置时钟或改变旧服务归属。目录 feed 使用真实空增长画像，不伪造历史线索。已付目录页的同范围 `index_links` 可以继续发现后续目录，外部链接仍只是线索，不自动获得新主机访问权限。

激活记录时，Frontier、六个 support 服务和独立 directory unit 全部 active，MainPID 非零且 NRestarts=0。激活前后既有账本保持不变：

| 项目 | 激活前后共同值 |
| --- | ---: |
| BLOCKED tasks | 3,779 |
| PRODUCED tasks | 278,008 |
| TERMINAL tasks | 13,918 |
| attempts | 302,986 |
| attempts requests | 1,454,274 |
| attempts bytes | 44,987,309,385 |
| attempts unknown | 681 |
| CLEANED batches | 278,856 |

第一次 apply 因增长画像数据库的父目录缺失而失败。自动回滚恢复了原配置，旧服务保持 active，数据库没有目录登记。随后只清理了本次失败且内容已核验的孤立文件；修复父目录创建后，第二次 apply 成功。没有删除活库、回执、备份或既有任务。

## 目前观察到的供给信号

目录 unit 的轻量日志显示 `state=feeding`，八个服务已路由，其中 Ariadne 和 Tidbits 有内部库存，Education 最近记录为 `service_backoff_403`。最后一次汇总显示 demand/shortfall 均为 9、四个等待 Worker、两个 stocked services。

这些数字只是 feed 的内部预测和库存视图。**内部 ready、occupied 或 pending 不等于数据库 READY，不等于预算、robots、冷却、并发和节点能力全部通过，更不等于已经领取或结算。** Education 的 403 也需要按实际响应与服务退避处理，不能通过清空 clock 或绕过授权制造供给。

Windows 最后一份活动快照为 01:06:37（UTC+8），状态已从切换期间的连接不可用恢复为 `queue_wait`。快照累计 39 次 `document_verified`、81 次请求和 1,580,937 字节，但这些计数横跨切换前后的整个进程生命周期，不能归因于八个新目录服务。

## 尚未取得的生产证据

完整指标采集尚未成功，因此以下各项均保持未知，而不能填零或根据服务 active 推断：

1. 八个新 provider 的目录 attempts、真实失败原因及 `directory_index_received` 有效回执数。
2. `index.json` 与 provider、URL SHA、正文 SHA、bytes、node、lane 和 expires 全部一致的快照数，以及 invalid snapshot 数。
3. 新任务入队、到期 READY、真正可派发库存及未派发原因。
4. 首次领取 attempts、distinct task、实际 node 和 Worker outcome。
5. batches 的 reported、received、lost 与节点 outbox/push 状态。
6. Windows Receiver 的新目录 incoming、每批次最新 review 及净 EED。

Receiver 的 `net_eed` 是字符串数值，汇总必须显式转 `Decimal`，每批次只取一个最新 review；即便如此，也不能未经独立核验就冒称最终权威 A 或全系统净收益。

第一次指标调用在 300 秒后发生本地 SSH 超时，远端只读进程继续运行并已自然退出。将 discovery 分组改为利用 `lane='pages'`、激活时间下界和现有 `discovery_history(lane,issued)` 索引后，第二次调用仍在远端阶段超时，没有生成完整指标文件。第二次超时后的远端只读进程退出状态尚未核实；按暂停要求，不再发起生产查询，也没有强制终止进程。

因此，当前不能把查询超时简化成某一个已证实的 SQL 根因。恢复工作后应先确认没有残留扫描，再依据 QUERY PLAN 和分段计时定位。可考虑使用已验证静态备份的 rowid 高水位限制新任务范围，但该方案本轮没有实施或验证。

## 暂停点与保密边界

本轮暂停在“目录已激活、端到端生产指标未完成”的位置。没有伪造 send 文件、Worker 回执、审批、净 EED 或可派发库存；没有手工将失败任务改为 BLOCKED、删除 attempts、清空 failures 或强制重排队。真实年份、精确主机、冻结后缀、按年 B/A 去重、权属、来源定位和证据一致性要求均未降低。真正跨年刊仍保留两个刊期年，同一 occurrence 按年分别去重。

未触碰 AWS、SY2、紧急代理、防火墙或跨云冷备；未恢复 WARC/ARC，未重下旧原件，未执行包含旧 AWS/SY2 路径的收尾脚本，未在没有正式新 manifest 时执行 saved-only 第 386 批。

公开提交只包含源码和本脱敏状态说明。私有控制脚本、生产配置、数据库、回执、manifest、正文、凭据、完整运行状态和私有事件包均不在公开上传范围内。

恢复后的顺序应是：先核实旧指标进程已退出；用分段、有界查询取得目录回执和任务事实；再依次定位 READY 未领取、领取未完成、完成未收件或收件未结算的真实断点。每一步分别计数，不能以 active 或接口可调用替代生产收益。
