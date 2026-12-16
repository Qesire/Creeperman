# D99 采集与时间戳互证

同一主机、同一年有两个可区分的来源时间即可互证。同一提供方、系列、URL 或摘要均可。抓取时间、入池时间不参与互证。时间字段取 capture_timestamp、field_date 或版次内部 stamp。时区归一，只有年份、无日期或粗细不同但时间区间重叠时不推断互证。每键只计一次，互证子集不叠加到总权重。

- Windows D99 的 dates96.py 与 replay96.py 按主键分页，保留两条可定位的证据引用，交叉统计写在独立数据库。每轮记录首尾批次版本。原池的文档分组统计仅用于旧版兼容。独立来源的首见以本机证据池为参照。
- Azure 的 cloud96/dates96 在文件名过滤器发布的批次范围内增量重放，跳过 rejected 位置，只统计当前有效主机年。用 SQLite 保存最早结束和最晚起始的原件区间与相应批次、行号。衍生库采用 WAL 批量提交和 FULL 同步。部署采用低优先级的半小时临时 systemd 定时器，重启后需重建定时器。计分入口未改动。
- AWS 的 cloud96/pack96 在领取新原件、准备额外传输时扣除 4096 MiB 运行空间及 64 MiB 写入余量。旧租约、恢复中的传输、物理空间心跳均保留。快照包含这一独立发布包的改动文件。其余依赖沿用既有 pack77。仅在大任务结束、空间恢复后才允许切换。容量不足时优先领取可容纳的原件。
- 传输控制保留来源冷却、拒绝停机和连续超时降档。冷却前发出的响应不赚取快速恢复资格。冷却结束后连续成功、窗口受限且正文积压时，可恢复一个旧槽位。所有实际请求仍按提供方时钟签发。
- 新入口包括 [LWN](https://lwn.net/archives/)、[D-Lib](https://www.dlib.org/back.html)、[Stanford](https://web.stanford.edu/group/swain/nsflibnews/index.html)、[Trinity](https://www.cs.trinity.edu/~rjensen/book99b.htm) 和 [Buffalo](https://www.acsu.buffalo.edu/~ulcjh/bh199rr.html)。固定路径、独立时钟、保留来源响应的退避要求，未跟随重定向。新增 ERIC 原件须匹配封面编号和出版日期。Trinity 的 2001 年四期书签按原季度记载，季度互证用于 Windows 独立来源池。没有保存原件副本。

运行时状态、连接参数、私有账本及部署脚本未入库。完整克隆可运行 python runtime/d87/verify.py 检查提交中的运行文件。
