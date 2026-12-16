# Windows 与 Azure 来源调度 D106、双云期刊采集 D104 运行快照

[按实测收益补货与索引预留](discovery106/win/README.md)

[Windows 持续排队时的扩窗与内存反馈](discovery105/win/README.md)

[三端调度、授权开销与实测](cloud104/README.md)

[双云连接故障隔离与验收](cloud103/README.md)

[Windows 退避计时基准修复](discovery102/win/README.md)

[单连接故障隔离与持续拥塞退避](discovery101/win/README.md)

[分阶段扩窗与实测](discovery100/win/README.md)

[时间戳互证、压力恢复和原件容量](discovery99/win/README.md)

[调度、回传、接管与新来源](discovery95/win/README.md)

[Windows 内存调节、分年增量统计与回归测试](discovery91/win/README.md)

本次切换保留同一来源访问互斥、目录与正文的独立传输、签收后清理和原有内存预留。处于活动状态的元数据和 OCR 请求仍然各走一条通道。Windows 利用已有的多任务窗口。见[实测](observations.md)。

## 版本与复查

在完整 Git 克隆中运行 `python runtime/d87/verify.py`。脚本按 Git 对象校验 548 项，其中双云 505 项、文件名过滤器 8 项、Windows 35 项。保留依赖的原始行尾。用于身份校验的 SSH 限定命令已将专用地址改为占位符，验证模板摘要，原始摘要单列。未上传连接配置、原件、队列、凭据和日志。

[双云清单](cloud.json)中的 git: 引用可用 git cat-file blob 加对象号读取。路径引用取自该提交中对应文件的原始字节。core/ 对应基础包，recall-d87-5c294093c1fb/ 对应 Azure 汇总服务独立发布包的 src/creeperman，其余路径相对于节点工作目录。各自的入口和实际发布文件见 [cloud104](cloud104)。两个节点保留原有协议识别码，传输实现另按 SHA-256 固定。目录检索代码在 [source61.py](overlays/azure/fleet56/autosupply61/source61.py)。除本次切换的模块外，基础包按之前清单继承。

Windows 运行清单在 [version102.json](discovery102/win/version102.json)。门户读取 CREEPERMAN_SSH_IDENTITY、CREEPERMAN_SSH_ALIAS 和 CREEPERMAN_SSH_DESTINATION。submit/batch/code/prepare_competition_batch.py 取仓库 scripts 下同名文件，其余计分器和权重表见 docs/competition/equivalent_english_domain_calculator。工作目录、分配池、基线、私有 SSH 客户端和系统服务配置须由部署环境提供。该快照用于代码核对和恢复。

## 运行策略

- 云端依据每类请求响应耗时的移动平均值与连续成功次数缩短等待。连续两次响应明显偏慢、超时或服务端错误会增加共享等待。拒绝状态、限流响应页、额度用尽和 Retry-After 会触发暂停或至少等到指定时间。未把原先的 7.5 秒、3 秒和每小时 8 次当成外部要求。单次请求和并发窗口仍受资源与来源约束。
- Azure 补货按分配需求、剩余库存和检索历史决策，12 秒为本地检查周期。库存充足时不发网络请求。Windows 私有传输根据队列余量调整检查间隔。传输原子落盘后可在旧请求等待期间唤醒，不再等待另一条旁路的退避到期。
- Azure 汇总保留日内增量更新。北京时间跨日时强制生成日期匹配的完整报告，同时覆盖核算过程中跨日的情况。旧快照只能用于复用校验过的清单前缀。