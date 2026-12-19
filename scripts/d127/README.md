# D127 领取与写锁

Hub 从集成代码构建，应用同目录的 cloud-hub.patch 以保持已部署的追踪模块字节格式，校验 hub.sha256。旧版 scripts/d122/cloud-hub.patch 会降级到 v1，不能与本版叠加。旧游标仅是调度提示，v2 首次扫描从头开始，既有 pull_id 按原回执重放。云端 Worker 仍使用 scripts/d123/cloud-worker.patch 和本目录的 worker.sha256。清单对应完整新构建，现有节点按角色更新实际调用的模块。

Hub 的队列和网络许可连接共用同一条进程内写入队列，先到先取得写事务，其他进程仍由 SQLite 仲裁。持久化、检查点、每次许可批准、上游节流、缓存保管及净 EED 核算规则不变。对普通领取，出现竞争且扫描已处理候选超过 40 毫秒时，在下一处可保存游标的位置让出事务。已有非空领取仍原子提交。定向恢复沿用原路径。未启用新的全局任务额度。

前台 node_supervisor 保存自己创建的子进程句柄，每次轮询回收已退出子进程。切换前用各自的 stop 文件排空，核对旧服务退出，再重启托管服务。进程角色有独立的 release_root 时，核对管理器自身的 PYTHONPATH。

运行 tests/test_hub_writer_order.py、tests/test_source_queue_groups.py、tests/test_node_supervisor.py 及 scripts/d125/verify.py。Windows 的进程身份用原生解释器验证，归档测试需要安装 dclimplode。线上以相同窗口统计 Hub 领取时间、写锁等待、Worker 许可回复、HTTP 206 成本、换租、提交与已结算 EED，重启跨窗的数据需标记覆盖范围。

新领取若等写锁至少 1 秒且仍有竞争，先保存空拉取回执和 writer_pressure 标记，返回 scan_pending。游标和尝试次数不变，重放返回同一结果。已有回执、缓存专用领取和指定恢复先按原语义处理。单次短等待没有触发条件。空闲句柄缓存依据启动时可用内存计算。队列连接在 8192 个 WAL 页时触发自动检查点，保留 SQLite 原同步等级。超过 200 毫秒的写事务记录入口函数和耗时，不记录 SQL 参数。

云端管理器仅升级 node_supervisor.py。GCP 的 Hub 发布目录保留原来未作为消费者使用的 source_worker.py（D126b），GCP 消费者单独使用 D126 的保管模式代码。云端构建清单用于从干净源码重建，现场核验应对比实际切换的模块及对应角色。
