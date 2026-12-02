# 元爬虫产出队列，消费者持续验证

元爬虫在一次事务内保存候选、出处和版本。独立消费者可以在该事务提交后领取工作。目录或文件命中已有决策、超出本次采集范围、缺少原件时保留相应处置状态。普通外链继续作为种子；形成新的合格主机年度仍需该来源适用的证据、中心精查与审核。

## 启动两个阶段

已有 `source_watch` 进程的节点可以直接启动或更新光盘消费者。将光盘配置的 `source_db` 指向已有元库，使用相对于配置文件的路径。缺省情况下优先复用运行目录下已有的 `work/source-frontier.sqlite`，否则读光盘库自己的来源队列。同库和分库都支持按已提交的变更增量处理。候选经允许的版次根或已配置的页面范围路由，所需正文已保存时优先读取本地原件。[观察与路由](../src/creeperman/source_routing.py)

如果希望由同一个服务管理两级，在已有 `work/optical/optical.json` 中增加以下两个字段，保留实际的 `roots`、目录清单和光盘请求预算。示例取已知 DataCite 种子，每个 UTC 日至多 24 次目录请求。可在离线回放时把这个值设为 0。目录请求预算与各消费端的来源预算分别记账。

```json
{
  "source_db": "../source-frontier.sqlite",
  "source_discovery": {
    "seeds": "../../config/source_frontier_seeds.json",
    "providers": ["datacite"],
    "daily_budget": 24
  }
}
```

在仓库根目录运行下列命令。Windows 已受管的光盘服务只需在更新仓库和配置后再运行原来的 `local-node.ps1 -Action Start`。启动器识别 Python 源码或元爬虫种子文件的变化，复用原队列并等待已有消费者完成在途工作。Linux 可直接以前台服务方式运行同一个入口。[本机节点](LOCAL_NODE_DEPLOYMENT.md)

```sh
python -m creeperman.optical_watch --db work/node/optical-frontier.sqlite follow --config work/optical/optical.json
python -m creeperman.optical_watch --db work/node/optical-frontier.sqlite status
```

元爬虫使用独立的数据库连接。光盘消费者心跳的 `source_producer` 区分未配置、正在运行、已有持有者和失败重试；`last_tick` 显示实际请求和待查来源数。光盘心跳单独记录最近完成的目录和请求。一次性 `once` 只处理当次消费，持续服务使用 `follow`。

若一块盘的 CDXJ 已属于同一明确来源及原生家族，可直接监听它原有的分片目录。混合库存中的 SHA 能确认文件内容；正式的 source_id、来源家族和盘上位置仍需分别绑定。流式入口接收该目录直属、已写完、每片最多 16 MiB 的普通 CDXJ。

对于普通馆藏或索引页，在元库初始化实际获准的页面范围后，可用以下常驻入口。它复用该库的页面任务和已留存 HTML，并限制深度、扇出、robots 与每日请求。没有绑定原件的大文件和超出范围的候选保留在原待查队列。

```sh
python -m creeperman.source_pages --db work/source-frontier.sqlite init --scopes config/source_page_scopes.json
python -m creeperman.source_pages --db work/source-frontier.sqlite follow --daily-budget 0
```

有已确定的公开页面请求预算时，在第二条命令设置该数值并加上 `--allow-public-pages`。每个上游来源沿用现有预算所有者。

## 默认消费方式

| 情况 | 默认行为 |
|---|---|
| 生产者仍在写数据 | 不等导出整份 JSONL 或结束扫描；按源库游标交付。已有任务不重复创建，中断后继续。 |
| 单次公网读取变慢 | 保留一个物理请求在途。消费者继续提交本地目录、子目录和已完成成员；迟到回包保留记录。 |
| 下游 Worker 离线或跟不上 | 优先消费持久积压；默认每轮最多摄入、解析各 32 份，已保存待解析量达到默认 128 份时暂停继续搬入原件。这一水位作用于消费者摄入，元库继续保存线索。 |
| 短目录与长成员混杂 | 混合模式在 Hub 立即处理小于 64 KiB 的件。大件交远端领取，默认 4 秒宽限后 Hub 也能接手；未初始化租约时直接本地消费。 |
| Worker 反复上下线 | 按已完成结果提交，合并窗口 25 ms。慢件仍在处理时可在现有条数与字节额度内补领；未确认结果有本地 outbox。 |
| Worker 已有正文或负载变重 | 默认按本地原件索引决定先发清单还是直接传正文。解析先用一个槽，持续的大批次根据实测解析 CPU 成本启用最多四个进程。显式 `--slots`、模式、编码及已有配置仍有效。 |
| 本盘有冻结基线和 CDXJ 输入 | 每盘启动 `replica_stream worker`，在分片发布后就地精查。一边产生包，一边投递已完成的包；未确认包默认上限 8 个，到达上限后停止生产。Hub 的 HTTPS 接口可自动启动收件复核。 |

Hub 已保有同一 CDXJ 原件时，新协议可发送紧凑的逐行处置信息，由中心重建完整包并验证其摘要。Hub 缺原件时仍发送完整的基线外原行。可撤销的中心已审台账 A 始终由 Hub 应用。[按盘启动与复核](DISK_LOCAL_BASELINE.md) · [远端光盘 Worker 与缓存](DISTRIBUTED_TAILNET.md) · [CDXJ 上行对照](../audit/replica_reference_20261202.json)

## 首条结果和持续吞吐

Linux 合成回放沿同一组 480 份原件测量，每组运行三次。12 波各 8 份，相邻投递相隔约 120 ms；回到空闲后再突发 384 份短目录。独立进程读取 SQLite，记录首份展开结果的可见时间。每轮核对全部 480 份原件摘要、960 个待办子任务与 1,440 个带位置的目录关系。[完整计量与复现命令](../audit/optical_stream_follower_20261202.json)

| 入口 | 首份结果中位 | 最后一波到来前已展开 | 突发 384 份的端到端目录/秒 |
|---|---:|---:|---:|
| 原版，追加清单 | 15.05 秒 | 0/96 | 25.0 |
| 新版，追加相同清单 | 0.262 秒 | 75/96 | 643.6 |
| 新版，独立元库产出候选 | 0.258 秒 | 72/96 | 603.9 |

表中“独立元库”这一行包含元爬虫解析合成 HTML、提交候选、交付、原件解析及结果持久化。仅从元库最后一次提交开始计时，突发组的消费速率约为 1,382 目录/秒。各轮上游 HTTP 请求均为零。原件需从公网新获取时，应另记来源延迟与请求预算；竞赛产出另按审核合格的净 EED 计量。多 Worker、已预置正文、首条与长任务排空速度的对照见[Worker 试验](../audit/optical_stream_worker_20261202.json)。

另以 24 份 CDXJ 分片、25,296 条输入测量盘上 B 差集、HTTP 传输和中心复核。流式服务将第一份待审视图的中位延迟由 476.5 ms 降至 178.3 ms，全部完成耗时由 1.5354 秒降至 1.4470 秒。两条路径上传正文均为 247,884 B，逐一核对 5,064 条待审原行。该试验使用回环 HTTP 和已准备好的年度索引。[分片流水实测](../audit/disk_replica_stream_20261202.json)
