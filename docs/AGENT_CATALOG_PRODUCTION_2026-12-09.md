# 来源工作单与 PyBot 生产验收

2026-12-09，Azure Catalog 采用 `cd9d5d4`。来源 Agent 保留官方响应，RSI v2 对精确操作记录范围、版本和预算，Catalog 的常驻进程发起请求并封存实测。发布命令拒绝移除未封存的 epoch。已完成的响应可在进程重启后生成回执，复用同一响应字节。

## 实际来源操作

| 方向 | 保留证据及处置 |
| --- | --- |
| Internet Cyber Guide 第 3 期 | Archive95 报告第 2、3 期含 1997 年离线网页。保留的 590 B IA 精确查询绑定 `$.response.docs[0]`。生产 Catalog 发出 1 次详情请求，收到 4,477 B，结算耗时 1,181 ms。定位 205,613,056 B 的原始 ISO。|
| 第 3 期原件 | 初次交接在旧版 Source Hub 遇到 `not_original_metadata_witness`。用原样保留的 IA 文件元数据和 Archive95 范围见证生成精确描述符后，旧 Hub 重新准入，Azure Worker 实际领取。检查读取 24,772,608 B，记录 372 次 Range 和 81 个连续区间。已支持的遍历范围未找到可用时期见证，停在 `inspection_complete_without_target_scope`，释放了范围缓存。该回执保留了未支持成员数，当前结果为零新增。|
| Internet Cyber Guide 第 2 期 | 正式 IA 响应已核实独立原始 ISO 和大小。第 2、3 期的出处分别保留，续查应复用原有查询与详情响应。|
| The Net Power 1997-10 | IA 明确定位原始 ISO。目录可核实杂志附盘，Archive95 指向离线网页子目录。当前还缺能够进入原件准入链的可保留精确见证。|
| World Online Digest Turquoise 2.0 | IA 精确绑定原始 ZIP，内部为 MODE1/2352 BIN/CUE。覆盖不明，当前解析器不支持这条嵌套载体路径。|

[Archive95 来源目录](https://archive95.net/sources/#backlog) · [Internet Archive 第 3 期原生馆目](https://archive.org/metadata/internet-cyber-guide-03)

## 规则采用

真实 `discmaster-edition-origin` 规则通过 2 个训练和 4 个留出样本，留出包含 1 个正例和 3 个应拒绝的页面。另一位 Agent 独立从 DOM 验证了留出正例的标题、版次和 Origin，完整结构标签曾参考解析输出。范围为精确域和 `/browse/{integer}` 页型，只有符合结构、Origin 唯一性与已支持版次标记的页面才产出。规则在 Azure Catalog 和 Pages 两个来源库均经 `adopt-task` 采用，每库复用两份原页面生成两条观察。年份只限定目录页的版次。

## 运行入口

`source_frontier import-document --format ia-search` 导入保留的官方首屏查询及原始 URL。精确详情动作由 `discovery_epoch declare-catalog-detail` 绑定原始见证和成本，`catalog_epoch_service` 发布现有 epoch。声明同时进入调度隔离，常驻 Catalog 按已启用的提供者与来源族消费，通过现有速率时钟控制请求。异版 Hub 可读取原件描述符，同时保留对原件身份和时期的检查。

## 双节点版本核验

Azure 和 AWS 共 10 个业务角色及 3 个监管进程已统一到 `cd9d5d4`。逐进程核对启动路径和实际模块目录，两台主机各自核验 Source Hub 与 Optical Hub 返回 HTTP 200。Source Hub 第一次切换时旧监听器关闭后仍占用队列锁，产生了短时连接失败。释放已退场且无活跃租约、无请求许可的旧进程后，重新切换并验证了持久版本配置。临时转发已清理。

## 常驻爬虫自动补给

`e5a5e96` 识别保留馆藏页同一条目中的原始题名、历史网页内容说明、时期和定位。语义规则适用于不同站点。爬虫从这些见证生成题名和年度检索，并跟进带有匹配题名的精确馆目。初次枚举封存后，已见证的馆藏可按非重叠的入藏时间窗口检查新增记录。档案元数据只支持发现范围，原件和站点年度资格仍有各自的证据。

排序采用已封存的实际请求、字节、活跃秒、发现候选数和中央已结算 EED。馆藏的目录检索成本按题名与年度归集，中央结算先验按来源族与年度共享。每请求、MiB 和活跃秒各计一个调度单位。有多个可选范围时，每五次选择给低曝光范围一次探索机会。原件检查成本尚未归到这一排序回路。

北京时间 12:09 的生产快照中，Catalog 从一份已保留的公开馆藏页索引 9 条可用见证，自动安排 23 项操作，已封存 21 项，合计 21 次查询、18,687 B，活跃手工批次为 0。《Internet Cyber Guide》第 2 期的馆目自动进入原件阶段。该作业随后在 AWS 领取，源站节流仍延迟首个原件区间。实际排序收据已使用《Internet Cyber Guide》、CU Amiga 和 Komputer for Alle 的实测回执选择增量窗口。生产采样采用 Archive95 这份已有原文，本地回归还覆盖两个不同域的见证去重与原件交接。

两台主机均核验为 `e5a5e96`，旧版运行进程为 0，两个 Hub 从两台节点均返回 HTTP 200。Windows 回归 139 通过、2 跳过，Azure Linux 专项 54 通过。
