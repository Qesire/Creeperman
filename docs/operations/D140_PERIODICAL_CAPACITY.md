# D140 期刊大页补源

## 调度条件

期刊生产器只在确有补货需求时运行。已付费响应、已选入但未全部封包的版次、历史待分配页均先于新搜索。原 D112 服务端请求授权、请求成本、失败退避和供应方等待继续基于完整历史执行。一次调度最多申请一个新查询，未获授权的轮次不推进游标。

启用本版后，若同一查询已有第 4 页成功、总数超过 10,000，且随后第 5 页有明确的 HTTP 507 成本回执，就可以提前使用已见证的普通续页和日期子窗。未确认请求成本时仍走原有调度。历史恢复与目录试验各自保留搜索记录，普通 D112 调度只在两个计算轮次的 SQL 查询中剔除它们。恢复页经核验发出的版次以 `sent` 计数，不改写原来为零的 `added`。

提优只涉及下一次要查的目录页。候选来自完整页之后的下一页或已溢出窗口对半划分的日期区间，使用原有 1996–2001 年、访问条件、格式、排序和字段限制。已有成功或失败记录的规范 URL 不会进入加速选择，失败重试继续由原调度处理。连续两次提优后让出普通轮次，历史待发任务和单独目录试验仍有机会执行。已见过的早期条目可能使子窗前几页新增很少，子窗仍可依据母窗实绩安排后续完整页。

## 反馈与核查

排序先比较直接关联查询的正式净值、互证任务数和 B 外阳性任务数各自的单位时间表现。没有这些数据时，参考同系列已有的年度结算和明确 URL 实绩，再考虑有期刊、计算机或目录主题的历史查询。各层单独排序，不相加。层内按同一查询历次成功页的实际准入比例与剩余页容量排序。对未按年切分的集合续页，从剩余量中扣去其后相同集合分年查询已新增的条目。该估算只用于排序。

管理员可以只读方式在发现节点的 `periodical/discovery.sqlite` 查询。

```sql
SELECT s.id, s.state, s.received, s.added, s.sent,
       json_extract(s.cost,'$.requests') AS requests,
       json_extract(d.features,'$.capacity.mode') AS mode,
       json_extract(d.features,'$.capacity.metric') AS metric,
       json_extract(d.features,'$.capacity.observed.search_id') AS basis,
       json_extract(d.features,'$.capacity.observed.query_sha256') AS basis_sha256,
       json_extract(d.features,'$.capacity.observed.completed') AS basis_completed,
       json_extract(d.features,'$.capacity.observed.novel_vs_b_tasks') AS basis_novel,
       json_extract(d.features,'$.capacity.observed.corroborated_tasks') AS basis_corroborated,
       json_extract(d.features,'$.capacity.observed.net_units') AS basis_net_units
FROM searches s JOIN decisions d ON d.digest=s.decision
WHERE s.topic LIKE 'slice-d112-v2-%' ORDER BY s.id DESC LIMIT 20;
```

前三项计数描述当前搜索的返回条目、准入条目和封包条目。`basis_*` 对应决策引用的此前查询。未提供数据的项保持空值。新目录条目和封包条目都不代表已完成任务，更不能直接换算成净 EED。每份原件仍须通过原来的版次、预约、历史去重和原件见证检查。刊期不能单独证明文章中提及的网站在当年存在。

已有经核对的 D140 查询分组可通过原有 `measured` 导入。旧 D112 参考权值不会标成新线结算值。可选的 Python 参数 `Producer(query_outcomes=...)` 接受调用方已核对的逐查询映射，键为原始响应 SHA-256。每项包括 `query_attempt, query_receipt, attempted, completed, task_ms`，可另带 `novel_vs_b_tasks, corroborated_tasks, net_positive_tasks, net_units`。只接受与本地请求和收据相符的输入。提供净值时应同时提供阳性任务数。该接口只供调度读取，不写结算账本。

## 回退

退回上一版发现进程即可停止新提优。保留发现数据库、回执、查询页与已封包文件，继续按原游标发送。目录试验开关 `growth.json` 只控制题名试验和对应页内排序。其状态独立于已见证查询的分页调度。
