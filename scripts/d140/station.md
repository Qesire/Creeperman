# D141 独立目录常驻服务

服务名为 `creeperman-d140-directory-station.service`。工作目录与已运行的 recorded Frontier 相同。服务依赖原有目录计划器、限流与来源注册表、Worker、消费端、结算写入器和增长回执。单独启动搜索程序不能代替这些进程。

## 部署与复验

当某个常驻引擎已有正式净收益时，四次查询中的一次可以使用该引擎已有实收的短查询扩展年份、月份或站点范围。该类查询标记为 `adjacent`，有独立卡片，不能继承母查询的收益。含域名、排除条件和其他操作符的查询不参与这种扩展。原有检索计时、配额和实际发布归因保持不变。

1. 在源码根目录执行 `python -B scripts/d140/qualify_station.py <新回执文件>`。本轮资格检查核对 21 个测试文件、跳过项和执行前后的模块摘要。服务使用 Python 虚拟环境、Linux libpsl.so.5 及系统公共后缀表。
2. 生产状态目录是 `private/cloud/search-factory`。首次启用时冻结初始时间、账本修订号、已有发布主机和提供方标识，分别写入 `initial.json` 的 at、revision、hosts 和 providers 字段。已有正式发布中出现的其余发布主机记录在 `earlier-publishers.json`。升级沿用这两个文件。丢失基准时先从原始记录恢复，禁止重置基准来重新计数。
3. 使用 `directory-station.service.in` 生成单一服务单元，将 SERVICE_USER、LIVE 和 PYTHON 三个占位符替换为现有服务账号、工作目录、虚拟环境解释器的绝对路径。该单元由 systemd 管理。旧版四套 oneshot/timer 不能同时启动。
4. 升级时让当前步骤结束并停止单个常驻进程。在同一服务账号下持有 station、factory、probe、search、metrics、checkpoint 六个 collector_lock。按资格回执的 program 逐项核对 LF 换行后的模块 SHA-256，将模块置于 `private/cloud/search-factory/lib`。将 program 字典按 Python `json.dumps(program, sort_keys=True) + "\n"` 的 UTF-8 编码原子写入 `program.json`。文件摘要应等于该回执的 pin。不要改写正式 Worker 或账本。
5. 入口 `private/cloud/search-factory/directory_station.py` 使用现有基础 runtime 和 edition 模块目录，先导入经过验证的本次模块。入口逻辑如下，三个路径均由部署程序写为绝对路径。

```python
import sys
sys.path.insert(0, BASE_RUNTIME)
import creeperman.d140 as package
package.__path__[:0] = [STATION_LIB, EDITION_LIB]
from creeperman.d140.directory_station import main
if __name__ == "__main__":
    main()
```

6. 验证导入、释放锁、启用并启动该单元。检查 `station.json` 中 search、probe、review、peers、validation、measure、checkpoint 和 expire 的时间与结果，核对 `fresh.json` 里搜索、接入、回执及小时收益。主控的 PAUSE-directory、STOP-directory 和 4 GiB 磁盘保留线都能阻止新工作。

## 数据流和验收

- 搜索请求来自目录计划器。常驻执行端调用 [Wiby](https://wiby.me/) 和 [Mwmbl](https://developer.mwmbl.org/)，遵守冷却、退避和月度预算。原始结果保留查询、时间、有效查询、引擎、页码、次序和文件摘要。额外检索来自 connected，单独记账。只通过有原始卡片的正式入口接入。严禁拼接旧搜索历史或覆盖从 growth.sqlite 生成的 profile.json。
- 来源以公共后缀规则归并。先查旧来源排除表，再按单主机、公开 HTTPS、robots、隔离额度和已有历史验证。目录探测为后续原件下载预留完整额度。原件和 Worker 原件的摘要必须相同。
- 规则由可见日期、目录标题、重复列表结构和留出条目生成。原生解析器必须独立复现每个位置。具名链接的主机不能改拼写或通过后来的链接替换倒推年份。只有冻结 B 和已入账 A 都没有的主机年会进入正式发布。未通过的探测正文在 48 小时后清除，保留已采纳的证据和原始搜索卡。
- `fresh.json.delivery` 记录 READY 到期数、具备额度数、提供方时钟允许数、已被领取数和阻塞原因。origin_ready 仅表示来源侧条件满足，实际领取还受 Worker 兼容性和资源影响。不要把旧目录 forecast、原始网页数、规则条数当作可派发新任务。
- `fresh.json.hours` 按初始时间切分互不重叠的整小时。all_new 按实际发布时刻计本轮新增来源。found_in_hour 进一步要求发布方第一次出现在原始搜索结果中也在该小时内。unattended_in_hour 要求首次命中与最终采用的两张卡都来自常驻引擎。仅 closed 为真的小时进入 streak 和 automatic_streak，任一零增长小时清零。旧发布方、重抓、跨小时消化旧卡和仅获得候选均不能贡献连续增长。
- 通过任务、首次物理尝试、Worker 正式回执、批准书、发布修订、主机年首次入账追溯净 EED。疑似名称和主机拼写冲突的条目汇入 excluded_published，不进入新来源收益反馈。正式账本不可在此流程中改写。原始历史的全局统计可能包含这些疑似项。

## 规则和调度的校验重点

1. 搜索在独立线程内消费请求，持有同一搜索日志锁。大目录复核和发布不会堵住后续查询。四个查询位置中保留一个给计划器，其余用于探索、翻页和有实际净收益的目录类型。当某类目录取得收益时，两个常驻引擎可以学习它的检索方式，不能继承原查询的分数。
2. 优先按独立发布域选择候选，再限定每批读取的数量。各引擎按同一套卡片信息评分。不同的来源一起注册，每个来源依然使用自己的额度与时钟。已取得原件的卡片重新验证身份与摘要，不会因打分策略变化丢失证据。
3. 按结构分组的两份计数只用于单页原生复验，不得当作独立真值。旧规则可以按原版本复现。新版识别有明确范围的标题、连续编号栏目、具名项目子目录和带星期的时间戳。原生位置不匹配时只剔除相关条目。没有 450 条上限。主题词和软件名中的年份不会自动覆盖出版日期。
4. 对有原生文件声明、可见标题和对应列表结构的 Netscape 书签，仅用该链接本身的 ADD_DATE 确定加入年份，保留原始秒数和换算后的 UTC 时间。不使用文件夹日期、导出时间、访问时间或文件修改时间给整页标年。排除跨年时区边界和可疑的后期迁移地址。多年份原件按实际条目年份拆分结算。
5. fresh.json 的 by_format、by_search、by_publisher 可复核三种归因。注意区分未验证的候选、已交付原件、尚在发布的批准书和已发布的首次入账记录。持续验收只读最后一类。磁盘进入保留区时仍运行无引用过期正文的回收，不继续发新请求。

## 核对计划、验证与导出

生产检索依照收到的 search-plan.json 生成原始卡片。用 directory_engine.outstanding(rows) 计算未实发计划的索引。已落盘卡片优先按摘要恢复。每五次查询为旧计划补发保留一次机会。跨引擎、翻页和补发均保留执行标识，不能靠拼接历史填满计划。

年度验证保持现有窗口和原始 CDX 取证流程。显式网址仍然优先。每四个位置有一个供已加权、到期且未尝试的非显式目标。年度写账必须使用包含 annual_awards 指纹绑定逻辑的构建。可在主控工作目录用相同运行时执行 scripts/d140/frozen_reconciliation.py，以实际发布指针和冻结指纹逐键核对。该脚本验证指纹与 CDX 证据，不修改旧裁决，不声称已提交。

[最小判断](../../docs/operations/D141-growth-20261229/direct.md)先取原件的主机和年份。原件通过摘要核对后，`candidates.sqlite` 的 `original_mentions` 在规则识别前保存原件摘要、探测回执以及压缩的主机、年份和各自的字节位置。主机数是每份原件内部去重的数量。年份包括弱线索。不要把两列相乘或把位置计为收入。

目录定年按栏目、条目或明确整页的范围取证。原始决策保留可重放性。计量时核对原件摘要、原链接、位置、主机年和冻结策略，无法重现的条目见 fresh.json 的 excluded_published。

## 零结果与年份冲突

对实际返回零条的长查询，系统保留查询标识和已验证的原始回执。新短查询使用独立请求、原空结果的位置和摘要，不继承旧查询收益，不替代历史计划补发。短查询、翻页、计划、补发通过 mode 区分。

日期复核同时保留原件中的历史地址和冲突原因。对照 [EURid 年报](https://eurid.eu/media/filer_public/3b/48/3b48644a-821a-4fdc-bd7c-48188ec1753a/annual_2006.pdf#page=5) 和 [IANA 委派记录](https://www.iana.org/domains/root/db/exchange.html)，早于 2005 年的 .eu 和早于 2014 年的 .exchange 按地址冲突隔离。冷备与原始裁决不重写。只读差集在 chronology 中单列，原冻结分类与导出时额外拦截的条目应按主机年去重。

## 2026-12-29 增长分支

发布用 `qualify_station.py` 将 21 个目录模块和 4 个核验依赖一起封入 25 个摘要。`activate_station.py` 接受本地私有参数，核对旧清单和资格回执后排空服务。新程序保留原先的初始时刻、已见提供方、冻结账本和网络时钟。安装与生效分别记录在 `station-releases.jsonl`。跨版本时应先核对该日志、清单与实际进程，防止拿旧快照代替新程序实测。

`validation` 按实际生效时刻冻结训练资料，排除在途、旧卡、相同发布者及重复原件。原件内可重现不代表跨原件泛化通过。对从已获取的目录继续发现的链接，保留首次和采用位置，单列关联渠道，不能伪造搜索请求。原生收益可能受更早的未扫描父页影响，此时先进入待核。有关父页在有存活依赖时不参加探测原件过期清理。

`fresh.json` 提供运营快照。新增目录收益、归因变更、程序变化或有新的完整小时时，原服务的验证线程在隔离进程执行一次只读核验。已存在的冻结 B 索引须通过验证。临时导出只在本机核对，结束自动释放。不把当前完整累计账本再当作 A 输入一次，逐键从首次发布批次判定是否为新增。任何一笔计分缺失或权重不符即不更新检查点。程序、冻结配置、证据集合或归因变化后，未复验收益不能用于选词。其他业务继续写账时，先用临时硬链接固定本次发布。若新旧修订与摘要均可在同一发布表中核实，且原有目录记录、扣减与归因完整未变，历史复验结果只可用于选词。核对当前主表仍需当前摘要完全匹配。父进程持有临时目录，子进程超时后仍可释放。

受控环境内查看 `private/cloud/search-factory/growth-checkpoint.json` 的 trace 可关联搜索卡位置、采用卡、原件摘要、领取与交付时间、批准批次、发布修订、权重。用同一目录的 `frozen-audit.json` 定位被隔离主机年。两份文件只保存最近一次检查，必须与当前指针、清单和检查时间核对。要共享统计，使用 `python scripts/d140/growth_public.py private/cloud/search-factory/growth-checkpoint.json` 生成仅含数值的汇总。不得将原始流水、私有配置和原件提交仓库。

参考[增长分支实测](../../docs/operations/D141-growth-20261229/README.md)和[年度服务说明](annual_worker.md)。
