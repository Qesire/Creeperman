# D140 非 IA 目录和检索增量

## 运行边界

`discovery_growth` 在发现端处理公开题录、已解析页面的直接出链和旧检索摘要。它只提出新的元数据操作。原件仍需通过 `source_intake.candidate_admission`，消费仍由原有 changefeed 发布。检索命中、页面数和文件名不能产生年度记录或 EED。所有请求仍由 Catalog / Pages 的 HTTP 所有者通过原有令牌、robots、冷却、速率和重试逻辑发出。

每个问题由一个现有专名和一种资料关系构成。关系包括链接图、逐站抓取索引和站点目录。Zenodo 记录的旧详情任务由原生路由管理。生成器不会重发详情任务，支持资料派生检索，跳过待审的 WARC 标题、泛化搜索、登录区、旧清单和未见过的链接。检索中的年份仅帮助找资料，不决定任何网站的观测年。

| 来源 | 生成条件 | 消费边界 |
| --- | --- | --- |
| Archive95 | 已解析的同一版次详情直接指向列表，存在有效年份线索 | 本地已有的映射按版次排除。其他关系可单独检索 |
| KB | 已解析的 Web 馆藏直接指向同站馆藏、已标注的分类或登记表 | CSV 走文件入口。文件名中的日期不作定年 |
| Netpreserve | 项目目录的已观察链接，多个拼写只选择一个 | 精确项目路径。排除会员区、政策、会议和主页 |
| Webarchiv | 专题页指向专题索引，索引指向具体专题，专题指向 URL 清单 | 每一级都重新检查保留的父页。不得枚举猜测的子路径 |
| Zenodo、DataCite | 当前公开馆藏专名有明确的资料类型，目标 API 已启用 | 独立的单次检索，下一页仍需原生支持。既有检索和关闭操作排除 |

## 启用和回滚

`catalog.Producer` 已内置扩展。发现端的 Catalog 和 Pages 共用私有状态目录，默认不启用。仅允许主控维护人员更新该目录的 `growth.json`，Worker 和外部题录不能发布配置。保留发现服务中现有的 `catalog.seeds`、`catalog.scopes`、全部 `catalog.routes`、服务商合同、可用节点和网络授权。本文件只能选取其中的子集。

在保存 Archive95 旧映射的受信端生成配置。下例中 `mapping_root` 指向含 `sources.json` 与 `archives/` 的本地目录，`staging` 是已创建的私有暂存目录。将生成文件通过受控发布流程原子替换到主控 `catalog` 状态目录的同名文件。不要把清单或完整运行状态加入版本库。

```python
from creeperman.d140 import discovery_growth, discovery_growth_owner
from creeperman.d140.common import save

coverage = discovery_growth.archive95_coverage(mapping_root)
assert coverage
configuration = {
    "schema": discovery_growth_owner.CONFIG,
    "enabled": True,
    "hosts": ["archive95.net", "lab.kb.nl", "netpreserve.org", "webarchiv.cz",
              "zenodo.org", "api.datacite.org"],
    "exact_paths": [
        "https://netpreserve.org/projects/LinkGate/",
        "https://netpreserve.org/projects/collaborative-collections/",
        "https://webarchiv.cz/en/topic-collections",
        "https://lab.kb.nl/dataset/web-collection-chinese-netherlands",
    ],
    "retained": sorted(coverage),
    "consumed": [],
    "feedback": [],
    "min_scan_s": 1,
    "max_scan_s": 60,
}
save(staging / "growth.json", configuration, replace=True)
```

配置版本为 `d140.discovery-growth-config.v1`。没有旧映射清单时，先从 `hosts` 移除 Archive95。明确知道本地没有保留件的全新环境可声明空的 `retained`。已有历史采集应把实际已消费 URL 写入 `consumed`。可选 `feedback` 只读取运维方已经核验过的结算记录，每项含 `trial`、`settlement`、`source_url`、`new_count`、`net_eed`。激活器不会代替结算端验证回执，未知来源不得写入。相同正例只增加一次同题材扩展信号，零新增、缺失结算号或非正净收益不触发扩展。

只有存在真实已解析父页和直接出链的地址能成为新页面。既有范围内的新页面沿用原生授权。新增越界路径必须以完整 HTTPS URL 逐条列在 `exact_paths`。它只匹配该具体页面，不自动开放子目录、查询参数或 CSV。生成的检索按原有提供方执行，采用单次起点，后续分页和详情沿用原生规则。动态族首次出现时，只向缺失的查询规划器游标复制相同原配置的已提交进度。已有游标、原件发布游标和回执保持不变。

读取配置发生在主控有需求、进入生产者的下一轮。先处理未完成的发布日志。服务已加载激活器时无需重启。配置会在新请求授权前刷新。扫描只在已有的生产轮次内运行，不会单独发请求。没有目标变更时只读索引标记，扫描间隔无变化时加倍，到 `max_scan_s` 为止，出现新证据后回到考虑扫描耗时的短间隔。配置变化立即打断扫描等待。原有网络时钟、服务方冷却和机器授权全程有效。

撤回时删除该私有文件，或原子覆盖为 `{"schema":"d140.discovery-growth-config.v1","enabled":false}`。下一次生产轮恢复原有检索和页面权限，只重审可变状态，保留已完成、拒绝、已付费和处理中记录。需要立刻切断网络时仍由原有服务控制停发。检查当前状态为 `disabled` 后再回退服务程序。缩小 `hosts` 或 `exact_paths` 也只撤回失去资格的扩展入口。恢复同一原配置后重新启用，沿用原编号。

## 现场排查

主控状态目录中的 `growth-status.json` 记录最近一次状态变化或完整核验结果。它不会因每个空闲轮次刷新。原始配置和状态只供保管人读取。

| 现象 | 检查重点 |
| --- | --- |
| 无文件或状态未变化 | 确认路径为发现者的 `catalog` 子目录，检查授权是否返回 `demand`，还有没有待完成发布日志。既有配置无变化时检查服务日志和数据库状态 |
| `invalid` | 检查版本、显式开关、原生种子和范围、精确主机是否存在于 HTTPS 路由。配置错误会撤销扩展。以 `projection_` 开头的原因指向本地调查。修复后原子替换配置以重试 |
| `retry` | 调查期间另一连接更新了数据，当前轮不申请新请求，下轮重新检查 |
| `enabled` 但本次新增为零 | 区分 `result.catalog/pages` 与 `result.active_catalog/active_scopes`。前者只统计本轮新增，后者是当前授权数，包含已完成入口。对照 `planning`、`diagnostics` 和 `proposed_paths` 排查旧任务、关停、robots 及待审批页面 |
| 有队列却无请求 | 查看 `tasks`、`page_tasks` 的实际状态、原生 robots 记录、`cooldown`、`page_cooldown`、主控服务方预算及区域授权。只有确认没有发出请求且无挂起日志时才可在同轮改选其他来源。真实 429 的费用和冷却保留，本轮不再发第二个 GET |
| CSV 未发布 | 检查 `result.files[].status` 和 `decisions`。缺少原生文件候选时显示 `source_witness_required`。已有待审候选显示 `allowed`、`action`、`reason`、`target_years`、`format` 和 `format_binding`。文件名格式提示不提供准入授权 |

KB 的 Euronet 文件名和捷克专题的 `urls.csv` 均可落到已有文本解析器。只有裸链接时，前者可能缺少原件级见证，后者即使被识别为索引也可能缺乏目标年代覆盖。出版方明确的 DataDownload 归属和时间范围可以满足原件准入。文件名中的日期、专题名称和整份目录的年份不能赋予逐站日期。CSV 只通过常规 changefeed 发布，不补写候选或重复派发。

## 离线复核

不启动服务时，可用只读调查和同一时刻的基础配置编译计划。

```python
from creeperman.d140 import discovery_growth as growth

proposal = growth.plan(
    snapshot,
    seeds=seeds,
    scopes=scopes,
    providers=providers,
    routes=routes,
    retained=retained_mapping_urls,
    consumed=already_consumed_urls,
)
configs = growth.overlay(proposal, seeds=seeds, scopes=scopes, exact_paths=approved_exact_urls)
```

已有数据库可用 `discovery_growth_runtime.snapshot(db)` 读取。外部调查必须完整，缺少旧查询摘要时需要重新提取。配置预览保留原清单的相对路径，不能从其他目录直接加载含相对路径的研究资产。生产侧按当前数据库重新计算，不能让外部筛选结果替代审批。

在隔离库回放时，使用现有基础配置、完整的十条原件路由和研究资产。只在调查读入边界代入去敏投影，包含 36 个页面、93 个候选、93 条出链和 8,312 个历史操作摘要。五个 robots 缓存均已过期，实际取件仍需按原流程更新。26 个列表与本地版次映射重合。34 条待办 Zenodo 记录均有旧详情历史。编译出 18 条具名检索、4 个具体页面和 2 个 CSV 文件线索。两个 CSV 的最终状态应在保留原见证的主控上复核。

| 隔离库生产者步骤 | 新检索当前可调度数 | 新页面当前可调度数 | 检索总入口数 |
| --- | ---: | ---: | ---: |
| 初始配置 | 0 | 0 | 25 |
| 启用后 | 18 | 4 | 43 |
| 进程重启 | 18 | 4 | 43 |
| 关闭 | 0 | 0 | 25 |
| 重新启用 | 18 | 4 | 43 |
| 仅保留 Netpreserve 与 DataCite，关闭新增页面路径 | 1 | 0 | 26 |

以上用 `Producer.tick(lane="project")` 走真实入队与相关性检查，网络请求为零，重启未增加任务。另用纯合成数据验证了 CSV 缺少单件见证、缺少时间覆盖和具备出版方时间覆盖三种分支。数量只反映发现任务，无法据此推算生产吞吐或 EED。

```sh
python -m pytest -q tests/test_d140_discovery_growth.py tests/test_d140_discovery_growth_owner.py tests/test_d140_catalog.py tests/test_d140_discovery.py
```
