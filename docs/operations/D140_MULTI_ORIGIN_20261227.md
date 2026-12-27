# D140 实测下载窗口和多来源补件

[运行时代码 bcbaa76](https://github.com/Qesire/Creeperman/commit/bcbaa76694b13dd7dc4af61ed20b8d7f7a8c95de)沿用[直传 Worker](D140_WORKER_PARALLEL_20261227.md)和[持续派件](D140_DOWNLOAD_PIPELINE_20261227.md)的账本、许可与签收。实网采集使用隔离的 recorded 环境和本机 TLS 控制端。跨来源原件与 Pastinter 搜索是两项独立实测。限流来自受控试验。未部署，未访问生产 B/A，未结算 EED。

## 三个独立目录的真实工作

2026-12-27，发现节点在并行索引授权下取回三个目录，核对 URL、日期和链接，再按需求补件。每个来源最多保留两个待处理位置。一个常驻 Worker 同时处理 HTML 和文本，领取后自行请求原件。HTTPS 适配器在发起 curl 前核对活动授权和目标，保留响应与 curl time_total。控制链为本机 TLS、直传和 Inbox 签收。实网验证了远端响应，连接复用和公网控制链 RTT 需在部署端另测。

| 来源与本次筛选 | 目录候选 | 已登记 | 原件尝试 | 完成 | 签收批次 | 已用请求 / 上限 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [ibiblio Linux Software Map](https://www.ibiblio.org/pub/Linux/docs/LSM/) 逐卷核对站点字段与条目修订时间 | 9 | 8 | 8 | 8 | 27 | 18 / 24 |
| [INTERNET Watch](https://internet.watch.impress.co.jp/www/backno/kikaku.htm) 年份分区、月日、专题文字和同站路径同时匹配 | 26 | 17 | 15 | 15 | 15 | 23 / 24 |
| [Education World](https://www.educationworld.com/awards/past/months/arc_r0599.shtml) 1999 年 5 月网站评测原页 | 17 | 11 | 10 | 8 | 8 | 22 / 24 |
| 合计 | 52 | 36 | 33 | 31 | 50 | 63 / 72 |

去除上轮已检查的 LSM 2001-12-01 卷后有 **51 个候选**。16 个本轮候选尚未登记。每站按小时保留 24 请求、64 MiB 独立额度，发起间隔下限 2 秒，每站至多一件原件在途。63 次实际请求包括 3 份索引、27 次 robots、33 次原件。61 次 200，一次 404，一次 301。curl 留下 9,993,266 字节响应体，D140 读取 9,905,516 字节，差值是两份在读响应头后停止的错误或跳转正文。请求全部记账。

- 开发中先跑 26 件，停止派发并排空后再续跑 7 件，共用同一账本和索引。后段给新登记的教育评测增加跳转预留，最终版另补来源分类、故障隔离和反馈上限处理。下文的冻结证据重验、受控回放和 CI 对应最终代码。
- 以每轮首租约至最后回报计，合计 142.5575 秒。两段内租约并集也是 142.5575 秒，平均在途 2.343 件，峰值 3 件，折合每分钟 13.05 件完成。若以各轮最后签收为终点，合计 142.6628 秒。首轮开始至第二轮最后回报含中途停止共 211.1657 秒。若从第一个索引授权算到最终签收，共 354.5733 秒，包含 15.5145 秒并行索引和 127.8474 秒启动间隔。分段速率只描述开工期间。
- 对每次 GET 记录调用前时间 a、返回并保存后时间 b 和 curl 总耗时 d。实际 GET 必然覆盖区间 [b−d, a+d] 中非空部分。按区间并集保守计，Worker 至少 133.0023 秒有 HTTP 请求，其中 96.3575 秒至少两路重叠。单算原件 GET 分别为 96.6002 和 50.8320 秒。其余时间包含节流、解析、提交及测量边界，不能直接视作空转。
- 8 次 LSM 原件 GET 全部与其他站点成功原件 GET 重叠，最慢一次 7.301 秒。合计在这 8 段中其他源新领了 5 件，完成了 11 件，两者可重叠。在 Impress 和教育评测原件 GET 期间，其他源分别新领 4 和 6 件、完成 10 和 4 件。
- 教育来源的一件 404 保持 BLOCKED。另一件 301 用满旧的两个请求，已按原游标恢复为需三个请求的 READY。该来源只剩两个请求时，另两源继续完成 3 件，其中 1 件是在该时间点后新领。结束时教育两件各需三个请求，Impress 两件各需两个请求而仅剩一个。四件均保留，下个可用窗口才有机会派发。没有清空用量，限额之间不能互借。
- 31 条实时输出样本中有 7 条检测到仍在等待的慢件。实网 Worker 的 admission 样本均为 9，三个来源的实际并发上限合计仅 3，无法凭这组样本判断窗口伸缩。以全部 33 条权威回报判断交付，停机排空的两条没有实时日志。

## 窗口如何变化

令 P 为解析槽数、C 为控制连接数。自动 Worker 从成功且无退避、非迟到的网络租约取样。D 是各次 HTTP 响应头等待和正文读取之和，含 robots。H 是实际持有解析槽的时间，S 是取得控制连接后提交所花时间。长轮询、等待连接、等待解析槽和主动节流的睡眠不参与 D。至少三个有效样本后，对最近 2C+1 个样本各取中位数。

    τ = max(H/P, S/C)
    W = min(资源上限, max(P+1, ceil((D+H+S)/τ)) + 慢件数)

一个网络任务从获准到现在超过 D+τ，尚未进入解析、释放网络授权或开始提交，可临时多留一个位置。年龄包含获准后的等待，所以这个计数只用于探测。日志 download_ms、download_limit、slow_downloads 分别给出网络样本、窗口上限和慢件数。实际新领还看 target、admission、任务供给、内存、存储、控制压力和来源许可。缩窗保留现有租约和日志恢复路径。手动固定并发沿用原配置。

多源长轮询在某个提供方退避期间继续监听其他来源。开启[来源实绩排序](D140_SOURCE_PRICE.md)后，常规选件检查本节点尚未释放的网络授权。若授权年龄超过该来源平滑耗时的两倍，且其他可领取的来源存在，暂时优先选择后者。探索轮次、其他节点和已进入本地处理的任务独立。只有慢源可选时仍允许它按预算工作。新库的来源排序默认 off，实测在空队列上启用 rank。

**另一次实网续搜。** [Pastinter](https://dir.pastinter.net/) 从已收的 150 页继续沿已见表单和 Next 取 12 个新页。发现端保留最近 5 次成功页面 GET 的中位数，以 3.10 秒最小启动间隔估算窗口，并允许超过预计时间的未完成下载触发补位，受此轮 4 槽和提供方授权限制。12 次页面 GET 的中位数为 10.7333 秒，最大 25.2024 秒。前 6 次完成后的基础窗口为 3，后 6 次为 4，实际峰值 4。累计页面 GET 用时 148.1656 秒，从首个页面启动至末页签收为 56.569 秒。另有一次 robots 404。12 页均复用保留原件，签收 12 批，202 个条目与书目和证据定位逐项匹配。这里的累计耗时没有单路对照含义。

## 限流、慢源和恢复

1. **真实本地 TLS，合成负载。** 一台自动 Worker、一个解析槽、8 个独立服务。每阶段 24 件，给原件 GET 分别附加 5、185、5 毫秒等待，解析额外占槽 45 毫秒。各段最后 10 件的实测网络中位数为 11.184、192.226、11.154 毫秒，download_limit、target、admission 中位数同步为 **2 → 6 → 2**。72 件全部签收清理，峰值 6 路正文 GET。
2. **同时限流和长尾。** A 返回 429 和 3 秒 Retry-After，B 延迟 4.5 秒，C 从 B 开始后 100 毫秒起分批入队。两组各三轮，合计 288 件 C 任务均在 B 完成前签发并回报，其中 280 件在 A 解禁前领到，274 件同时完成。最慢一轮在双重压力结束前完成 34/48。六轮均未在禁期重访 A，解禁后该站另一件首次领取延迟中位数 3.70 毫秒，最大 343.97 毫秒。失败的那一件单独退避至少 30 秒，这组短试验未等到它重试。
3. **空档。** 六轮在 C 已入队数超过已签发数时，Worker 没有任何租约的累计时长均为零。各轮 C 自身租约覆盖率的中位数 98.153%，最长单次无 C 租约 23.46 毫秒，无 C 正文 GET 最长 140.35 毫秒。此分母可能包含暂时无法授权的排队工作。首个 C 任务从入队到派发的中位数 10.80 毫秒。

4. **真实原件、测得延迟与一次注入限流。** 最终代码在全新临时账本冷启动，从三个留存索引选取实网已验证的 31 件。一个 Worker、一个解析槽，保留两秒间隔、三路独立供给和 0.5 秒补件轮询。用本地适配器按各 URL 的 curl 总耗时等待，重复 robots 用中位数。首次教育评测 GET 注入 429，Retry-After 为 30 秒。两轮分别在禁期内新领并完成其他源 5 和 4 件。禁期内未再请求该来源，最终两轮均为 32 次尝试、31 件完成、50 批签收清理。用时从启动至末次回报分别为 144.210 和 144.476 秒，包含索引获取回放。
5. **30 秒中还剩多少调度空档。** 第一轮有 28.9315 秒持有租约，原件在解禁 55.2651 秒后重试。第二轮增加了时间分解。28.8621 秒持有租约，另外 1,124.60 毫秒两个备用来源同时处于强制间隔。扣掉这一段，剩余无租约时间分别为 2.72 和 10.55 毫秒，合计 **13.27 毫秒**。即使把全部剩余时间都算作可调度空档，比例也仅为 0.0443%。第二轮解禁后 2.7 毫秒已签发同源另一件。原件在 7 件同源工作完成后重试，距解禁 49.2682 秒。这里验证了来源及时恢复与原件最终交付，原任务没有抢占优先权。

[实网核验](../../audit/engineering/directory_field_20261227.json) · [窗口对照](../../audit/engineering/adaptive_download_20261227.json) · [三秒限流第一组](../../audit/engineering/cross_origin_20261227.json) · [三秒限流第二组](../../audit/engineering/cross_origin_repeat_20261227.json) · [三十秒回放](../../audit/engineering/directory_refill_20261227.json) · [复跑与空档](../../audit/engineering/directory_refill_repeat_20261227.json)

## 原件复核

8 卷 LSM 由专属 directory-lsm-v1 合同保留原始 gzip 字节，限制来源 URL、格式、签名和解压体积，再按原件校验。通用合同保留原编码限制。LSM 按同条目命名站点字段和 Entered-date 复查。专用解析逐项匹配 13,157 处，通用签收流唯一匹配 12,627 处。余下 530 处均为跨行歧义拒收。跨卷去重后，通用流匹配 1,234 个候选主机年，专用字段为 1,287 个。差集 53 个，涉及 49 个主机、336 处见证，已单独留在私有包的 lsm-review.json。未改写原证据流。Impress 和 Education World 分别观察到 319 和 23 个主机，含模板和后续修订。索引日期、网页日期和主机观察量均不能直接给目标站定年。

## 运行和复验

保持已有身份、来源独立账本、直传接收端和容量设置。以下是本轮 Frontier 配置片段，仅示意新增目录通道。片段中的 reserve_bytes 为隔离测试值。实际部署保留当前磁盘预留，合并已有 providers、claimants 和 workers，避免覆盖其他节点。来源隔离依照[手册](D140_RUNBOOK.md)，共享额度要沿用原提供方和历史。目录服务使用 recorded 和 Frontier 同机存储，Worker 在顶层 direct.nodes 中获准直传，设置 push 为 true，启用自动并发。

```json
{
  "directory_feed": {
    "root": "directory-indexes",
    "providers": {"lsm": "lsm", "impress": "impress", "education": "education"},
    "max_pending": 2,
    "exclude": ["https://www.ibiblio.org/pub/Linux/docs/LSM/LSM.2001-12-01.gz"]
  },
  "frontier": {
    "consumer_id": "pc",
    "workers": {"d": ["discovery"], "a": ["html", "text"]},
    "providers": {
      "lsm": {"hosts": ["www.ibiblio.org"], "requests": 24, "bytes": 67108864, "window_seconds": 3600, "interval_s": 2, "adaptive": {"initial_s": 5}},
      "impress": {"hosts": ["internet.watch.impress.co.jp"], "requests": 24, "bytes": 67108864, "window_seconds": 3600, "interval_s": 2, "adaptive": {"initial_s": 5}},
      "education": {"hosts": ["www.educationworld.com"], "requests": 24, "bytes": 67108864, "window_seconds": 3600, "interval_s": 2, "adaptive": {"initial_s": 5}}
    },
    "discovery": {
      "node": "d", "low": 2, "high": 6, "online_s": 180,
      "providers": {
        "lsm": {"requests_max": 2, "bytes_max": 3145728},
        "impress": {"requests_max": 2, "bytes_max": 3145728},
        "education": {"requests_max": 2, "bytes_max": 3145728}
      }
    },
    "publisher": {"reserve_bytes": 0, "claimants": ["a"], "parallel": ["lsm", "impress", "education"]}
  }
}
```

在已有控制服务和签收端运行时，分别启动两个进程。

```sh
python -m creeperman.d140 --config worker.json work --continuous
python -m creeperman.d140 --config frontier.json directory-feed --acquire --continuous
```

目录进程在有需求时申请 robots 和目录页授权。每站独立处理索引、退避、错误和补件。每个采集范围仅持有一份可核验索引。省略 `--acquire` 只读已留存的索引，仍会登记 HTTPS 原件任务。`exhausted` 表示这一批索引已遍历完，已入队的工作独立排空。可用 `--pause-file` 或 `--stop-file` 控制目录进程。新教育任务预留 3 次请求，仅跟进同站同月评测路径。旧单只有原解析器匹配且确因 `request_grant_exhausted` 阻塞时才可用 `resume` 的 `--requests-max` 提高该单预留，上限仍受提供方策略和当前可用额度约束。

私有包 Creeperman-multi-origin-20261227.zip 的 SHA-256 为 `8a56038abaefeb7f69891bd945fd73884b7a69c0230afbe01cbb3bbe828f2044`。从仓库根目录使用已安装 source、test、d140 依赖的环境，受控试验还需 OpenSSL 和回环 TLS。首条 Python 命令复核冻结数据，随后三项包含本机实时时序，比较不变量和分布。

```sh
export PYTHONPATH=src:scripts
export D140_DIRECTORY_INPUTS=/absolute/path/to/extracted
(cd "$D140_DIRECTORY_INPUTS" && sha256sum --quiet -c SHA256SUMS)
python audit/engineering/check_directory_field_20261227.py > "$D140_DIRECTORY_INPUTS/check.out"
cmp "$D140_DIRECTORY_INPUTS/check.out" audit/engineering/directory_field_20261227.json
python audit/engineering/check_directory_refill_20261227.py
python audit/engineering/check_adaptive_download_20261227.py
python audit/engineering/check_cross_origin_20261227.py
```

## 代码回归

[运行时代码 CI](https://github.com/Qesire/Creeperman/actions/runs/52086901661) 三个作业均通过。Linux 全量 5,959 项通过、46 项跳过，Windows 全量 5,958 项通过、47 项跳过，Temporal 5 项通过。本地 D140 回归 632 项通过、1 项因未挂载完整历史语料而跳过。最终代码另跑本轮相关的五个测试模块，47 项均通过。两组本地数字有重叠。上述配置片段在临时 Frontier 验证过缺少索引和没有在线节点时的行为。
