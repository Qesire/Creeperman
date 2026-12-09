# 每块磁盘就地筛查冻结基线

同一台服务器可以让各盘各持有一份完整的冻结年度基线 B，并在本盘运行一个 CDXJ 生产进程。每个进程读取本盘的原件、年度 TXT 和稀疏索引，只把 B 之外的原始捕获行发给 Hub。冻结 B 的身份同时绑定六个年度摘要、计分模型和主机名规范化版本。持续变动的已审台账 A 由 Hub 在入库时读取。这样 Worker 离线期间 A 更新或撤销，原件仍可在 Hub 按新版本复审。[索引实现](../src/creeperman/baseline_index.py) · [原行筛查与导入](../src/creeperman/replica_transfer.py)

按现有审计清单累计，真实六年 TXT 每份共 **2,903,845,587 字节（2.7044 GiB）**。每块盘另需预留本地索引、原件和待交付包的空间。[冻结基线年度清单](../audit/baseline_summary.json)

## 在每块盘首次准备 B

把同一版六份 `1996.txt` 至 `2001.txt`、审计清单及模型复制到每块盘。保留清单中指定的基线目录名。下面以 Windows 的 D 盘举例。Linux 将路径换为实际挂载点，例如 `/mnt/archive-d`。从同一份仓库安装 `python -m pip install -e ".[local]"`。

```powershell
$disk = 'D:\archive'
$base = Join-Path $disk 'merge261121-3'
$audit = Join-Path $disk 'authority\audit.json'
$model = Join-Path $disk 'authority\model.json'
$index = Join-Path $disk 'indexes\exact'
python -m creeperman.replica_transfer prepare --baseline $base --audit $audit --model $model --index-dir $index
```

在每块盘记录 `prepare` 回报的 authority，核对为 Hub 使用的同一值。各盘自行建立索引，后续复用。程序校验年度 TXT 的字节摘要、主机顺序和去重数。若将索引文件直接从另一块盘移来，文件身份变化会导致重新校验或重建。批量跑同一目录时，索引一次打开，可在同一进程内跨分片复用。本地空间预算包括一份完整 B、各年的索引文件、待上传批包和仍待保管的原件。复制 B 的一次性传输应单独计量，用本地盘间复制可以节省 Hub 的网络出口。已具备完整 B 的盘可以对每个候选年度主机名精确查证，单凭 Bloom 阳性筛除会丢失新键。

## 每盘持续消费

把已写完的 CDXJ 分片通过同卷重命名发布到输入目录。以下命令持续发现新分片，在本盘精查、生成增量包，并在后台将已完成的包交付给 Hub。Worker 重启时沿用同一状态目录。每盘给出自己的输入及基线路径，可复用在上节准备好的索引。首批抵达 Hub 后即可入库。[常驻链路与监控](STREAMING_DEPLOYMENT.md)

```powershell
python -m creeperman.replica_stream worker --directory D:\archive\cdxj --baseline $base --audit $audit --model $model --index-dir $index --source-id collection-a --origin-family preserved-a --hub https://hub.example-tailnet.ts.net --token-file work/private/worker.token
```

## 在原件所在卷一次生成残差包

```powershell
python -m creeperman.replica_transfer pack-directory --baseline $base --audit $audit --model $model --index-dir $index --directory D:\archive\cdxj --source-id collection-a --origin-family preserved-a --out D:\archive\outbox
```

每个输入是该目录直属的未压缩 `*.cdxj` 分片，大小上限为 16 MiB。同一版基线内的 exact hostname-year 可以直接排除。B 之外的同键多行全部保留，可追溯到源分片 SHA-256、物理行号和原始字节。审计可区分合法空残差、空行和异常行。源盘需保留完整 CDXJ，Hub 复核所有收到的行，要独立审计 Worker 在源盘排除的行则需读取原件。若多块盘存在同一原件，按分片摘要及真实来源身份安排唯一生产节点可节省重复计算。同一内容属于不同来源时保留各自来源记录。

单份分片也可以使用 `pack --shard INPUT.cdxj --out packet.cdxr.gz`，其余参数与上例相同。原始盘符和私有路径留在本机。光盘正文里的普通外链属于种子，只有目标 URL 的原生捕获证据才能建立 hostname-year。目录发现仍需展开成员和正文，按光盘版次日期批量剔除目标会遗漏线索。

## 在 tailnet 或离线磁盘间交付

在原有光盘 Hub 的启动命令上增加 `--replica-inbox`，复用当前令牌、HTTPS 端点、tailnet 访问策略与数据库路径。示例使用部署手册中的路径。在运行中的部署上，更新现有 Hub 的启动参数，并通过原有启动方式重启该实例。[tailnet 部署手册](DISTRIBUTED_TAILNET.md)

也可在 Source Hub 上配置 `source_hub.replica_inbox`，让各盘 Worker 的 `hub` 指向同一来源端点并使用对应令牌。迁移时继续使用原收件目录、节点审核配置和审核输出目录，完整包摘要与收妥确认可跨两种 Hub 复用。节点配置中的 `replica_receive_only: true` 允许独立进程审核收件；默认由 Source Hub 启动一个收件审核线程。停用同一节点上其他嵌入式盘副本审核器后再迁移审核职责。

```sh
python -m creeperman.optical_hub --db work/node/optical-frontier.sqlite --config work/optical/optical.json --port 8787 --token-file work/private/worker.token --replica-inbox work/replica-incoming
```

在持盘 Worker 上，把 `--hub` 替换为现有 Tailscale Serve 返回的 HTTPS 地址。Windows 和 Linux 共用该入口。Worker 离线时可继续产包，恢复连接后可重跑同一 outbox。

```powershell
python -m creeperman.replica_inbox deliver --hub https://hub.example-tailnet.ts.net --packet D:\archive\outbox --token-file work/private/worker.token
```

发送端先按包 SHA-256 询问 Hub，完整已存在的包可跳过正文。若 Hub 的本地对象库持有同一份 CDXJ 原件，可发送小型逐行处置清单，Hub 只在重建完整包且 SHA-256 一致后确认。缺少原件或重建繁忙时自动回到完整包。默认对象库为光盘数据库旁的 `store/`，其他位置通过 `--replica-store` 指定。[真实 HTTP 路由与流量对照](../audit/engineering/replica_reference_20261202.json)Hub 对新包先完整接收并核对字节摘要，再原子发布。发送端复查回执可处理“Hub 已收妥、Worker 未收到响应”的情况。在单包上传中途断线时，重试从该包开头开始。收妥表示包已持久化。Hub 在光盘数据库旁找到本机节点的 `node.json` 时自动常驻消费收件箱；配置在其他目录时用 `--replica-config` 指定。当前 A 发生变化后，消费者从保留的包重新生成待审视图。需要将收件与复核部署到两个进程时可使用 `--receive-only`；以下是单次手工导入入口。

```sh
python -m creeperman.replica_transfer accept-directory --config work/node/node.json --directory work/replica-incoming --out work/replica-review
```

### 离线交付或经现有 SFTP 递送

离线磁盘可直接使用 `pack-directory` 创建的完整 outbox 运行上述目录导入命令。在已有 SFTP 的部署上，可使用已配置的接收账户和已核对的 SSH 主机密钥，经 tailnet 投递到收件目录。Windows 和 Linux 的 OpenSSH 客户端支持相同的批处理指令。用产包返回的 SHA-256 替换下文的 `PACKET_SHA`，每个正在上传的分片只分配一个写入者。[OpenSSH SFTP 手册](https://man.openbsd.org/sftp)

```text
sftp archive-in@hub.example-tailnet.ts.net
sftp> lcd D:/archive/outbox
sftp> cd incoming
sftp> put PACKET_SHA.cdxr.gz PACKET_SHA.cdxr.gz.partial
sftp> rename PACKET_SHA.cdxr.gz.partial PACKET_SHA.cdxr.gz
```

上例用于首次上传。中断后若同名 `.partial` 已存在且属于这个不可变包，将 `put` 换为 `reput` 接着上传，再执行 `rename`。接收方校验失败时，重新传输该文件。导入端只消费完整后缀的文件。单文件可用生成端报告的 SHA 单独导入。首次在 Hub 使用节点配置时，按本机部署手册初始化冻结 B、模型和已审指针。[Hub 节点配置](LOCAL_NODE_DEPLOYMENT.md)

```sh
python -m creeperman.replica_transfer accept --config work/node/node.json --packet incoming/PACKET_SHA.cdxr.gz --expect-sha256 PACKET_SHA --out work/replica-review
```

收件目录中的文件名由生产端生成，格式为 `<64 位小写 SHA-256>.cdxr.gz`。目录导入逐包核对摘要，已有回执可复用，失败项可修复后重试。Hub 持有当前 A，可以对同一个已保留包再次执行 `accept`。单包收据的 `packet_path` 指向 Hub 对象库，命令输出的 `receipt_path` 指向本次台账的回执。新 A 会产生独立的待审视图，A 的撤销可让先前被其挡住的原行重新出现。变更后的冻结 B 具有新的 authority，需要针对新 B 从原件重新筛查。待审行的正式资格及 EED 沿用后续审核与结算流程。

## 上行预算

用同一批含重复捕获的 6,000 个合成 hostname-year、6,317 行原件，实测旧“两程全键试点”的压缩 offer、下行索取清单与上行原行，以及新“一程副本”的压缩残差包。下表按应用字节计，每条路线另计同一份简短确认，一程另计文件摘要描述。A 比例指 B 排除后余下的**键**中已有审核记录的比例。各方案逐行核对了捕获字段、原件摘要和行号。[完整计量与复现命令](../audit/engineering/disk_replica_transfer_20261202.json) · [两程本地试点](EDGE_TRANSFER_DESIGN_2026-12-01.md)

| B 命中 | 余键 A 命中 | 旧试点上行 | 一程副本上行 | 旧试点双向合计 | 一程副本双向合计 | 待审行 |
|---:|---:|---:|---:|---:|---:|---:|
| 98% | 10% | 32,389 | 6,652 | 33,496 | 6,839 | 114 |
| 20% | 10% | 251,043 | 238,129 | 270,696 | 238,316 | 4,547 |
| 20% | 90% | 51,232 | 238,129 | 53,894 | 238,316 | 505 |

B 命中率高时，一程副本省去了整片键表。B 命中率低、A 覆盖很高时，先报价再索取能少发已审原行。另用现有编解码器试算了只报 B 残差键的双程变体，同样三组的双向字节为 7,965、265,917、49,115。这组变体与旧试点均在本地文件间交换，项目未按来源自动切换模式。一次性复制 B、构建索引、TLS、Tailscale、HTTP 请求头、断线重发与传输耗时均应在部署盘和真实链路另行计量。

三组均在 Hub 删除收件临时副本后撤回 A，仅用对象库保留的同一个包即可分别复原 127、5,053、5,053 条待审原行，Worker 追加上行 0 字节。以上行数度量的是待审索引材料。

### 单节点 500 输入行/秒目标

在 Linux 上运行 `python scripts/benchmark_replica_transfer.py --keys 6000 --timing-runs 3`。Worker 从本盘读取 6,317 行，经冻结副本筛查、打包，通过真实回环 HTTP HEAD/PUT 交付，Hub 收件落盘后执行精确复核及待审输出。三次各用独立的空收件箱和待审输出，两端年度索引已就绪。[各阶段秒数及逐次结果](../audit/engineering/disk_replica_transfer_20261202.json)

| B 命中 | 余键 A 命中 | 端到端中位耗时 | 中位输入行/秒 |
|---:|---:|---:|---:|
| 98% | 10% | 0.1594 秒 | 39,627 |
| 20% | 10% | 0.3857 秒 | 16,378 |
| 20% | 90% | 0.3268 秒 | 19,328 |

最低单次为 16,172 输入行/秒。这里的分子含命中冻结 B 的原行，每组只处理约 1.5 MB 的合成 CDXJ。

### 对齐 140,073,629 个年度键的实测

逐年采用审计清单中的真实键数，流式生成固定宽度的合成主机名。六份 TXT 共 1,820,957,177 字节，生成耗时 7.758 秒。空索引目录首次用生产代码完整核验并建成六份索引，耗时 **64.144 秒**，索引合计 **29,544,351 字节**。再次打开六年索引用时 **0.0389 秒**，读取 2,504,576 个索引字节。[复现脚本](../scripts/benchmark_replica_cardinality.py) · [完整实验回执](../audit/engineering/disk_replica_cardinality_20261202.json)

每组在每年等距抽取 3,000 个位置，将未命中键放在相邻真实存在的合成键之间，再打乱行序。每组 18,000 行确实触及 18,000 个不同 TXT 块，生产端逻辑读取 TXT 73,944,000 字节、索引 20,596,322 字节。Hub 使用同一卷上的同一份合成 B 和空 A。源 SHA-256、原行号、hostname-year 和原行 SHA-256 均逐条符合生成时的预期。

| B 命中 | 包字节 | 待审原行 | Worker 打包 | 本机 HTTP 交付 | Hub 复核与输出 | 总耗时 | 输入行/秒 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 98% | 17,274 | 360 | 0.7132 秒 | 0.0187 秒 | 0.2057 秒 | 0.9377 秒 | 19,196 |
| 20% | 613,420 | 14,400 | 0.9766 秒 | 0.0098 秒 | 1.3563 秒 | 2.3427 秒 | 7,683 |

两组各运行一次，计时覆盖读分片、精确筛查、持久收包和新待审视图发布。索引就绪后开始计时，操作系统页缓存保留。生成的短主机名使 TXT 小于真实清单，逻辑读字节不能推断为硬盘物理读量。生产 SSD、真实基线内容、跨机 tailnet 及长期运行仍需单独实测。

在同一 Linux 虚拟卷再跑一轮，每组之前仅对该实验的六份 TXT 执行 `fdatasync` 和 `POSIX_FADV_DONTNEED`。每次领取 18,000 个分散块时，打包进程的 `/proc/self/io read_bytes` 均增加 **379,457,536 字节**。这项内核记账可包含预读。Hub 复用 Worker 刚访问的同一份 TXT，交付及复核阶段的该计数增量均为零。

| B 命中 | 建议逐出 TXT 页后打包 | 端到端耗时 | 输入行/秒 |
|---:|---:|---:|---:|
| 98% | 11.1439 秒 | 11.3521 秒 | 1,586 |
| 20% | 10.9794 秒 | 12.3134 秒 | 1,462 |

两轮产生完全相同的包和待审输出摘要。操作系统保留索引缓存，虚拟卷宿主的缓存与硬件情况未知。复现时可在 Linux 指定 `--advise-drop-txt`，脚本只处理自己生成的文件，结束后清理临时目录。[逐阶段计量](../audit/engineering/disk_replica_cardinality_20261202.json)

在同一丢页流程中，仅对本次实验打开的年度 TXT 描述符增加 `POSIX_FADV_RANDOM`，内核计入的读取量降至 212,537,344 字节，减少 44.0%。两组端到端耗时却分别增至 13.2399 和 14.3666 秒，均慢约 17%。因此生产代码沿用系统默认预读行为。[附加对照记录](../audit/engineering/disk_replica_cardinality_20261202.json)
