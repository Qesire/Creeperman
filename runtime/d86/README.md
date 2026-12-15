# Creeperman 生产源码快照 · 2026-12-16

本目录对应双云 D85 与 Windows D78 的采集代码，D86 是复查编号。运行性能、计数口径、跨日恢复和未解决项见[生产复查](observations.md)。仓库根目录保留开发源码和回归测试。核对生产版本时请按下列清单选取文件。

## 核对

在具备完整历史的克隆中运行 `python runtime/d86/verify.py`。脚本读取 HEAD 的 Git 对象，不启动采集，不使用云凭据。可传入提交号复查历史版本。共 541 项，其中双云 502 项，文件名过滤器 8 项，Windows 清单中的代码 31 项。检查包含一份去除实际地址的模板。Windows 清单另有两份私有分配池，留在部署机。

- [双云清单](cloud.json)按主机分别记录发布文件的 SHA-256。source 以 git: 开头时用 `git cat-file blob <对象号>` 读取历史字节。其余路径用 `git show <提交号>:<路径>` 读取，避免工作区换行转换。core/ 对应各机基础包 src/creeperman，recall-58aedd9bee/ 对应 Azure 汇总服务独立发布目录下的 src/creeperman，其余路径相对于各自的 edge 工作目录。清单仅覆盖采样的软件文件，不能据此判断基础包中每个模块都已被进程加载。
- [双云实际发布包](cloud85/release85/SHA256SUMS)由两端分别运行 sha256sum 核实。AWS 的 dispatch61.py 和 Azure 的 resident61.py 保留服务入口文件名。Azure 的 [SSH 限定命令模板](cloud85/serve85.py.in)用占位符保存两端地址，清单保留原版及模板各自的摘要。还原后须核对原始摘要，原有来源许可与连接检查保持不变。
- [Windows 模块清单](discovery78/win/version78.json)由门户固定。保留原目录层次和校验值，源码中的部署路径需配合原有环境。verify.py 记录 src 下固定模块在 Windows 的换行方式。门户 [telemetry.py](discovery61/portal/telemetry.py) 将连接参数改为读取 CREEPERMAN_SSH_IDENTITY、CREEPERMAN_SSH_ALIAS 和 CREEPERMAN_SSH_DESTINATION。采集器所引用的 submit/batch/code/prepare_competition_batch.py 对应仓库 scripts 同名文件，计分器和权重文件取自 docs/competition/equivalent_english_domain_calculator。
- [过滤器](discovery32/version.json)以展开的源码保存。Windows 接力在 discovery60/relay 和 discovery33/local。cloud86 中仅保留只读采样脚本。运行时的状态库、采集原件、私钥、连接配置、调度池、外部 SSH 客户端脚本和日志均不随源码发布。本目录用于比对和恢复源码，单独克隆不能启动生产服务。

采集相关的本轮新增及改动测试在 Windows 运行，1116 项通过、10 项跳过，另有 8 个子测试通过。12 月 3 日的未跟踪索引实验与此次采集无关，其中两份测试导入旧接口失败，未纳入快照。
