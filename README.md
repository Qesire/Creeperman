# Creeperman

从历史材料中找出 1996 至 2001 年曾作为网站使用或列出的确切主机，并按竞赛规则计算有效新增收益。

## 从哪里开始

**[详细实现计划](docs/implementation-plan.md)** · [最简原型](docs/prototype.md) · [63 项验收表](docs/acceptance.csv) · [竞赛任务书与计分资料](docs/competition/README.md)

生产保持停机。实现计划按选材、识别、网站与年份认定、直接办理与保留、反馈五步展开。验收表按编号对应原型和计划中的同名章节，区分实施责任、验证时点和实际结果。当前主线没有部署入口、定时任务或可恢复的任务队列。

先记下原文中所有可能的主机和时间，再判断哪一个时间适用于哪一处网站记录。1999 年杂志列出的当期网站可直接证明当年的使用。足证就直接办理，缺证就保留原位和疑点。同一主机同一年只在首次正式发布时计一次收益。

## 继承边界

仅继承发现策略状态、已收录的 A、已记录的 EED、未定年主机及其可核对的依据。原始授权、已发生的成本和未结清的责任继续按原凭证核对。历史任务没有执行权。

先在离线环境中用一份材料核对原位、直接办理、缺证保留、计分与重放。独立足证的条目不必等整件读完。新系统没有恢复运行授权。

## 本地试算

只需 Python 3.10 或更新版本，运行时不依赖第三方包。以下命令只创建试算 SQLite 库和本地导出，不访问网络、不启动业务、不写正式账：

```bash
python -m pip install --no-deps --no-build-isolation .
python -m creeperman process examples/magazine.json --baseline examples/magazine-baseline.json --db runtime/magazine.sqlite --out runtime/magazine-export
python -m creeperman replay runtime/magazine.sqlite runtime/magazine-export
python -m creeperman verify --out runtime/acceptance
```

材料采用 `creeperman.material.v1` JSON：来源、原文分段、时间上下文和逐处提及分别记录。`website` 只描述原件是否明确建立网站关系，年份只来自该处引用的适用上下文；主机识别、网站用途和年份不会被来源主题、链接外观、PSL 或后缀日期额外限制。

验收报告逐项列出实际测试、离线结果、隔离演练结果和待授权实测。`complete` 仅表示 63 项均有已执行且通过的适用本地测试，不表示生产切换、真实回执或连续增长已通过。14 项实测始终保持“待授权”。

## 停机边界

当前唯一运行状态为全停。代码没有生产网络客户端、调度器、自动重启或正式提交入口；跨机、额度、备份和增长验证均使用临时目录及隔离替身。真实访问、正式写账、恢复服务与对外提交仍需另行明确授权。

[许可](LICENSE)与[适用范围](LICENSE-SCOPE.md)适用于本仓库相应内容。任务包及第三方材料保留各自的权利与条款。
