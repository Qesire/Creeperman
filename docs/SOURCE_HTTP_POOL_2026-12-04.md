# Catalog / Pages HTTP 连接复用

原 `http_fetcher` 把 `urllib.request` opener 保存在 thread-local 中，但这不保留 TCP 连接。Python 的 HTTP handler 对每个请求发送 `Connection: close`。保留 opener 因此仍反复执行 TCP 建连，HTTPS 还要重新建立 TLS 会话。[Python 原生行为](https://docs.python.org/3/library/urllib.request.html#urllib.request.urlopen)

新传输层直接使用成熟的 [urllib3 `PoolManager` / `ProxyManager`](https://urllib3.readthedocs.io/en/stable/advanced-usage.html)。Catalog 与 Pages 共用这个工厂，业务队列、robots 判定、限速、请求预算和收据仍在原有外层管理。需要在节点既有安装命令中包含 `source` extra；其中新增 `urllib3>=2.2,<3`。

## 请求与原件合同

每次 fetch 只执行一次业务请求：`retries=False`、`redirect=False`。302、304、429 及其保留响应头原样返回外层，不能让底层库私自追加跳转、重试或 Retry-After 等待。连接和读取 timeout 均为 30 秒，与原阻塞操作超时一致。

请求强制 `Accept-Encoding: identity`；即使源站仍返回 gzip，传输层也使用 `decode_content=False`，原始 HTTP entity 字节不会因连接优化被解压或重编码。显式大小限制仍读取 `max_bytes + 1` 个 entity 字节，保留既有截断哨兵语义。

有完整 Content-Length 时强制验证；chunked 由 urllib3/HTTP 标准库拆帧。使用 `HTTPResponse.read1` 将已经收到的片段交给本次收据，避免一个填充式 read 在最后出错时吞掉内部缓冲。截断、坏 chunk、读取错误继续产生 `ResponseReadError`，保留响应码、白名单响应头、已读正文以及原有 IncompleteRead 等错误类型。旧 `ResponseReadError(code, headers, cause)` 和供 Optical 使用的 `NoRedirect` 均保留。

完整消费后归还连接；达到人为显式 cap 或读取失败时关闭该连接，再释放 pool slot。不会为复用 socket 额外下载被 cap 排除的正文，也不会把未读尾部留给下一条响应。

## 代理、TLS 与生命周期

代理来源和 bypass 沿用 stdlib 的 `getproxies` / `proxy_bypass`，包含环境变量及相应平台配置。支持 HTTP/HTTPS ProxyManager，代理用户名和密码按 URL 解码后放到代理认证头；它们不混入直连 origin 请求。TLS 使用 `ssl.create_default_context`，继续执行证书和 hostname 校验，并支持标准系统 CA 与 `SSL_CERT_FILE` / `SSL_CERT_DIR` 配置。

连接池缓存最多 32 个 origin、每池 16 条空闲连接；`block=False`，这些数字限制的是缓存，不是业务并发或请求量。实际并发仍由已有调度和准入控制，不能用连接池绕过 provider 的节奏。

返回的 fetch 暴露幂等 `close()`；Pages 与 ServiceHeartbeat 包装转发 close。CLI / Catalog service 在自己创建的 fetch 完成后显式关闭：dispatcher 先排空已发请求并写收据，再关闭连接池。注入给通用 `follow` 或 heartbeat 的 fetch 不会被这些组件擅自关闭。工厂对象被释放时另有 `weakref.finalize` 清理，避免临时调用者遗留空闲 socket。

## 确定性验证

[工程脚本](../scripts/benchmark_source_http_pool.py) 从指定 Git revision 加载真实旧工厂，对本地 HTTP/1.1 服务执行同样的 20 次 GET，再运行新工厂。服务端计数实际 accept 的 TCP 连接，不注入网络延迟。

| 工厂 | 实际 HTTP 请求 | TCP 连接 | 收到的 entity 字节 |
|---|---:|---:|---:|
| `1eda240` 旧实现 | 20 | 20 | 900 |
| urllib3 连接池 | 20 | 1 | 900 |

每次 body 与同一已知 fixture 字节完全相同。[完整报告](../audit/engineering/source_http_pool_20261204.json) 保存代码 hash、请求和连接计数；其中单次 loopback 时间仅为工程记录，不推算跨云或公网速度。

针对性回归 **140 passed**，涵盖已有 HTTP framing/部分收据、robots、Catalog/Pages 生命周期，以及新增的连接复用、失败不重试、302 不跟随、gzip 原字节、cap 断开、代理认证、no_proxy、TLS 自签拒绝/指定 CA 接受和垃圾回收关闭。TLS 测试在 Linux 使用真实临时证书完成三次认证请求，只建立一条连接；没有访问生产源站。

复现：

```bash
PYTHONPATH=src python scripts/benchmark_source_http_pool.py \
  --reference 1eda240 --requests 20 \
  --out work/source-http-pool.json
```

本轮没有修改运行节点，也没有增加来源资格或生产 EED。解除连接开销不会替代有效原件供应、核心年度证据和全局扣重。

