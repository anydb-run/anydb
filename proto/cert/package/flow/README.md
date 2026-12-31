# 证书流程状态机

`@anydb/cert-flow` 提供与存储无关的流程函数，只接收数组、映射和注入的回调，不直接调用 SQL 与数据库适配层。

## 用法

```js
import { cleanupTick } from '@anydb/cert-flow/cleanup'

const results = await cleanupTick(
  Date.now(),
  [[async (now_ms) => cleanupProvider(now_ms, domain_set)]],
  (idx, err) => recordFailure(idx, String(err?.message ?? err))
)
```

清理任务抛错时调用可选的失败回调，并继续处理后续任务，结果数组仍保持 `[0, 值]` 与 `[1]` 两种形态。

## 导出入口

- `issue`：ACME 签发状态机
- `dns`：DNS 挑战发布与清理流程
- `cdn`：CDN 证书同步流程
- `saas`：Cloudflare SaaS 主机名流程
- `push`：TCP 证书推送流程
- `alert`：告警 webhook 发送流程
- `cleanup`：按天清理流程
- `view`：状态页数据格式化
- `constant`：流程常量
