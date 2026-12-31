# 腾讯云 EdgeOne 与 SSL 证书同步清理

`@anydb/cert-cdn-tencent` 封装腾讯云 SSL 与 EdgeOne 证书上传、指纹比对、域名绑定、EdgeOne 免费证书模式切换与过期证书清理，返回 `[同步函数, 清理函数]` 两个位置参数函数。

## 用法

```js
import { open as teoOpen } from '@anydb/cert-cdn-tencent/teo'

const [sync, cleanup] = teoOpen(
  process.env.TENCENT_SECRET_ID,
  process.env.TENCENT_SECRET_KEY
)
const domain_set = new Set(['example.org'])
await sync('example.org', crt_pem, key_pem, domain_set, Date.now())
await cleanup(Date.now(), domain_set)
```

## 导出入口

- `teo`：EdgeOne 加速域名证书同步、免费证书模式切换与过期 SSL 证书清理
- `ssl`：SSL 证书上传、实例部署与安全过期证书清理
- `api`：腾讯云 TC3 JSON 接口调用辅助
