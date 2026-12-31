# 阿里云证书绑定与清理

`@anydb/cert-cdn-aliyun` 封装阿里云 CDN、ESA 与 CAS 的证书绑定、指纹比对与过期证书清理。每个提供者返回 `[绑定函数, 清理函数]` 两个位置参数形式的函数。

## 用法

```js
import { open as cdnOpen } from '@anydb/cert-cdn-aliyun/cdn'

const [sync, cleanup] = cdnOpen(process.env.ALIYUN_AK, process.env.ALIYUN_SK)
const domain_set = new Set(['example.org'])
await sync('example.org', crt_pem, key_pem, domain_set, Date.now())
await cleanup(Date.now(), domain_set)
```

## 导出入口

- `cdn`：CDN 域名证书同步与 CAS 清理
- `esa`：ESA 站点证书同步与过期证书清理
- `cas`：CAS 上传证书清单与清理
