# Cloudflare 接口与 SaaS 主机名

`@anydb/cert-cdn-cloudflare` 提供 Cloudflare API 调用、状态码编解码，以及 SaaS 自定义主机名的读取、创建、验证刷新与证书有效期计算。

## 用法

```js
import api from '@anydb/cert-cdn-cloudflare/api'
import { open as saasOpen } from '@anydb/cert-cdn-cloudflare/saas'

const zone = (path, method, body) =>
  api(process.env.CF_TOKEN, '/zones/' + zone_id + '/' + path, method, body)
const sync = saasOpen(zone)
const [changed, state, owner] = await sync(
  'saas.example.org',
  Math.floor(Date.now() / 60000),
  null,
  null
)
```

`api` 的令牌参数可以是单个 Bearer 令牌字符串，也可以是 `[邮箱, 全局密钥]` 数组。

## 导出入口

- `api`：Cloudflare v4 接口调用与错误分类
- `saas`：自定义主机名同步状态机
- `code`：主机名与证书状态码编解码、UUID 转换
