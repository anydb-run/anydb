# 证书核心工具

`@anydb/cert-core` 提供证书流程共用的纯工具，包括域名归一化与匹配、分页遍历、时间换算、文本编码、哈希、DER 编码与 X.509 解析。包内不发起网络请求，也不访问数据库。

## 用法

```js
import { domainClean, domainMatch } from '@anydb/cert-core/domain'
import { MIN_PER_DAY, renewAt } from '@anydb/cert-core/time'

const host = domainClean('Example.ORG.')
const matched = domainMatch('example.org', 'a.example.org')
const renewal = renewAt(0, 90 * MIN_PER_DAY)
```

## 导出入口

- `time`：分钟常量、当前分钟换算与续期时间计算
- `domain`：域名清理与单层通配匹配
- `page`：分页异步迭代器，支持正序与逆序校验
- `encoding`：UTF-8、Base64URL、PEM 与 RFC 3986 编码
- `hash`：SHA-256 与 HMAC-SHA-256
- `der`：DER 读写与基础类型编码
- `x509`：证书有效期与指纹
