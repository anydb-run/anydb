# 腾讯云 DNSPod 挑战记录

`@anydb/cert-dns-tencent` 负责读取与写入腾讯云 DNSPod 的 `_acme-challenge` TXT 记录，使用 `@anydb/cert-sign/tc3` 进行 TC3 签名，包含分页完整性校验、冲突检测、重复值容忍与按记录号删除。

## 用法

```js
import { tencentDnsOpen } from '@anydb/cert-dns-tencent/challenge'

const challenge = tencentDnsOpen(
  process.env.TENCENT_SECRET_ID,
  process.env.TENCENT_SECRET_KEY
)
const [existing, write] = await challenge('example.org', '_acme-challenge')
await write(['"token"'], [])
```

`write(add, drop)` 仅提交与当前快照不同的增量变更，返回 `true` 表示已发起远端修改。`add` 与 `drop` 均传入标准化 TXT 值，新增时写入去引号的原始值，`drop` 命中同名记录时按 `RecordId` 删除。`CreateRecord` 返回重复记录错误码时视为幂等成功。

## 导出入口

- `tencentDnsOpen(secret_id, secret_key, host, fetch_impl)`：返回 `(domain, rr, signal) => [existing, write]`
- `TENCENT_DNS_HOST`：腾讯云 DNSPod 接口主机名
- `TENCENT_DNS_VER`：腾讯云 DNSPod 接口版本
