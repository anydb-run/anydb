# 华为云 DNS 挑战记录

`@anydb/cert-dns-huawei` 负责读取与写入华为云 DNS 的 `_acme-challenge` TXT 记录集，包含分页完整性检查、记录集冲突检测与空记录集删除。

## 用法

```js
import { huaweiDnsOpen } from '@anydb/cert-dns-huawei/challenge'

const challenge = huaweiDnsOpen(process.env.HUAWEI_AK, process.env.HUAWEI_SK)
const [existing, write] = await challenge('example.org', '_acme-challenge')
await write(['"token"'], [])
```

`write(add, drop)` 只提交与当前记录集不同的变更，返回 `true` 表示已经写入云端。

## 导出入口

- `challenge`：区域查找、记录集读取、冲突校验与写入函数
