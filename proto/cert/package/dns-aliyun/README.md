# 阿里云 DNS 挑战记录

`@anydb/cert-dns-aliyun` 负责读取与写入阿里云 DNS 的 `_acme-challenge` TXT 记录，包含分页完整性检查、记录冲突检测、重复值容忍与按记录号删除。

## 用法

```js
import { aliyunDnsOpen } from '@anydb/cert-dns-aliyun/challenge'

const challenge = aliyunDnsOpen(process.env.ALIYUN_AK, process.env.ALIYUN_SK)
const [existing, write] = await challenge('example.org', '_acme-challenge')
await write(['"token"'], [])
```

`write(add, drop)` 只提交与当前记录不同的变更，返回 `true` 表示已经写入云端。`add` 和 `drop` 都传入期望的 TXT 值，新增时写入去掉外层引号的原始值，`drop` 命中同名记录时按 `RecordId` 调用删除接口。`AddDomainRecord` 返回 `DomainRecordDuplicate` 时视为记录已存在，不计入变更。`write` 基于读取时的快照执行，只能调用一次。

## 导出入口

- `aliyunDnsOpen(ak, sk, host, fetch_impl)`：返回 `(domain, rr, signal) => [existing, write]`，`existing` 是标准化后的现有 TXT 值数组
- `ALIYUN_DNS_HOST`：阿里云 DNS 接口主机名
- `ALIYUN_DNS_VER`：阿里云 DNS 接口版本

读取阶段按 `RRKeyWord` 过滤，校验 `TotalCount` 与每页数量一致；同名记录里出现非 TXT 记录、停用记录或非默认线路记录时直接报错。
