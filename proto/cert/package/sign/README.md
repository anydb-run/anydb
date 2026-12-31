# 云厂商请求签名

`@anydb/cert-sign` 提供阿里云 ACS3、华为云 SDK-HMAC-SHA256 与腾讯云 TC3-HMAC-SHA256 三种请求签名实现，仅依赖核心工具包，不发起网络请求。

## 用法

```js
import { tc3Authorization } from '@anydb/cert-sign/tc3'

const authorization = await tc3Authorization(
  process.env.TENCENT_SECRET_ID,
  process.env.TENCENT_SECRET_KEY,
  'teo',
  'DescribeZones',
  '{"Filters":[]}',
  Math.floor(Date.now() / 1000),
  'teo.tencentcloudapi.com'
)
```

## 导出入口

- `acs3`：阿里云 ACS3 请求体排序、头部构造与表单请求
- `huawei`：华为云请求头签名
- `tc3`：腾讯云 TC3 授权串生成，支持附加 `x-tc-action` 签名头
