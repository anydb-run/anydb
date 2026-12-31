# ACME 客户端

`@anydb/cert-acme` 封装 ACME 目录读取、账户密钥导入、JWS 签名、订单创建与查询、DNS-01 挑战触发、证书签发提交、证书下载以及 CSR 生成。所有网络请求通过注入的 `fetch` 实现，便于离线测试。

## 用法

```js
import { acmeDir, acmeOrderCreate } from '@anydb/cert-acme/client'
import { accountKeyImport } from '@anydb/cert-acme/jws'

const [[account_key, thumbprint], [nonce_url, order_url]] = await Promise.all([
  accountKeyImport(account_pem),
  acmeDir()
])
const ctx = [account_key, thumbprint, account_url, nonce_url, order_url]
const [order, finalize, challenges] = await acmeOrderCreate(ctx, [
  'example.org',
  '*.example.org'
])
```

示例中的 `account_pem` 与 `account_url` 来自账户配置，`ctx` 依次为账户密钥、JWK 指纹、账户地址、nonce 地址与订单地址。

## 导出入口

- `client`：目录、订单、挑战、证书下载
- `jws`：账户密钥导入、JWK 指纹、DNS-01 校验值与 JWS 签名
- `csr`：P-256 私钥与带 SAN 的 CSR 生成
