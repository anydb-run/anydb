# AnyDB 证书流程模块

本仓通过数据库状态表、触发器、定时扫描和接口化 JavaScript 流程管理证书签发、CDN 绑定、TCP 推送和失败告警。

流程代码不直接拼接 SQL。SQL 全部放在 `sql/`，由 `package/store-sql/` 作为适配器调用，`package/flow/` 只接收注入的回调函数，便于独立测试和后续把各目录拆成可单独发布的包。

## 目录

- `sql/`：表结构、状态函数、触发器、定时任务、回滚脚本
- `package/core/`：域名、分页、时间、编码、DER、X.509 等纯工具
- `package/sign/`：阿里云 ACS3、华为云签名、腾讯云 TC3 签名
- `package/acme/`：ACME 目录、JWS、订单、CSR、证书下载
- `package/dns-huawei/`：华为云 DNS TXT 挑战读写
- `package/dns-aliyun/`：阿里云 DNS TXT 挑战读写
- `package/dns-tencent/`：腾讯云 DNSPod TXT 挑战读写
- `package/cdn-aliyun/`：阿里云 CDN、ESA 绑定与 CAS 清理
- `package/cdn-cloudflare/`：Cloudflare API 与 SaaS 自定义主机名
- `package/cdn-tencent/`：腾讯云 EdgeOne 与 SSL 证书同步及清理
- `package/flow/`：与存储无关的流程状态机，只调用注入接口
- `package/store-sql/`：数据库函数调用适配器，唯一包含 SQL 调用的 JS 层
- `package/worker/`：AnyDB Worker 入口、配置解析、触发器路由、定时任务、出站 webhook 与 TCP 推送

## 状态机

### 证书签发

表 `cert.cert_job`：

- `0`：新建订单
- `1`：等待 DNS 挑战记录生效
- `2`：轮询 ACME 订单
- `3`：私钥已持久化，等待提交 CSR 与保存证书
- `9`：退避等待

`next_ts` 同时充当短租约，领取任务时写入租约到期分钟。`expire_ts` 是订单总期限，超时后进入退避或重新发起。重试次数存放在 `cert.task_retry`，耗尽后写入 `ops.err_log` 并触发告警。

### DNS 挑战

表 `cert.challenge_record_set`、`cert.challenge_value`、`cert.dns_job`：

- 一个证书域名按用途分组，ACME 使用 kind 1，Cloudflare SaaS 所有权验证使用 kind 2
- `expire_ts` 到期后进入清理队列
- 流程先读取当前 TXT，再把归属判断写入数据库 `cert.dns_own`，确认成功后才修改 DNS
- DNS 修改失败进入退避，清理失败保留记录并继续重试
- 不依赖内存保存任务号，进程重启后仍能从表里恢复清理义务

### CDN 绑定

表 `cert.cdn` 与 `cert.cdn_job`：

- 证书新增或更新时，触发器为所有启用的 CDN 绑定写入新代任务，任务 ID 自增
- 领取任务时 `next_ts` 写入租约；旧代任务无法提交结果
- 失败进入 `cert.task_retry` 退避，耗尽后写入 `ops.err_log`
- 清理按天扫描云端清单，不保存待清理任务号，不轮询
- 每日清理开始前先在 `cert.cleanup_day` 领取当天日期，定时与触发器在同一天重复唤醒时只执行一次
- 清理任务失败时写入 `ops.err_log`，模块为 `cert.cleanup`，业务键为当天序号与任务下标，消息截断到 500 字符

### TCP 推送

表 `cert.push_target` 与 `cert.push_job`：

- 证书新增或更新时，触发器为启用的推送目标创建新代任务
- 推送目标启用时，如果当前已有证书，触发器也创建任务
- 流程对推送目标 kind 1 通过 `cloudflare:sockets` 的 `connect` 建立 TLS 连接，写入 JSON 证书载荷并检查 `ACK:` 前缀；kind 2 分派至对应云厂商推送接口（如腾讯云 SSL 部署与 EdgeOne 同步）
- kind 3 复用 Worker 已持有的 `OPS` 数据库连接直接调用 `anydb.tls_cert_set(domain, cert_pem, key_pem)` 写入 AnyDB 控制面证书，不经过 HTTP 管理接口
- 失败进入退避，耗尽后写入 `ops.err_log`

### 告警 webhook

表 `ops.err_log`：

- 任一任务耗尽时在事务内写入日志
- `AFTER INSERT` 触发器调用 `anydb.invoke('/cert/alert')`
- Worker 领取未发送日志，POST 到 `ALERT_WEBHOOK_URL`，成功后标记 `alert_sent`
- 发送失败按 `cert.retry_at` 退避重试

## 表结构

- `cert.cloud`、`cert.service`、`cert.user`、`cert.account`：云端、服务、账号身份，凭据不进入数据库
- `cert.domain`：域名、DNS 账号、续期时间、启用标记
- `cert.cert`：当前部署的证书与私钥、到期时间、更新时间
- `cert.cert_job`、`cert.acme_order`、`cert.acme_authorization`：签发任务与 ACME 状态
- `cert.challenge_record_set`、`cert.challenge_value`、`cert.dns_job`：挑战记录与清理义务
- `cert.cdn`、`cert.cdn_job`：CDN 绑定与绑定任务
- `cert.cf_zone`、`cert.cf_hostname`、`cert.cf_cert`：Cloudflare SaaS 主机名与签发状态
- `cert.push_target`、`cert.push_job`：推送目标与推送任务
- `cert.task_type`、`cert.task_retry`：任务类型与重试计数
- `cert.cleanup_day`：每日清理已经领取的 UTC 日期
- `ops.err_log`：失败日志与告警发件箱

## 触发器与定时任务

`sql/40_trigger.sql` 定义内部状态触发器和 Worker 唤醒触发器：

- 证书变化触发 CDN 任务、推送任务与 `/cert/scan`
- CDN 绑定启用或停用触发 CDN 任务
- 推送目标变化触发推送任务与 `/cert/push`
- 失败日志写入触发 `/cert/alert`

`sql/50_cron.sql` 每分钟调用 `worker:///cert/scan`。Worker 在同一入口检查 UTC 每天 00:17 运行清理，清理失败不影响其他任务。

触发器中的 `anydb.invoke` 路径需要在部署 Worker 时映射到同一个入口。Worker 先按 `target_sub_path` 或 `path` 匹配 `/cert/alert`、`/cert/push`、`/cert/scan`，未命中时再按 `source_path` 区分全量扫描、推送和告警，其余情况回落到全量扫描。

## 流程接口

`package/flow/` 的函数只接收数组、Map 和注入的函数，不导入 `store-sql`：

- `issueTick`：接收 ACME 依赖数组与落库回调
- `dnsTick`：接收 DNS 读取函数、归属确认回调与结束回调
- `cdnTick`：接收目标映射与结束回调
- `saasTick`：接收 SaaS 提供者与结束回调
- `pushTick`：接收推送函数与结束回调
- `alertTick`：接收 webhook 发送函数与结束回调
- `cleanupTick`：接收清理任务数组与可选的失败回调，回调参数为任务下标与错误对象

`package/store-sql/` 提供对应回调实现，内部调用 `cert.*` 与 `ops.*` 数据库函数。

## 配置

Worker 使用环境变量：

- `OPS`：数据库绑定
- `CERT_CONFIG`：账号、站点、SaaS 绑定与 ACME 账号配置的 JSON 数组
- `ALERT_WEBHOOK_URL`：告警 webhook 地址

`CERT_CONFIG` 结构：

```js
[
  // 账号：[cloud, service, owner, keys]
  [
    ['huawei', 'dns', 'owner@example.org', ['ak', 'sk']],
    ['aliyun', 'cdn', 'owner@example.org', ['ak', 'sk']],
    ['cloudflare', 'saas', 'owner@example.org', ['token', 'email', 'global_key']]
  ],
  // 站点：[domain, dns_account_index, [cdn_account_index...]]
  [['example.org', 0, [1]]],
  // SaaS 主机名：[hostname, zone_uuid, cloudflare_account_index]
  [['saas.example.org', '00000000000000000000000000000000', 2]],
  // ACME 账号：[account_key_pem, account_url]
  ['-----BEGIN PRIVATE KEY-----...', 'https://acme.example/acct/1']
]
```

凭据只存在于 Worker 环境变量，不写入数据库和 Worker bundle。站点同步只把 `[cloud, service, owner]` 身份发给数据库。

## 部署与回滚

部署入口 `deploy.js` 按 `sql/00_schema.sql` 到 `sql/50_cron.sql` 的顺序执行 SQL，然后把 `cert/scan`、`cert/push`、`cert/alert` 三个入口上传为 Worker 模块，注入 `OPS` 绑定、`CERT_CONFIG` 与 `ALERT_WEBHOOK_URL`：

```sh
CERT_CONFIG="$(cat cert_config.json)" \
ALERT_WEBHOOK_URL="https://alert.example/hook" \
ANYDB_PG_DSN="postgres://user:pass@127.0.0.1:5432/anydb" \
ANYDB_ADMIN_URL="http://127.0.0.1:9187" \
ANYDB_API_TOKEN="..." \
bun deploy.js
```

部署命令中的 `ANYDB_ADMIN_URL` 与 `ANYDB_API_TOKEN` 仅用于调用 Worker 部署接口，不会注入 Worker 环境变量；证书推送直接使用 `OPS` 数据库绑定执行 SQL。

首次执行前可加 `--dry-run` 只打印 SQL 文件与模块摘要，不连接数据库也不上传 Worker。

回滚分两步，先预览再执行：

```sh
bun deploy.js rollback --dry-run --pg-dsn "postgres://user:pass@127.0.0.1:5432/anydb"
bun deploy.js rollback --pg-dsn "postgres://user:pass@127.0.0.1:5432/anydb"
```

`sql/99_rollback.sql` 只停用定时与唤醒路径：

- 数据库安装了 pg_cron 且存在名为 `cert-scan` 的任务时，按名字调用 `cron.unschedule` 解除定时；任务不存在则跳过，不报错
- 删除三个唤醒触发器 `trg_cert_scan_wake`、`trg_push_wake`、`trg_alert_wake`；触发器本就不存在时同样跳过

回滚不删表、不删证书、不删任务历史，也保留入队触发器，因此已有证书、CDN 绑定和推送目标继续生效，队列行与证书状态保持一致。脚本可以重复执行。回滚不会下架已上传的 Worker 模块，需要移除时再调用管理员接口卸载。

重新部署只需再执行一次 `bun deploy.js`：`40_trigger.sql` 使用 `CREATE OR REPLACE TRIGGER`，`50_cron.sql` 使用按名字登记的 `cron.schedule`，两者都是幂等的。

## 运行与测试

```sh
cd proto/cert
bun install
./test.sh
```

测试覆盖纯工具与签名向量、模块导入、阿里云与 Cloudflare 提供者、流程状态机、PGlite 上的 SQL 函数与触发器、Worker 调度、webhook 与 connect 推送。
