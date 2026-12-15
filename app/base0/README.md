# anydb_base0

[将 AnyDB 用量接入 base0](./i18n/zh/README.md) · [跨站点验证](./tests/import.rs)

- `Receipt` 由可信开通服务签发，经 `AnyDbSource::bind` 校验站点、来源、上游实例、组织、引擎和不可复用库号后绑定到唯一项目。凭据轮换不改变来源号，重放保持幂等。
- `MonthManifest` 配合 `AnyDbSource::sync_month` 从权威目录分页补齐账期内的数据库，先登记待同步项，保留当月已删除库记录，确认无消耗后再发布零值。未归属和待同步项不会按零处理。
- 单库的用户明细按有界流水线批量读取，避免高用户数场景逐条请求。
