# 跨平台发布与持续集成

本目录提供单容器三端交叉编译环境，用于统一构建并打包 Linux、macOS 与 Windows（MSVC）发布产物，输出至 `anydb/dist/`。

## 产物命名

所有平台均打包 `anydbd` 服务端与 `anydb` 命令行工具（Windows 下带 `.exe` 后缀），使用 `zstd` 压缩并生成 `SHA256SUMS.txt` 校验文件：

- `anydb.pg-linux-x86_64.tar.zst`
- `anydb.pg-linux-aarch64.tar.zst`
- `anydb.pg-macos-aarch64.tar.zst`
- `anydb.pg-macos-x86_64.tar.zst`
- `anydb.pg-windows-x86_64.tar.zst`
- `anydb.pg-windows-aarch64.tar.zst`

Linux 与 macOS 启用默认特性（包含内置纯 Rust 扩展与 `pg_abi` 动态加载宿主）；Windows 关闭依赖 POSIX 接口的 `pg_abi`，保留全部内置纯 Rust 扩展。macOS 产物构建后使用 `rcodesign` 执行临时签名。

## 分层环境变量

配置拆分为公共真源与环境覆盖，避免版本号和镜像摘要重复维护：

- `ci/env/base.env`：公共真源，存放基础镜像坐标与 digest、GHCR 构建镜像地址、Rust nightly 日期、Zig 与交叉工具版本、macOS SDK 与 glibc 基线、`TARGETS` 矩阵、产物前缀和 `zstd` 压缩级别，由 `ci/tool/bump.js` 唯一自动更新。
- `ci/env/ci.env`：线上 GitHub Actions 环境覆盖，走官方源，不包含任何版本号。
- `ci/env/local.env`：本地开发测试环境覆盖，配置国内镜像加速源，不包含任何版本号。
- `ci/env/local.override.env`：可选的个人临时覆盖文件（已被 `.gitignore` 忽略），可写入 `HTTPS_PROXY` 或临时镜像地址。

基础镜像地址在运行时由 `DOCKER_REGISTRY`、`BASE_IMAGE_REPO`、`BASE_IMAGE_TAG` 与 `BASE_IMAGE_DIGEST` 拼接而成，确保线上与本地使用完全一致的镜像摘要。

## 本地构建与校验

本地默认加载 `ci/env/base.env` 与 `ci/env/local.env`（以及存在时的 `ci/env/local.override.env`），无需手动传入环境变量：

```bash
# 预览上游工具链、基础镜像摘要与工作流 action 更新
bun ./ci/tool/bump.js --dry-run

# 构建交叉编译镜像并执行工具链冒烟检查
bun ./ci/tool/build.js --smoke

# 编译全部目标到 dist/ 并生成 SHA256SUMS.txt
bun ./ci/tool/build.js

# 校验压缩包完整性、二进制架构、macOS 签名与原生运行状态
bun ./ci/tool/verify.js
```

可选参数：

- `--env <local|ci>`：在 `build.js` 与 `verify.js` 中切换环境配置，例如 `--env ci` 用于本地演练线上官方源。
- `--target <triple>`：仅构建或校验指定目标（可重复传入或用逗号分隔）。
- `--rebuild-image`：强制重建本地构建镜像。

## 一键发版与自动更新

仓库根目录提供一键发布脚本 `dist.js`（基于 `zx`）：

```bash
# 预览版本号递增、提交、打标与 SSH 推送计划
./dist.js --dry-run

# 自动设置或递增 VERSION、提交、打 pg-v* 标签并推送 GitHub SSH
./dist.js
./dist.js minor
./dist.js 0.2.0-rc.1
```

发版时会先推送 `anydb-pg` 仓库的分支与同名标签，再推送 `anydb`，确保 GitHub Actions 触发时依赖标签已经就绪。

工作流位于 `.github/workflows/`，全部逻辑脚本抽离在 `.github/js/` 下（基于 `bun` 运行）：

- `release.yml`：仅在推送 `pg-v*` 标签或手动触发时执行，先由 `builder` 任务按内容摘要标签（`sha-<12>`）检查或构建共享镜像并复用 GHCR `buildcache` 与 GitHub Actions BuildKit 缓存，再按 `TARGETS` 并发矩阵拉取该镜像完成编译（复用 Cargo、`/target` 与 Zig 缓存）、打包并发布 GitHub Release。
- `builder-update.yml`：每周一 UTC 03:00 定时或手动触发，运行 `bump.js` 检测上游更新；仅在存在变更或强制重建时先借用 GHCR `buildcache` 与 GitHub Actions BuildKit 缓存构建并冒烟验证新镜像，验证通过后再推送 `latest`、`sha-<12>`、日期标签与更新后的 `buildcache`，并用组织级机密 `CI_BOT_SSH_KEY` 回推 AtomGit 主仓。

组织级机密可在外层工作区运行 `bun ./tool/ghOrgSecret.js` 生成并上传，再将输出的公钥添加到 AtomGit。
