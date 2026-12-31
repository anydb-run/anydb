# AnyDB 容器与发布包构建

本目录自包含 AnyDB 容器镜像与跨平台 `.tar.xz` 发布包构建逻辑，Linux 原生编译一次即可同时产出 Docker 运行时镜像与 `anydb-linux-<arch>.tar.xz`，macOS 与 Windows（MSVC）均在 Linux 容器内完成交叉编译。

## 目录结构

- `linux/Dockerfile.builder`、`linux/run.sh`：Linux 原生构建器（静态链接 `worker_workerd`）
- `linux/Dockerfile.runtime`：基于 `gcr.io/distroless/cc-debian13:nonroot` 的最小运行时镜像
- `cross/Dockerfile`、`cross/run.sh`、`cross/env/`：macOS（`cargo-zigbuild` + `rcodesign`）与 Windows MSVC（`cargo-xwin`）交叉编译构建器
- `conf/`：单节点默认配置（`node.nt`、`obj.nt`、`pg.nt`、`s3.nt`）与 Linux `anydb.service`
- `dockerhub.md`：Docker Hub 仓库概览文档
- `lib/`：构建、缓存、打包、冒烟测试与 Docker Hub 同步模块
- `build.js`：统一命令行入口
- `build.test.js`：单元测试

## 本地构建命令

在 `anydb/` 仓库根目录执行：

```sh
# 构建本机架构 Linux 镜像、dist/anydb-linux-<arch>.tar.xz、SHA256SUMS.txt 并执行冒烟测试
./docker/build/build.js --target linux

# 仅打包发布包，不构建镜像与冒烟测试
./docker/build/build.js --target linux --no-docker --no-smoke

# 交叉编译单个 macOS 或 Windows MSVC 目标
./docker/build/build.js --target cross --triple aarch64-apple-darwin
./docker/build/build.js --target cross --triple x86_64-pc-windows-msvc

# 运行单元测试
bun test ./docker/build/build.test.js
```

## 缓存复用

默认缓存根目录为 `~/.cache/anydb-docker`（可通过 `ANYDB_DOCKER_CACHE` 覆盖）：

- `cargo/`：Cargo 注册表与 git 缓存
- `target/docker-linux-<arch>/`：Linux 构建产物缓存
- `target/cross-<triple>/`：交叉编译产物缓存
- `bazel/disk-<arch>/`、`bazel/repo/`：workerd Bazel 缓存
- `zig/`、`xwin/`：交叉工具链缓存

本地构建使用命名 Docker 卷 `anydb-builder-work-anydb-<arch>` 挂载 `/work`，与 GitHub Actions 使用同一套缓存目录结构。

## 发布包结构

每个 `.tar.xz` 压缩包内仅包含顶层目录 `anydb/`：

- `anydb/anydbd`（Windows 为 `anydb/anydbd.exe`）
- `anydb/anydb`（Windows 为 `anydb/anydb.exe`）
- `anydb/conf/node.nt`、`obj.nt`、`pg.nt`、`s3.nt`
- `anydb/anydb.service`（仅 Linux）
- `anydb/LICENSE`
