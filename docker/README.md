# 单机开发与测试

在仓库根目录运行以下命令，启动一个 AnyDB 节点。默认使用本地镜像 `anydb-local/anydb:dev`，也可以用 `ANYDB_IMAGE` 指定已有镜像。

```sh
docker compose -f docker/docker-compose.yml up -d
./docker/wait_ready.sh
```

## 访问入口

- PostgreSQL 连接 `127.0.0.1:15432`，容器端口为 `5432`。数据库和用户名均为 `anydb`。建议首次启动前设置 `ANYDB_POSTGRESQL_PASSWORD`，否则使用引擎内置的开发口令。
- S3 对象存储默认开启，访问地址为 `http://127.0.0.1:19000`，容器端口为 `9000`。用 `ANYDB1_S3_PORT` 修改宿主机端口。客户端需要使用有效凭据进行 SigV4 签名，直接用浏览器访问根路径会返回 `403 AccessDenied`。
- 节点管理接口为 `http://127.0.0.1:19100`，容器端口为 `9187`。`/livez` 检查进程是否存活，`/healthz` 检查节点是否就绪，`/metrics` 提供 Prometheus 监控指标。

## 数据目录

配置目录 `docker/conf` 只读挂载到 `/etc/anydb`。数据写入 `/var/lib/anydb`，默认保存在 Docker 管理的卷 `anydb-dev_dev_data` 中。可以用 `docker volume inspect anydb-dev_dev_data` 查看卷信息。

如需在宿主机直接查看文件，首次启动前在仓库根目录执行以下命令，并确保容器用户（UID 65532）可写。

```sh
export ANYDB_DATA="$PWD/docker/data/anydb"
mkdir -p "$ANYDB_DATA"
```

后续启动须使用相同的 `ANYDB_DATA`。切换挂载位置不会迁移已有数据。对象目录下的 `obj-core-0/catalog` 保存元数据，`obj-core-0/segments` 保存数据段。

以下命令删除容器并保留数据卷。

```sh
docker compose -f docker/docker-compose.yml down
```

## 重新构建与验证

从源码构建需要 `worker/workerd/anydb/rs/Cargo.toml`。首次检出仓库且缺少该依赖时，在仓库根目录运行以下命令。使用已有镜像可跳过。

```sh
git clone --filter=blob:none --sparse https://github.com/anydb-run/anydb-workerd.git worker/workerd
git -C worker/workerd sparse-checkout set anydb/rs
```

改动源码后先构建镜像。已有镜像可直接运行测试。测试使用随机端口和独立临时卷，建表写入后重建容器，检查记录是否保留，退出时只清理测试项目。

```sh
docker compose -f docker/docker-compose.yml build anydb
./docker/test.sh
```
