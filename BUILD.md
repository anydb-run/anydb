# 单仓构建与测试

检出主仓即可取得根工作区和 `conf/modules.js` 登记的各模块。PostgreSQL 数值和时间编解码分别位于 `alg/codec/pg_numeric_wire` 和 `alg/codec/pg_temporal_wire`，由本地路径依赖直接引用。无需手工拼装相邻仓库。

使用 `./sync.js --dry-run` 检查目录和工作区归属。执行 `./sync.js` 只会补齐 `conf/release.json` 固定的独立 workerd。若该目录已存在并且提交不一致，脚本会停止并保留现场。普通模块不接受嵌套 Git 目录。算法和运行时共享库仍独立发布，主仓包含构建所需的快照。

## 工作区和路径检查

主仓保留根工作区及 `conf/modules.js` 登记的各模块工作区。构建入口按目录选择工作区，不要求模块内存在 Git 元数据。独立的 `worker/workerd` 由同步脚本管理。

- `./tool/cargoPathCheck.js` 完整检查模块清单、工作区成员和路径依赖。同步、发布前使用。依赖缺失、路径越界或模块登记不一致时返回非零。
- `./tool/cargoPathCheck.js --local` 允许尚未检出独立 workerd。只豁免 `app/srv` 和 `app/demo/ops_cert` 明确声明为可选的适配器依赖。已有但不完整的检出仍会报错。两种模式均可追加 `--list` 输出工作区路径。

## 本地测试

- `./test.sh` 先执行本地路径检查，再运行根工作区契约和模拟实现，以及 PostgreSQL、Valkey、S3、DNS、邮件工作区。
- `./test.sh --module db/pg -p anydb_pg_proto` 只运行指定模块中的协议包。将路径换成 `kv`、`obj`、`hio/net` 等即可选择其他工作区。直接使用 `./test.sh -p anydb_spi_obj` 仍按原方式把参数传给根工作区。
- `./test.sh --all-modules` 运行根和全部登记工作区。根、PostgreSQL 与 hio 系列沿用全部特性，其余模块沿用默认特性。独立的 `plugin/pgext` 和外部 workerd 保留各自的构建流程。
- 应用工作区及全模块测试要求先同步 workerd，Cargo 解析可选依赖时也需要适配器清单。显式启用 `worker_workerd` 还需 Bazel 工具和对应缓存。

入口依赖 Bun、项目 Rust 工具链及 cargo-nextest，沿用当前 Cargo 网络和缓存配置。离线环境提前准备依赖及工具链，再运行 `CARGO_NET_OFFLINE=true ./test.sh`。缺少缓存时保留原始错误和非零退出码，脚本不会补装工具或跳过失败项。已安装项目脚本依赖时可运行 `bun test tool/cargoPathCheck.test.js`，仅用临时目录和替身核对路径及参数。


## 新建包和校验发布文件

首次开发时，运行 `./init.sh` 安装共享脚本。已有工具仓仅允许快进。执行 `./new.js spi/example` 时脚本选择根工作区，`./new.js kv/example` 选择键值工作区。脚本会生成源码、测试与相邻文档仓的中文入口，注册前会核对路径和清单。

发布从已提交的根成员、各模块和固定版本的 workerd 导出源码。共享库有独立发布历史，完整检出后用 `./tool/sharedCheck.js` 核对原提交和已登记的文件差异。详见[共享库校验](tool/sharedCheck.md)。
