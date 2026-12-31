# 变更记录

## 未发布

- `hio_srv` 新增 `SrvCfg::body_timeout` 和 `max_request`。单次读取默认超时 30 秒，请求体总时限默认 60 秒。HTTP/2 和 HTTP/3 的处理任务结束后才释放并发名额。
- `hio_restart` 要求控制套接字位于服务用户的私有目录中。收发描述符前校验有效用户 ID，驱动的套接字类型须实现 `AsRawFd`。
- `hio_quic` 在创建 TLS 会话前验证首个 Initial 包。无效包不占连接名额。`hio_h3` 等待整条 QPACK 插入指令到齐后再解码字段名。
- `hio_linux_sys` 限制目录事件队列和每轮读取量。收到 `Overflow` 时请重新扫描目录。

- 破坏性变更（#840）。`hio_queue::SleepGate::try_signal` 与 `hio_exec::CoreState::try_notify` 改为接收同步唤醒回调。将原来的唤醒操作移入回调，删除手动调用的 `mark_delivered`、`rollback_signal` 和 `rollback_notify`。返回 `None` 表示未认领，`Some(result)` 传回本次唤醒结果。旧回调不再误改下一轮状态。无需回滚的交接可用 `SleepGate::signal_now`。`hio_chan::ChanUiGate::try_signal` 已直接提交，返回真时通知 UI 即可。`hio_mesh::CoreWakeGate` 调用方式不变。
- 破坏性变更（#883）。`hio_mock::MockFile` 不再实现 `Send` 和 `Sync`，请在创建它的线程上使用原驱动操作文件。跨实例调用返回 `InvalidInput`，读写会归还原缓冲区，`file_close` 仍由原驱动释放句柄。
- `hio_buf` 公开 `LocalBufMut::try_with_shared_cap`、`Slice::new_keep` 和 `Slice::new_mut_keep`。共享块容量无法表示时返回错误，切片失败时一并归还原缓冲区。
- 破坏性变更。删除无调用者的配置旁路：`hio_rpc` 的 `IdemTable::begin_at`、`IdemGuard::commit_at`、`RpcFrame::with_err_code`、`EcfBlestPathSelector::with_blest_skew`，以及 `hio_req` 的 `PoolCfg::with_max_h2_site`。幂等表统一按真实时钟记录与判断过期，多路径选路与 HTTP/2 站点上限固定取默认值，`PoolCfg::max_h2_site` 仍返回该默认上限。
- `hio_mock` 回收打开文件或接受 TCP、UDS 连接后未领取的结果。调用 `file_close` 或丢弃句柄即释放文件槽和区间锁。对同一文件的两个硬链接执行重命名会保留两个名称（#880、#881、#882）。
- `hio_mock` 拒绝跨驱动操作同号套接字和混用空闲轮询状态。异驱动收发返回 `InvalidInput` 并归还缓冲区，关闭操作只释放句柄所属的端点。`IdlePoll::idle_check_poll` 在取回连接前校验轮询器，失败保留槽位和元数据（#884）。
- `hio_tcp::idle::IdleTcpSet` 拒绝停泊其他驱动实例的流，并原样归还流和元数据（#920）。`hio_dns` 在排空次数用尽前确认接收队列为空才复用 UDP 套接字（#921）。
- `hio_cert::host` 公开 `norm_host` 与 `wildcard_suffix`，供加载器复用缓存键规则。`invalidate` 阻止在途加载回填失效的证书与负缓存。大容量负缓存不再溢出。加载完成或取消时，等待者的唤醒回调可安全访问缓存（#940、#941、#942）。
- `hio_srv` 的各协议与路由压缩层按接收顺序协商全部 `Accept-Encoding` 字段。下游可直接将字段迭代器传给 `hio_compress::negotiate::negotiate_iter`（#930）。
- `hio_req` 检查 HTTP/2 响应的 `Content-Length`。字段非法或重复、正文超长或提前结束时，仅重置出错的流。填充不计入正文长度，`HEAD` 与 `304` 可声明非零表示长度（#931）。
- `hio_h3::H3ServerConn::goaway_with` 拒绝越界或类型错误的流编号，返回 `H3_ID_ERROR` 后可用合法编号重试（#943）。
- `hio_srv_mw::Cors` 要求预检请求携带唯一的合法方法名。方法字段为空、重复或包含列表时，`OPTIONS` 交给普通路由（#950）。
- `hio_macro` 的 `each` 模式识别 `Result::<T, E>` 和原始标识符 `r#Result`，后续核返回的错误也会传播到调用方（#960、#961）。
- `auditAtomic` 检出 AArch64 热点调用的原子辅助函数及 LSE 写入别名（#825、#826）。标准库首次注册线程析构与 rustls 错误析构的特定调用不再触发误报，普通热点直调相同函数仍会检查（#827）。
- `insGuard --update` 在任一选中行的指令离散度超过 `--cv-max` 时失败并保留原基线（#970）。
- 手动构造 `hio_bench::Row` 时请补齐 `cal_iter`，填入全部校准批次的迭代总数，跳过的项目填零。`insBench` 据此计算单位工作量的指令数。缺少此字段的旧报告仍沿用原估算方式（#971）。

- `hio_compress`：gzip 多成员在分块边界上先清 `done` 再 `reset`，截断的后续成员不再被 `finish` 放行；Brotli 流结束后同块尾随字节与再次投喂非空块都判 `CorruptData`（RFC 7932 无多串流语义）；新增 `parse_content_encoding_field_li` 统一合并重复字段的层数上限。
- `hio_req`：响应解码合并全部重复 `Content-Encoding` 字段（此前只用首条），超过层数上限返回 `TooManyLayer`；无 `compress` 特性切片下的测试改用 `#[cfg(feature = "compress")]` 门控。
- `hio_srv`：`Vary: Accept-Encoding` 改为"响应进入内容协商即发"，与请求是否声明编码无关，低于 `min_len`、不可编码媒体类型、`no_compress` 与 `CompressCfg::disabled()` 不发；编码器复用池按 `BuiltinCodec`（含各后端级别/窗口）键控并设上限，出错的一次性编码器不再回池；`content_type_skip` 零分配、`drain_ready` 满批不再多拉一块；嵌套 `CompressLayer` 保留内层更具体的策略；`CompressLayer::with_stack` 的回退分支还原原响应体（此前短于 `min_len`/压后膨胀会丢体），延迟头发头体一律按明文透传，转发任务监听 `close_notified` 以在客户端中止时释放；压缩流的 `StreamOutcome` 在 H1/H3 上区分 `IoErr` 与 `Aborted`。
- `hio`：`DriverGuard::enter_scoped` 的单元测试按 `mesh` 特性门控，纯 `net` 切片可正常跑 `--lib` 测试。
- `hio_uring`：`clippy.toml` 恢复 `sync::Weak` 禁用，`bufring` 的唤醒弱引用改为条目级 `#[expect]`。
- `tool`：`sliceCheck` 注释同步下游仓库更名。

- `hio_compress`（新增）：HTTP 内容编码契约 crate。`Encoding` 与编译进来的算法解耦，`negotiate_accept_encoding` 单趟零分配按 q 值选码，`Codec`/`CodecStack`/`CodecChain` 全程无 `dyn`；`zstd`、`br` 为 `no_std`，`gzip` 蕴含 `std`。解码受窗口（默认 8 MiB，zstd 按 RFC 9659 限制）、输出（默认 64 MiB）与嵌套层数（默认 2）三重上限约束，压缩炸弹与截断帧都以明确错误中止。
- `hio_srv`：默认开启响应压缩（`zstd` > `br` > `gzip`），HTTP/1.1、HTTP/2 与 HTTP/3 共用同一套决策；`Vary: Accept-Encoding` 只在真正进入协商或已编码时出现，未协商的响应头部不受影响；强 `ETag` 在实际压缩时弱化为 `W/`。流式响应每轮抽干通道后 `SyncFlush`，短流退化为精确 `Content-Length`。新增 `CompressLayer` 承载路由级策略与自定义 `CodecStack`（自定义栈自行编码并写 `Content-Encoding`，共享管线见到已有编码即跳过）。请求体按 `Content-Encoding` 逆序自动解压，`Transfer-Encoding: chunked` 可叠加。
- `hio_req`：客户端默认按服务端偏好发送 `Accept-Encoding` 并解压响应，`with_auto_decompress(false)` 与 `with_max_decompress_len` 可覆盖；解码链就地存放在栈上，解码失败毒化 H1 连接 lease 并调用 H2 `poison()`，避免半解压的流被复用。
- `hio` 门面：新增 `compress` / `compress-zstd` / `compress-br` / `compress-gzip` 特性并接入 `srv`、`req`、`full`，转出协商器、编解码栈与 `CompressLayer`。
- `hio_quic`：`peer_cid` 只从已认证的长头包采纳，未认证的伪造 `Initial` 不再劫持连接；空 SCID（RFC 9000 §7.2）被正确接受。
- `hio_tls`：新增 `rustls_plain` 标志，把“rustls 内部仍有未搬出的明文”与 `Parked` 拷贝缓冲耗尽解耦，整窗拷满后队列中的记录仍可读。
- `hio_mesh`/`hio`：新增 `DriverGuard::enter_scoped`，shard 线程退出前释放 `DRIVER_CACHE`，不再把最后一份驱动留到 TLS 析构；顶层守卫仍保留缓存供 `block_on` 复用。
- `hio_srv_mw`：`TraceLog` 记录真实线上字节与流式完成事件（`StreamDone`），级别按状态码映射并与调用方回调串联；日志级别开关改为线程局部，并行测试互不干扰；示例与文档把 `RealIp` 放最后注册，`TraceLog` 因此能读到解析后的地址。
- `tool`：`miriTest` 丢弃缓存测试运行器环境变量并支持按包跳过无法解释的内联汇编（arm64 上的 `ihash` AES）；`sliceCheck` 覆盖压缩特性与 h1/h2/h3 的正交组合。
- `bench`：`crateGen` 使用仓库根与当前模块前缀；net 场景惰性建连，`std` 基准复用常驻 worker 线程池；`hio_bench_mem` 的内联测试移入 `tests/unit`。

- `hio_exec`：回收与抢占的所有 `u64`/`Instant` 计算改用 `checked_add`，时钟到 `u64::MAX` 或超大时间片不再零超时空转或 panic；`RootWake::set_wake` 与 `signal_root` 各补一次 `heavy_barrier()`，配合 SeqCst 复查形成完整栅栏对，闭合跨核唤醒替换钩子的 Dekker 配对；WFQ 的 `current_polled_task()` 谓词加入 `ctx_id` 校验。
- `hio_chan`：阻塞接收在三条 `try_pop_final()` 命中路径上按多等待者条件传递唤醒接力棒；`Select::add` 只对可能就绪的通道置位，探测前清除槽位位图，消除首次停靠的虚假自唤醒。
- `hio_sync`：`Notify::notify_waiter_li` 用栈守卫中继 `stored_permit`，广播期间 waker panic 展开不再饿死其余等待者。
- `hio_mock`：`WouldBlock` 流写重试不再虚增完成计数或绕过退避；`uds_connect` 要求目标已 `listen`；同路径重命名要求源存在；原始句柄就绪消费后清理空 `ready`，取消不再泄漏槽位；`VecCapBuf` 长度按 cap 截断；`fs/file.rs` 内联测试迁入 `tests/unit`。
- `hio_mac`：挂载监听按提交序号丢弃晚恢复的旧快照，基线不再倒退或误报卸载；修正“先取消前者”的并发取消测试。
- `hio_win`：重叠发送/向量/连接/接受的字节计数移入稳定地址槽位；挂载监听改用 `WaitSet` 支持并发等待，并在关闭时先反注册通知再析构 waker 与驱动。

- `hio_queue`：分道队列的车道计数改用 `Acquire` 读取，与生产者的 `tail_idx.fetch_add(AcqRel)` 闭合入睡前复查的 Release-Acquire 配对，消除 ARM64 SC 路径丢唤醒窗口。
- `hio_fsblock`：暂存队列中的取消改为取出停放的 Waker 并在池借用结束后析构，自定义 Waker 重入不再触发 `BorrowMutError`。
- `hio_slab`：`--no-default-features` 下单元测试也能编译（测试期引入 `std`，库构建仍是 `no_std` + `alloc`）。
- `tool`：sliceCheck 新增 Linux kTLS、重启内核与 Windows DNS/FS 平台分支切片，并去掉 `hio_quic` 的重复基础切片编译。

- `hio_uring`：`sock_settle_detach` 先暂停 multishot 接收再取消，取消窗口内已读到的载荷、EOF 与终态错误保留在句柄上并返回 `WouldBlock`，静默后才移除条目并分离描述符。
- `hio_mac`：挂载监听改用 `WaitSet`，并发等待与取消互不覆盖；`WRITE_MASK`/`CLEAR_WRITE` 去掉 `RD_EOF`，写侧 `EAGAIN` 不再抹掉读侧 EOF；`suspend_sock`/`resume_sock` 校验归属，延迟写兴趣不再装入已停泊套接字。
- `hio_epoll`：挂载监听改用 `WaitSet`；`EpollDriver::new` 校验 `DriverCfg` 并把 `SqPoll`/`IoPoll`/`napi` 归一化为实际生效值；`CAP.ktls` 随 `tcp + ktls` 置位。
- `hio_bare`：目录、挂载与控制台事件等待改用 `WaitSet`，并发等待任一顺序取消都不丢唤醒，关闭句柄广播全部等待者。
- `hio_mock`：`MockDriver` 校验 `DriverCfg`；未 `listen` 的流套接字 `accept` 立即返回 `InvalidInput`；错误构造不再经 `std::io::Error` 分配。
- `hio_win`：异步 `WSARecv`/`WSASend` 的 `WSABUF` 与字节计数移入稳定地址槽位，取消后仍有效；`ZeroRecvProbe` 绑定 `&WinSock` 生命周期；`uds_recv_with_handle` 拒绝零负载伪造帧。
- `hio_cert`：释放在途加载槽位时广播唤醒全部排队请求，并发冷加载不再挂起。
- `hio_quic`：服务端仅在成功处理客户端 Handshake 后丢弃 Initial 密钥；永久发送错误立即丢弃该地址队列并排空相关连接；无 1-RTT 密钥时的应用关闭按 RFC 9000 §10.2.3 编码为 `0x1c + APPLICATION_ERROR`。
- `hio_h3`：QPACK 编码器按 `SectionAck` 推进 `known_received` 并受编码窗口约束；HTTP/3 请求/响应头单轮扫描并统一校验 `content-length`。
- `hio_h2`/`hio_srv`：`head_timeout` 改用执行器纳秒时钟并饱和到 `u64::MAX`；`header_all` 复用已知字段索引；H2/H3 合成请求头先校验后分配；`GOAWAY` 的 `last_stream_id` 单调不增。
- `hio_req`：已关闭流的 DATA 连接额度按半窗口批量归还；`AlpnPolicy::H2PriorKnowledge` 未协商 `h2` 时显式失败。
- `hio_srv_mw`：默认通配 CORS 策略的非 `OPTIONS` 请求跳过 `origin` 扫描，`CorsSvc` 不再保留未使用的配置副本。
- `hio_chan`：Select/Multiplex 武装窗口改用 `intent_armed`，不再误清选择器唤醒位；`SendFut` 超时取回载荷后仍传递唤醒接力棒。
- `hio_mesh`：`Sharded` 停机信号补 `SeqCst` 栅栏，杜绝 Dekker 丢唤醒。
- `hio_dns`：Happy Eyeballs 的失败唤醒只作用于正在错峰等待的协调任务，过期许可不再跳过 `CONNECT_DELAY`。
- `hio_exec`：`BlockingPool::spawn` 用 `SeqCst` 读 / `Release` 递增闭合 Dekker 唤醒配对；WFQ 辅助组入队把 Group 0 快路径当前轮询任务计入活跃下界。
- `hio_sync`：`Notify` 与 `Watch` 共用 `waiter` 中的广播排空与 panic 复位实现。
- `hio` 门面：`shm`/`proc`/`tty` 转发到 `hio_bare`，`idle` 转发到 `hio_mock`；`#[hio::main]`/`#[hio::test]` 的返回类型分类不再把含 `Result` 的元组或关联类型误判为 `Result`。
- `tool`/`bench`：`insGuard`/`insBench`/`perfAudit` 正确跳过不可测行；`reqwest` 并发用例连接池上限与场景口径对齐；net 场景跨批次保持连接；`mem_audit` TLS 预算按实际流数缩放；bench 脚本与文档路径更新。

- `hio_slab`：`InFlightSlot::abandon` / `abandon_keep_ctx` 返回 `(bool, Option<Waker>)`，`PagedSlab` 新增 `free_take_waker`；所有取消路径在驱动借用结束后析构 waker，避免 Waker 析构重入触发 `BorrowMutError`。这是破坏性变更。
- `hio_queue`：共享环与分页槽表的 attach 在边界检查后用 `read_volatile` 逐字段快照头部，几何、指纹、长度校验与最终构造只用快照，消除校验与构造之间的 TOCTOU 越界窗口。
- `hio_buf`：`has_idle_arena` 与 `trim` 共用 EWMA 稳态余量预算，稳态空 arena 不再报告可回收；删除 `exact_loop` 不可达分支与过时的 `bytes` 特性注释。
- `hio_reactor`：`tcp_recv_managed` 的 EAGAIN 改用 `note_eagain`，同时清 `RD_ERR | RD_EOF`，不再带 EOF 残留空转。
- `hio_linux_sys`：信号唤醒槽位的注册、释放与水位线更新改用专用锁串行，`sig_handler` 保持无锁；并发复用尾部槽位不再压低水位线导致跨核信号丢唤醒。
- `hio_bare`：clippy 重新禁用 `std::sync::Mutex`，宿主机仿真测试按项 `expect` 豁免。
- `tool`：sliceCheck 覆盖 Linux `idle+ktls`、跨平台 ktls 特性树，以及 `hio_exec`/`hio_net`/`hio_quic [test-support]` 切片。
- 文档：根 README 的评测报告与 `bench/mem` 链接修正（en/zh 同步并重新生成）。

- `hio_slab`：`GenSlab` 的按索引世代记录改为原地覆盖、仅在槽数增长时扩展，空 `drain` 不再分配或复制历史尾部；`WaitSet::take_one` 维护扫描下界，连续转交按槽线性推进，空表常数时间判空。
- `hio_linux_sys`：关闭活跃轮询句柄会唤醒在途等待并返回 closed（同 wd 兄弟句柄继续收事件）；最后一个句柄先 `inotify_rm_watch` 再唤醒，关闭回调里同步重开的监听不再被旧流程删除；轮询权交接与取消转交不再为单个 waker 分配向量。
- `hio_mac`：进程与原始 fd 的 `EV_ADD` / `EV_DELETE` 附加 `EV_UDATA_SPECIFIC`，同一 fd/pid 的并发等待按 udata 独立匹配，不再互相覆盖或误删。
- `hio_mock`：目录/挂载/进程/原始句柄的等待改用 `hio_slab::wait::{WaitSet, WaitId}`，取消只撤销本次登记，同一目标、共用或独立 waker 的并发等待都能收到事件；原始句柄移交保留打开模式、追加语义与 inode 身份；仅 append 打开即可写；`create_new` 遇到已占用的悬空链接返回 `AlreadyExists`；创建文件应用调用方权限位。
- `hio_slab`：`GenSlab::reset` / `drain` 为每个索引保留独立的下一世代，清表后首次重建不会重发清表前的旧键；析构函数 panic 中断清表后，已退出槽在再次清表时仍会推进一代。默认世代上限的既有语义不变。
- `hio_linux_sys`：同一目录监听句柄上的多个等待改为按令牌独立登记（内联优先，竞争时 `GenSlab`），取消只撤销本次登记；轮询权交接在真正接管前可被取消，并按键转交给下一个存活等待者，不再出现其他目录永久停等或丢唤醒。
- `hio_mac`：目录等待复用 `hio_slab::wait::WaitSet`，删除本地 `DirWakers`，行为不变。
- `hio_srv_mw`：`RealIp` 的可信代理头改为单次字段遍历，只带 `X-Forwarded-For` 的请求不再为三个头名各扫一遍；优先级、重复拒绝与末项语义不变。
- `hio_mock`：文件增长恢复摊销扩容（显式预分配仍精确），并新增按容量变化次数判定的三条回归测试；扩容失败改为不分配地构造 `OutOfMemory`。
- `hio_fs`：`read_to_end` 在容量恰为上界且文件在此结束时按 EOF 返回，不再误报 `InvalidData`。
- `hio_req`：非重定向状态不再查找 `Location`，候选状态至多查找一次。

- `hio_mac`：目录监听按等待令牌保存 waker，任意顺序取消只移除本项，事件到达时唤醒全部存活等待者；仅订阅 `RENAME` 时同时订阅 `NOTE_WRITE`，并把同批目录级写入映射为空名称的 `RenameTo` 重扫提示。
- `hio_cert`：`invalidate` 同步清除共享的默认作用域条目，续期后按主机失效不会再命中旧默认证书。
- `hio_mock`：零字节写返回 `Ok(0)` 且不改变长度、内容与时间戳；`set_len`、`allocate`、普通写与向量写在超过 `Vec` 容量上限时返回 `InvalidInput`，分配失败返回 `OutOfMemory`。
- `hio_req`：总超时换算饱和到 `u64::MAX`，超长预算不再截断为零；重定向每跳只检索一次 `Location` 并原地改写请求，不再克隆即将丢弃的请求；删除只供测试的 `test-support` 特性，测试改为直接依赖 `hio_h2`。这是破坏性变更：若外部启用过 `hio_req/test-support`，需改为直接依赖 `hio_h2`。
- `hio_win`：有限等待的毫秒值改为向上取整，1.999 ms 不再被截断为 1 ms。
- `hio_linux_sys` / `hio_linux`：`proc_kill` 只从 `hio_posix::proc` 公开，删除供宏使用的隐藏再导出；cgroup CPU 配额探测单次读取 `/proc/self/cgroup`。
- `tool`：裸机 Miri 默认矩阵自动覆盖全部集成测试目标；`insGuard --update` 在任一选中行测量失败或保留行采样参数不一致时非零退出且不改基线。

- `hio_api_core` / `hio_api_cookie` / `hio_api_captcha` / `hio_api_gen` 与浏览器运行时拆分到独立仓库 `hio_api`，hio 只保留运行时；`hio_test_http` 去掉 `rpc` 特性，原 `api/core` 的 `h2_rpc` / `h3_rpc` 集成测试随迁至该仓库。这是破坏性变更。
- `hio_fs`：`read_to_end` 首次预分配与循环增长都先校验 `Vec<u8>` 容量上限，超出返回 `InvalidData`，分配失败返回 `OutOfMemory`；元数据谎报超大尺寸或读取中跨过上限不再 panic，恰好在上限结束的文件按 EOF 正常返回。

- `hio_macro`：入口属性解析接受前导 `::`，叠加绝对路径的 `#[::hio_macro::test]` 或 `#[::hio_macro::main]` 时在第二个属性处报告组合冲突并保留完整路径，不再误报缺少 `async`。

- `hio_http_base` / `hio_http1`：字段值控制字符扫描改为 fearless_simd
  运行时分发（16/32/64 字节宽，Miri 走标量回退），并把 UTF-8 校验融合进
  同一次遍历；纯 ASCII 值不再调用 `from_utf8`，HTTP/1.1 头值与 H2/H3 字段
  解码共用该入口。
- `hio_srv`：HTTP/1.1 请求目标不再为 origin-form 预扫一遍可见 ASCII，改由
  `valid_path` 单次覆盖；absolute-form 保留一次整目标扫描以覆盖
  `absolute_target` 丢弃的查询串，`Span::text_unchecked` 的 UTF-8 契约不变。
- `hio_http_base` / `hio_http1`：HTTP/1.1 头字段文本访问、`Connection` /
  `Content-Length` / `Transfer-Encoding` 折叠、请求伪头语义与 scheme 前缀识别
  各收敛为一份实现，新增 `HeaderView`、`Framing` / `FramingErr` /
  `ContentLenPolicy`、`PseudoReqErr` / `validate_request_pseudo`、
  `scheme_prefix_len`。客户端与服务端删除各自的 span `unsafe`、分帧折叠与伪头
  校验；服务端已知字段槽位改存字段下标，响应字段的大小写与合法性过滤在 HTTP/2、
  HTTP/3 间共用。

- `hio_win`：信号状态机增加显式停机标志；驱动析构期间迟到的 `WinSignal` 释放不再递减已清零的本地与进程级订阅计数，避免 debug 下溢与 release 下 `GLOBAL.ref_cnt` 回绕。
- `hio_win`：管道 `raw_fd_wait` 在完成包创建或关联失败时先取消并结算已提交的零字节重叠读；内核仍报告 `ERROR_IO_INCOMPLETE` 时连同事件句柄一并泄漏，不再释放内核仍在写的 `OVERLAPPED`。
- `hio_win`：字节范围锁在重叠句柄上处理 `ERROR_IO_PENDING`，在 offload 工作线程用事件与 `GetOverlappedResult` 等到内核脱离栈上 `OVERLAPPED` 后再返回，不再把挂起当错误并写穿工作线程栈。
- `hio_win`：宽字符文件名解码改为按 2 字节步长安全读取，奇地址 UTF-16LE 切片不再错位或丢失首尾字节。
- `hio_linux_sys`：卷信息魔数改用独立位模式转换，32 位 glibc 上 `statfs.f_type` 为负的 btrfs/f2fs/cifs 等不再触发 panic，F2FS/EXT4 大小写折叠判定不再因符号扩展失配；新增魔数零扩展单测。
- `hio_posix` / `hio_linux_sys`：32 位 Linux 上 `stat.st_ino` 与 `st_mtime_nsec` 的宽度差异统一按 `u64`/`i64` 展开，`--all-features` 不再因元数据类型不匹配而编译失败。
- `hio_posix`：Apple 目标的 `sock_linger` / `set_linger` 改用秒单位的 `SO_LINGER_SEC`，不再把秒数写进按内核时钟滴答计数的 `SO_LINGER`，与外部按秒设置的 linger 互操作且与 Linux 语义一致。
- `hio` 门面公开运行时之外的可复用面：新增 `hio::slab`（`Slab`、`GenSlab`、`ReadyKey`、分页槽位表）、`hio::mock`（确定性测试后端）与 `http1` / `http2` / `http` 特性下的 `hio::http`（共享文法、HTTP/1.1 头扫描与连接状态、HTTP/2 帧与 HPACK）；根导出补 `ErrorKind`、`MaybeYield`、`maybe_yield`、`need_preempt`，`r#trait` 补传输驱动契约，`buf` 补 `AsyncReadManaged`。`hio_req` 不再公开 `HpackEncoder`、`HpackDecoder`、`find_lf`、`find_colon`，改由 `hio::http::h2::hpack` 与 `hio::http::h1` 提供；`HpackField` 仍随 `H2Head` 签名公开。这是破坏性变更。
- `hio_trait` 不再导出 `IoClass` / `IoClassCfg` / `IoOpKind` / `MAX_IO_CLASS`，这些用户态 I/O 调度类型改由定义它们的 `hio_fs` 导出；`DEFAULT_IO_SHARE` 仍留在 `hio_trait` 作为 `HardwareProfile` 的默认值。`hio::fs::*` 的路径与签名不变。这是破坏性变更。
- `hio_trait` 删除公开枚举变体 `SetupTier::TaskrunNoMmap`：任何接受 `NO_SQARRAY`（6.6 引入）的内核必然也接受 `NO_MMAP`（6.5 引入），自动链在它之前先试 `Taskrun`，该档永远轮不到；显式固定该档的调用方改用 `TaskrunNoSqarray` 或 `Auto`。`hio_uring` 的 `sq_idle_ms` 同步去掉已由 `DriverCfg::validate` 排除的零预算兜底。这是破坏性变更。
- `hio_buf` 删除 `bytes` 可选特性与 `ByteBuf`/`ByteBufMut`：工作区内只有一条探针测试用到它们，正常依赖图不再引入 `bytes` crate；`hio` 门面同步去掉 `bytes` 特性与其二次导出。这是破坏性变更。
- 测试夹具收口到仅作 dev-dependency 的 `hio_test_support`：逐字相同的 `block_on`（7 处）、`block_on_once`（2 处）、计数 waker `CountWake`（2 处）与唯一临时路径 `tmp_path`（9 处）改由它提供，14 个 crate 的 `tests/`、`examples/` 因此少掉各自一份实现。带驱动参数的 `block_on(&driver, fut)` 不属于重复代码（每处驱动的是不同后端循环），保持各套件自己持有。
- `hio_mac` 与 `hio_linux` 不再泄漏 `hio_reactor` / `hio_slab` 这两个由可选依赖隐式生成、且从未被引用的特性名，改为在 `net` / `idle` 里显式 `dep:` 引入。这是破坏性变更：若有人直接启用过这两个幻影特性，需要改开对应的能力特性。
- 目录按领域重组，`git mv` 保留全部历史：内核（L1–L4）进 `kernel/`，网络栈进 `network/`（`net`、`tcp`、`udp`、`uds`、`dns`），HTTP 栈进 `http/`（`http_base`、`http1`、`h2`、`h3`、`req`、`srv`、`srv_mw`），TLS 与证书进 `crypto/`，QUIC 与热重启进 `transport/`，评测套件进 `bench/`（`suite`、`mem`），测试夹具进 `test/`（`fixture`、`test_http`、`test_support`）；根目录只留门面 `hio`、过程宏 `macro`、`fs` 与 `signal` 两个单 crate 领域以及 `api/`。包名、特性与公开接口不变，仅 `path` 依赖、文档链接与批次表随之更新。这是结构性变更：本地 checkout 需要重新 `cargo build`，外部按路径引用工作区 crate 的脚本需同步。新增仅 dev-dependency 的 `hio_test_support`，供各测试套件共用轮询、唤醒器与临时路径夹具。
- `hio_exec`：WFQ 单次计费以协作切片为上界，核线程被操作系统抢占的墙钟时间不再记进被轮询组；poll 内真阻塞同样只记一个切片，保持既有的协作式取舍。
- `hio_exec`：等权分组的无饥饿测试改为固定 poll 步数加固定记账量子，断言严格轮转（组间计数差不超过 1），不再依赖墙钟窗口与重试；新增 crate 内确定性 WFQ 轮转单测。
- 通用 HTTP 服务端与传输层移出 `api/`，平铺到仓库顶层并去掉 `api_` 前缀：`api/srv` → `srv`（`hio_srv`）、`api/quic` → `quic`（`hio_quic`）、`api/quic_dcid` → `quic_dcid`（`hio_quic_dcid`）、`api/h3` → `h3`（`hio_h3`）、`api/cert_trait` → `cert_trait`（`hio_cert_trait`）、`api/cert` → `cert`（`hio_cert`）、`api/restart` → `restart`（`hio_restart`）。`api/` 只保留 `core`、`gen`、`js`。不保留旧包名别名。这是破坏性变更。

- `hio_srv_mw`：新增通用 HTTP 中间件 crate，`RealIp`、`Cors`、`BodyLimit`、`TraceLog` 与 `Ip` 从 `hio_api_core` 移出，不再依赖 `icode` 与 `hio_api_core`；`Cors::new()` 默认请求头只允许 `content-type`，需要验证码头的调用方自行 `allow_header("c")`。`hio` 新增 `srv-mw` 特性并加入 `full`，`hio::srv` 转出这些中间件。这是破坏性变更。
- `hio_srv_mw`：`Cors::new()` 默认不携带凭据，`CorsOrigin::Any` 因此直接发送 `*` 且不带 `access-control-allow-credentials`；需要跨域 Cookie 的调用方显式 `with_credential(true)`，并自行用 `Fixed`/`Echo` 限定来源。这是破坏性变更。
- `hio_srv_mw`：`RealIp` 的 `X-Forwarded-For` 改为取最后一个字段行的末项，追加式代理不再信任客户端可伪造的前缀；`Cors` 只把带 `Access-Control-Request-Method` 的 `OPTIONS` 当作预检，普通 `OPTIONS` 正常进入路由。

- `hio_win`：接收缓冲区装不下 UDP 数据报时按截断短读成功返回（同步路径报 `WSAEMSGSIZE`，完成端口报 `ERROR_MORE_DATA`），不再返回错误，并置位 `truncated`；截断标志从真实槽位读取，去掉伪造的空 `OVERLAPPED` 与重复查表；signal 的关闭句柄错误统一 `IoError::closed()`，`is_closed()` 可正确分类，删除伪造的 `BrokenPipe` 与无效文本常量。
- `hio_win`：异步 GSO 路径把提供方的 USO 拒绝缓存到套接字，后续发送不再为每个包重试一次必败的 `WSASendMsg`；单数据报接收的 `WSARecvFrom` 与 `WSARecv` 收敛到由 `RecvForm` 选择的同一骨架，异步与非阻塞入口共用一次 `set_len` 发布，地址路径的内联完成不再丢失 `MSG_TRUNC`。
- `hio`：`tls` 特性恢复为纯用户态 TLS，新增独立 `ktls` 特性转发 `hio_tls/ktls` 与 `hio_linux/ktls`；`full` 与 `srv-tls`/`srv-h3` 不再强制内核卸载，需要 kTLS 时显式并开 `ktls`。这是破坏性变更。

- `hio_mac`：`proc_wait_exit` 在 `EVFILT_PROC` 注册与子进程退出竞争时轮询 `waitpid`，不再偶发返回 `ESRCH`。
- `hio_http1`：新增共享 HTTP/1.1 分帧 crate，收拢客户端与服务端重复的线格式内核（SIMD 控制字节扫描、RFC 9110 token 表、字段行切分、预读窗口与 chunked 解码器），`hio_req` 与 `hio_srv` 的扫描模块改为薄封装；分块大小行与 trailer 共用 `max_head_len`，超长按 `TooLarge` 拒绝；`Span::text` 改为 `unsafe` 的 `text_unchecked`，扫描器已保证 UTF-8，字段读取不再逐次复检。
- `hio_http1` / `hio_req` / `hio_srv`：读 future 被丢弃时窗口与光标一起失效并置毒，后续 `fill` 返回 `ConnectionAborted`；只有 future 正常返回才恢复窗口，客户端与服务端读入口的取消契约同步写入文档。
- `hio_req` / `hio_http_base`：`Builder`、`Request` 与 `HeaderPair` 携带输入生命周期并用 `Cow` 借用 URL 与字段，字段不超过 8 个时内联存储；HTTP/2 头部复用 HPACK 解码字段向量；重定向不再构造中间 `String`；HTTP/2 链路 EOF 对幂等方法重放一次，与 HTTP/1.1 一致；连接池租约访问器不再返回 `Result`，删除 `PoolClosed`；站点表改为单张密集表加侵入式 LRU；响应头访问器不再分配字段向量；HTTP/2 发送路径把字段过滤与语法验证融合为单遍，`&str` 字段不再重复校验 UTF-8 与不可达的 hop/te 检查，验证仍在编码前完成；HTTP/2 响应头在 HPACK 解码字段向量上原地校验并压缩，去掉前导 `:status` 后不再二次分配。这是破坏性变更。
- `hio_http_base` / `hio_req` / `hio_srv`：`Method` 与 `StatusCode` 收敛到共享 `vocab`，客户端未知方法单独保存原始 token；无体状态判定收敛为共享 `bodyless_status`，205 不再被当作有体响应。这是破坏性变更。
- `hio_http_base`：前缀整数解码对运行中的累加和做 `checked_add`，每个数字组单独落在移位窗口内但总和溢出时返回 `Overflow`，不再在 debug 下 panic 或 release 下回绕。
- `hio_tls`：加密路径合并为单个 `Batch` 状态机，连续记录与向量记录共用同一条封包流程；`TlsError::Io` 直接承载 `hio_trait::IoError`，转换不分配并保留错误种类与原始码；删除不可达的尺寸类降级，批次分配不足返回 `RecordOverflow`；构造器统一接收 `Rc<BufPool>`，不再各自新建私有回收池，删除 `with_pool`。这是破坏性变更。
- `hio_win`：`ZeroRecvProbe` 改为 RAII，拥有槽位并在析构时取消；挂载快照在共享 offload 工作线程执行，首次轮询直接给出完整表；能力探测不再吞掉真实错误，仅缓存真正的不支持；`tcp`、`fs`、`mount` 拆为目录模块，散列读写合并为单一 `seg_loop`，套接字完成路径共用 `sock_outcome`；挂载 watch 的关闭与等待取消改用 `borrow_mut`，借用冲突不再静默留下槽、waker 与注册。
- `hio_exec`：任务收件箱世代压入 64 位状态字；子刻度定时器改为最小堆，装载、取消与触发均为 O(log K)；所有完成路径收敛到一个 `finish()`，删除 `RunGuard` 与 `complete_empty`；就绪队列统一为 `ReadyQueue<const CAP>`，移除溢出标志；`block_on` 只采样一次脏标志。
- `hio_sync` / `hio_chan` / `hio_mesh`：等待组改为槽位表注册并复用唤醒缓冲；oneshot 接收状态收进单个枚举；`Select::sc_all` 读取缓存的单消费者计数；分片工作线程采用与运行时一致的 8 MiB 栈下限；删除不可达的 mpsc 扩容与防御分支；`WaiterNode::link` 标为 `unsafe fn`，把 pinned 与未链接契约写入 `# Safety`；分片作业在停止后快速失败，已入队作业结算为 `ChannelClosed`，不再永久挂起；oneshot 发送与 `Drop` 共用发送端退出唤醒，`select` 的提示探测收敛为 `HintPlan` 单一判定；mesh 分片启动锁中毒向上返回，不再当作成功继续。这是破坏性变更。
- `hio_chan` 删除根级的 `OneshotPool` / `OneshotTx` / `OneshotRx` 再导出，改为只从公开的 `oneshot` 模块提供，消除同一组类型的双路径。`hio` 门面仍保留 `hio::chan::OneshotRx` / `hio::chan::OneshotTx` 与 `hio::chan::oneshot::*` 两种入口；直接依赖 `hio_chan` 根路径的下游需改从 `hio_chan::oneshot` 导入。这是破坏性变更。
- `hio_mock` / `hio_bare`：模拟管道按字节环保存数据，文件传输去掉多余缓冲，句柄槽位复用且 unlink 保留打开中的 inode；取消改用操作位置映射；裸机外发缓冲改为 `Box` 持有，仅在描述符离开队列时装箱取消负载；mock 的原始切片视图改由只读与可写两个 helper 构建，SAFETY 契约集中一处；mock 挂载与目录监听的外来句柄文案改用 `hio_trait` 共享常量；connected UDP 端点按固定对端过滤输入，外来数据报不再进入接收队列，`recv_meta_from`、`recv_batch` 等入口与 `try_recv_connected` 看到同一视图；模拟网络可按上限拒绝超长数据报并报告 `MessageTooLong`。
- `hio`：删除根部的隐藏重导出，`tuning` 与 `r#trait` 成为文档化公开面；拓扑探测失败向上返回错误而不再退化为空拓扑；`resolve` 为仅启用 `mesh` 的进程安装退避档位；线程本地 net 与 resolver 缓存合并为单一驱动缓存，resolver 命中不再读取系统 DNS 配置；`hio::srv` 删除 `hio_api_restart` 与 `H1Conn` 的越界重导出，`srv` 特性不再附带重启依赖；托管与裸机的 `rt::tuning` 共用一份重导出列表；`net` 门面无条件转出 `NetExtDriver` 与 `SockKeepAlive`。这是破坏性变更。
- `hio_srv`：`StreamBody::channel` 原样转发容量，`cap == 0` 由底层 `hio_sync::mpsc::channel` 的断言暴露，不再静默改成 1；零容量属调用方违约。这是破坏性变更。
- `hio_srv`：HTTP/1.1 分帧改用 `hio_http1`；HTTP/2 与 HTTP/3 直接复用已解析头部，不再经 HTTP/1.1 文本重解析；读看门狗按活跃流索引；路由只解析一次路径，字段查找跳过 UTF-8 重校验；HTTP/2 连接按角色拆分模块；HTTP/2 响应在编码前按对端 `SETTINGS_MAX_HEADER_LIST_SIZE` 校验头大小，超限以 `RST_STREAM` 终止且不污染 HPACK 动态表；HTTP/2 响应头先单遍收集并校验，再统一编码，不再重复小写化与合法性扫描；通道满时 `ChunkSendErr::Full` 归还未发送缓冲，入队快路径不再克隆；HTTP/2 与 HTTP/3 的常规字段在构建时只校验并写入一次，合成 `host` 在字段循环后追加；HTTP/3 请求头直接复用已通过 `BodyReader` 校验的长度，删除不可达的 `content-length` 复检。
- `hio_api_core` / `hio_api_gen`：请求属性名改为内联存储，批次去重不再分配 `HashSet`；删除核心路径的重复防御与生成器的 O(n²) 死检查；生成器的路由归组改为一次遍历建索引，输出顺序不变；clap 已保证的必填参数直接 `expect`，缺失视为编程错误，不再伪造成功分支。
- `hio_cert`：证书 LRU 改为有序索引，命中 touch 为 O(log n)，容量恒等于存活条目数，去掉全量压缩尖峰。
- `hio_h2` / `hio_h3`：HTTP/3 读取经单一帧缓冲，正文状态机在请求与响应方向共用；流装配器增量记录分段，不再重建 `BTreeMap`；QPACK 强制阻塞流预算，静态表项不再线性查找或整体复制；HPACK 编码器设顶不再经 `Result`，动态表淘汰复用插入时记录的 bucket；前缀整数编解码收敛到 `hio_http_base::prefix_int`，由 HPACK 与 QPACK 共用；H3 请求头伪头值直接接管拥有缓冲，字段表按已知数量预留；发送侧 `:authority` 取值校验归并到共享检查，收发两侧同一规则；H3 帧读取复用 chunk scratch，逐块读取零分配；QPACK 编码器流中长度前缀与字符串体分两次到达时按 `QuicError::Short` 留在 `inbuf` 等待后续数据，不再当作帧错误终止连接，并删除不再使用的 `Error::Frame`。
- `hio_epoll` / `hio_linux` / `hio_tcp`：就绪槽位在挂起与恢复之间复用，不再重建 `Rc<SockReady>`；Linux 选择器每个后端共享一个 `Rc`，轮询分支与 `io_uring` 保持同一 API；`epoll` 与 `mac` 共用一个 TLS 延迟队列；Linux 信号关闭与等待取消不再吞掉借用冲突，kind 计数按真实订阅严格递减；CPU 分类直接复用探测快照，不再二次读取 sysfs；`RxWindow::set_buf` 无条件安装收到的块，空块不再被提前丢弃，后续读取不会走进不存在的空块分支。
- `hio_queue`：park 等待失败不再折叠成 `Woken`，futex 被 seccomp 拦截等环境错误在调用点 panic 并写入 `# Panics`；park 互斥量与 Windows 信号量缓存中毒直接暴露；分段队列删除不可达的空闲块边界修补、逐槽守卫与重复的 successor CAS，`install_next` 直接 store。
- `hio_linux_sys`：目录 watch 的等待守卫改用 `borrow_mut`，借用冲突当场暴露，不再静默遗留 waker；拓扑探测不再读取未导出的 `topology/core_type`，只按 atom 列表与 `cpu_capacity` 分布分类，省掉每个 CPU 的一次 ENOENT；批量目录扫描的 32 KiB 缓冲改为线程局部复用，首次分配后不再清零。
- `hio_epoll` / `hio_mac` / `hio_bare`：turn 结束回收 waker 缓冲直接赋值，删除恒真的空判断与不会失败的 `try_borrow_mut` 回退；借用冲突改为当场暴露，不再静默丢弃缓冲容量。
- `hio_bench` / `hio_bench_mem`：基准实现通过单一注册表登记；`bench_mem` 在背压下让出，参数只校验一次；`memAudit` 在 Linux 切片补 `epoll`，size 与 RSS 审计不再被缺失的事件循环挡住。

- `hio_uring`：多shot 条目在描述符槽中记录完成标识，关闭与首次轮询不再扫描全部条目表；链接超时改为每槽状态机并复用溢出 timespec 分配；提供缓冲区环的按块元数据合并为单次借用，非增量模式不分配增量表，组标识在注销后回收；固定描述符表按需分配，连续槽位合并为一次注册更新，取消与超时移除队列原地复用容量；多shot 条目先解析消费已有项，再按表单退休回退，被取消的 `recv` 条目不再滞留；NAPI 与固定描述符能力位在状态切换时写入驱动单元，`cap()` 直接读取，不再因借用误报不支持；内核超时统一钳制在 `MAX_KTIME_SEC`（为纳秒余量留出空间）以下，超长秒数不再回绕成负值提前到期。
- `hio_uring`：多shot 条目终态完成改为保留停靠者注册并逐个唤醒，结果留在条目状态里；最后一个调用方离开（轮询取走或 future 被丢弃）在同一借用内移除 token 并摘除 finished 条目，释放描述符引用与提供缓冲区环，被取消的调用方不再永久钉住资源；`fs,net`、`fs,udp` 与 `fs,uds` 切片把 tcp 专用 helper 的 cfg 收窄，未用导入不再出现，切片矩阵补上这些组合。
- `hio_trait`：`AsyncWriteAtRent::write_at` 改为接受 `&self`，定位写不再独占句柄。驱动层本来就用显式偏移提交（`pwrite`、overlapped 写、ring 条目），因此同一文件的多个不重叠区间可以同时在途；`&T` 与 `&mut T` 都转发到具体类型；`KtlsKey` 去掉 `key_len`/`iv_len`，长度由 `KtlsCipher` 派生，删除多层 clamp 与后端校验；新增 `sort_mount_li`，mac 与 win 的挂载快照共用按挂载点排序并保留末层去重；UDS 的内部 NUL 与传描述符容量文案收进 `text`，posix 与 win 共用。这是破坏性变更。
- `hio_buf`：`ReadRentExt` 新增 `append`，直接读入 `Vec<u8>` 的空闲容量并推进可见长度，短读只发布驱动实际写入的字节，不经过中间分配；`page_byte` 直接信任 `sysconf(_SC_PAGESIZE)`，删除 4 KiB 兜底。
- `hio`：`dns` 门面新增 `current_resolver` / `try_current_resolver`，DNS 解析器随运行时首次使用构建、缓存答案随本次 `block_on` 结束释放；`tcp` 门面新增 `listen`、`listen_reused`、`connect` 与 `connect_host`，`connect_host` 按 Happy Eyeballs 解析并竞速连接。
- `hio`：`srv-mw` 门面补转出 `real_ip_of` 与 `set_real_ip`，仅依赖 `hio` 的应用挂载 `hio::srv::RealIp` 后即可读回解析结果，无需下沉到 `hio_srv_mw`。
- `hio`：`buf` 门面补转出 `IoVecBuf` / `IoVecBufMut`，实现 `read_vec` / `write_vec` 的调用方无需再依赖 `hio_trait`。

- `hio_buf`：`PageArena` 新增 `hint_hugepage`，在 Linux 上用 `MADV_HUGEPAGE` 请求透明大页，其他平台返回 `false`。
- `hio`：`fs` 门面新增 `fixed_buf`、`register_buf_li`、`unregister_buf_li`，把 `io_uring` 的注册缓冲区暴露为跨平台接口。普通 `read_at` / `write_at` 在缓冲区整体落在一个注册槽内时自动改用 `READ_FIXED` / `WRITE_FIXED`，缓冲区所有权仍随 future 走，取消后由驱动保留到完成，调用方无需传裸指针。`unregister_buf_li` 标为 `unsafe`，要求所有固定传输都已回收。

- `hio_restart`：新增 socket 层重启设施 crate，承载 `SK_REUSEPORT` eBPF 分流、QUIC DCID 世代布局、`SCM_RIGHTS` 监听交接与 `systemd` 就绪上报；`hio_srv` 移除内嵌重启子系统及其对 `hio_quic_dcid`、`hio_uds`、`libc` 的依赖，eBPF 解释器只在 `test-support` 构建暴露。这是破坏性变更。
- `hio_posix`：`SockOptValue` 改为 `unsafe trait`，把“任意位模式合法”写入 `# Safety`；`fill_pass_cmsg` 改为 `unsafe fn`，要求句柄数不超过上限，避免越界写。这是破坏性变更。
- `hio_dns`：`with_attempt_cnt` 改收 `NonZeroU8`；应答解析绑定问题名，问题段必须恰好一条且名称逐标签比对，迟到或串号应答不再被当作当前查询结果缓存；TCP 长度前缀在 `read_exact` 成功后直接解码，删除不可达的 `try_from` 伪错误分支。
- `hio_udp`：GSO 段表超限由统一检查拒绝，不再静默截断；接收批量缓冲尾部在交给内核前始终清零，不再用静默跳过掩盖契约违反；connected 接收新增无地址原语，各后端显式实现，不再经 `recv_from` 白拷来源地址；`recvmmsg`/`sendmmsg` 的 mmsghdr 填充、批量调用与元数据解码收拢到 `hio_posix::net_ext`，reactor 与 io_uring 共用同一实现；批量发送的包数与目的地配对联收敛到 `hio_trait::batch_send_cnt`，非空包表配空目的地表在提交前按 `InvalidInput` 拒绝，Windows、mock、reactor 与 io_uring 共用同一规则。
- `hio_quic`：接收重组缓冲按比例压缩，流读取的搬移量摊还为线性；端点 drain 不再为被截断连接每轮分配临时向量；删除 anti-amplification 中只写不读的诊断状态及每包写入；accepted 连接在 `ConnEntry` 记录已交付，重传的 Initial 或 0-RTT 不会把它重新压回 accept 队列；发送刷新返回首个套接字错误，`EMSGSIZE` 时端点减半数据报尺寸并重放该批，无法收敛到 `MIN_MAX_UDP` 的连接关闭；`ErrorKind` 新增 `MessageTooLong` 并从平台 `EMSGSIZE`/`WSAEMSGSIZE` 还原。
- `hio_fs`：`DirectWriter` 的暂存块恒为一个扇区，`stage_mut`、`free` 与读写视图直接按整块使用，删除不可达的长度比较与伪造 `InvalidData` 分支，仅保留取消后块丢失的报错。
- `hio_fsblock`：完成路径只标记槽位落地，删除伪造 EIO 的错误码编码与只写不读的槽位状态码，错误统一由 `FsOutcome` 承载。
- `hio_slab`：`InFlightSlot::state` 直接转译已保证合法的状态字，删除未知值静默折叠成 `Free` 的分支。
- `hio_slab`：`PagedSlab` 缓存最近一次分配命中的页目录项（页地址与空闲位图），claim/release 热路径不再先查 `avail` 与目录；缓存页不是最低可用页时回落位图，保持最低页优先的密集分配顺序；每次更新仍回写目录，`reclaim_idle`、`live_max_idx` 等扫描继续读取权威位图，回收缓存页时同步失效缓存。
- 文档：根目录、TCP、macOS、http_base 与 trait 的 README 删除已移除的 `write_zc`、私有 API 与过时特性依赖，补齐 `idle` 模块说明；`consumerSmoke` 指向 `hio` 门面并从其 `Cargo.toml` 读取发布版本。
- 文档：http_base、req、api_core、mac、mock 与 quic_dcid 的 README 对齐当前 API，mac 与 mock 补列已连接接收原语，`serve_h3` 文档说明依赖 h2，i18n 缓存同步。

## 0.1.2 技术预览

- `hio`：`watch` 门面补齐 `wait_proc_exit` 与 `wait_raw_fd`，与 `dir_watch_open` 等辅助函数一样从当前运行时取驱动；`net` 门面转出 `AsDriverSock`，业务代码不再直接依赖 `hio_trait`。
- `hio_req`：`ClientBuilder` 新增 `with_root_cert`，按 DER 追加信任锚点；`StatusCode` 新增 `is_success`。

## 0.1.1 技术预览

首个公开版本，发布 31 个包，英文文档作为源语言。门面包的包名是 `hio`，库名仍是 `hio`。

- 六层拓扑：纯契约、低内存底座、POSIX 公共底座、平台后端、调度与通信内核、领域包与门面。
- 单核常驻内存目标小于 64 KB，十万空闲 TCP 连接用户态内存目标小于 128 B。
- 跨平台后端：Linux `io_uring` / `epoll`、macOS `kqueue`、Windows IOCP 与 IoRing、裸机钩子、确定性混沌模拟。
- 通道与队列：无锁 SPSC / MPSC / MPMC、分段无界队列、栈内联等待节点、位图选择器。
- 领域包：TCP、UDP、Unix 域套接字、文件、DNS、TLS、HTTP 客户端、信号。
- 整理重复与冗余代码：
  - `hio_net`：新增 `OwnedSock`，`TcpStream`、`UnixStream`、`UdpSock` 与监听器共用，删除不可达的 `Closed` 错误变体；`UnboundUds` 并入 `Unbound`，`Unbound::from_raw` 去掉两个未用参数；`hio_udp` 的 `sock.rs` 拆为目录模块。
  - `hio_req`：`h2`、`h1`、`hpack`、`pool` 拆为目录模块，删除 `H2Conn::with_pool`、`H2Conn::pool` 与根部的 `mid` 二次导出，`HpackEncoder::encode_header` 不再返回 `Result`，破坏性变更。
  - `hio_fs`、`hio_dns`、`hio_tls`、`hio_macro`：拆分大文件，合并重复分支，删除死代码；`hio_fs::FsError::Closed` 移除。
  - `hio`：合并十个透传小文件，`OpenOpt` 改为类型别名并由 `open_opt()` 构造，`read_link`、`symlink`、`hard_link`、`dir_watch_next` 不再显式传驱动，`dns` 特性不再强制开启 `hio_dns/tcp`，破坏性变更。
  - `epoll` 与 `mac` 的文件、套接字转发样板收敛到 `hio_fsblock`、`hio_reactor` 的宏。
- `hio_bench`：修正 `reqwest` 与网络场景的线程元数据，写缓冲与 UDP 批发改为计时外预分配；评测报告按平台分档，明细由 1 万行精简到约 1300 行。
- `hio_trait`：`ProfilePreset::Latency` 不再派生任何 `poll_mode`，只缩短时间轮刻度并收紧在途预算。回环请求/响应实测 `SqPoll` 每往返多一次跨线程唤醒、慢 3.2 到 3.6 倍，`BusyPoll` 因反复 `io_uring_enter` 仍慢 15% 到 20%；`SqPoll` / `BusyPoll` 改为只由 `HardwareProfile::with_poll_mode` 显式选择。`ProfileEnv` 随之移除 `low_power`、`cgroup_cpu_quota`、`allow_auto_poll` 及其 `with_*` 方法，这是破坏性变更；低功耗、cgroup 配额与自动轮询门禁仍由运行时构建器在推导后处理。
- `hio_exec`：`Sleep` 的 `TimerNode` 改为首次轮询时就地初始化，内层 future 已就绪的 `Timeout` 不再构建节点；`Sleep::node` 因此返回 `Option<&TimerNode>`（首次轮询前为 `None`），这是破坏性变更。
- `hio_uring`：buffered 传输先 `RWF_NOWAIT` 探测，命中时在提交线程完成；文件系统连续拒绝后改为提交线程内联阻塞写，连续两次超过按长度缩放的门限（100 MB/s，下限 2 ms，1 MiB 封顶约 10 ms）再退回 ring；`open` 同样内联并提供慢查找阀门。文件固定槽延迟到首次真正传输时注册，套接字固定槽延迟到第 8 次操作，短命连接不再产生 `io_uring_register` 调用。`DriverCfg` 新增 `inline_open` / `inline_probe`（默认开启），需要完全异步或测试取消语义时可关闭。
- `hio_dns`：`ResolveFuture` 去掉整台网络状态机作为类型参数，新增同步单地址查询 `Resolver::resolve_one`，`dns/cache_hit` 54.0 → 14.6 ns；异步 `resolve` 保持约 48 ns 服务多地址与缓存/网络路径。
- `hio_bench`：`net/tcp_conn_rate` 与 `net/udp_batch_64` 改为客户端与服务端同环驱动；UDP 批量行去掉每包分配并改用非阻塞批量收包加让渡；记录各网络场景的线程模型。
- `hio_exec`：等待 `JoinHandle` 的汇合任务由完成通知排到就绪队列 FIFO 端，批量派生后逐个汇合不再反复唤醒汇合方；批量派生、汇合与已就绪超时路径减少间接调用与状态写入。

已知限制：

- 停驻密集的异步通道场景仍落后 kanal 1.4 到 1.8 倍，差距在等待链路，不在每消息指令数。
- 协议栈只覆盖到当前测试矩阵，TLS / HTTP / DNS 的首发定位是可用而不是全面。
- macOS 的发布前实测需要人工完成 Tailscale 授权，首发说明不承诺该主机的数字。
- `hio_bench` 的 `rust-version` 是 1.100，如果首发当天 stable 低于该版本，它最后发布或暂不发布。
