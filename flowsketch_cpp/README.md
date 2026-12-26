# FlowSketch 单节点统计插件

当前配置为 **revision 8**。30 个开关控制 35 个业务输出，字段、存储和合并方式见[设计文档附录](../docs/FlowSketch_设计文档.md#附录-指标字段与合并公式)。

在 Sapp 的 TCP_ALL 与 UDP 关闭回调中读取 project。先用 MAAT 扫描地址和端口，把规则编号映射到策略槽位。写入窗口时先更新系统槽 0，再按槽位排序去重，分别更新命中策略。

## 从一条流读起

1. 在 [flowsketch.cpp](src/flowsketch.cpp) 找 `fs_process` 的 `switch (state)`。`PENDING` 创建单流时间记录，`DATA` 更新末包时间，两者都用 `fs_observe_packet` 推进线程进度。`CLOSE` 调用 `fs_on_close`，读取累计量并释放单流记录。
2. 看 [flowsketch_stats.h](src/flowsketch_stats.h) 的 `fs_record_t`（一条流）、`fs_stat_t`（一个统计对象）和 `fs_pane_t`（一个窗口内的全部对象）。
3. 看 [fs_pane_account 和 fs_stat_update](src/flowsketch_stats.cpp)。例如平均包长，只需跟踪两向包数、字节数，再到 [fs_write_stat](src/flowsketch_report.cpp) 看合并后怎样相除。
4. 需要了解归窗时，再看 [fs_window_apply、fs_drain 和 fs_emit](src/flowsketch_window.cpp)。业务代码使用结构体和普通函数。容器、线程、内存所有权和 DataSketches 保留 C++11 实现，Sapp 接口保持 C 链接。
5. 跟踪一分钟的数据如何到达 Flink，可以从 [fs_wire_t::emit](src/flowsketch_wire.cpp) 读到 [Kafka 发送线程](src/flowsketch_kafka.cpp)，再看 [MetricsJob](../flink/src/main/java/flowsketch/metrics/MetricsJob.java) 和 [WindowTotals](../flink/src/main/java/flowsketch/metrics/WindowTotals.java)。每个节点先发数据分片 Part，再用 Seal 声明分片数。正常空分钟也会发一条分片数为零的 Seal。

## 工程入口

| 路径 | 作用 |
|---|---|
| [bin/conflist.inf](bin/conflist.inf) | 隔离回放加载 app_proto_identify 平台插件、HTTP、SSL、QUIC 协议插件和 FlowSketch 业务插件 |
| [bin/flowsketch.inf](bin/flowsketch.inf) | 声明 so、启停函数、TCP_ALL、UDP、HTTP Host 和两种 ClientHello 入口 |
| [bin/flowsketch.conf](bin/flowsketch.conf) | MESA 分段主配置，控制时钟、窗口、输出、版本和系统指标 |
| [bin/policies.json](bin/policies.json) | 每条策略的指标，以及 IPv4 地址、端口过滤条件和策略编号的对应关系 |
| [src/flowsketch.h](src/flowsketch.h) | 可以被 C99 包含的七个入口声明。C++ 编译时使用 C 链接 |
| [src/flowsketch.cpp](src/flowsketch.cpp) | 管理 Sapp 生命周期和流私有状态，读取时间、地址与双向累计值 |
| [src/flowsketch_http.cpp](src/flowsketch_http.cpp) | 按 HTTP 起始行在重组载荷中的位置结算请求和响应字节 |
| [src/flowsketch_sni.cpp](src/flowsketch_sni.cpp) | 从 SSL 和 QUIC 的 ClientHello 读取 SNI，规范化后用 Sapp bridge 保存到 CLOSE |
| [src/flowsketch_config.cpp](src/flowsketch_config.cpp) | 初始化时加载配置，检查策略编号、指标、结果容量，建立规则到策略槽位的映射 |
| [src/flowsketch_maat.cpp](src/flowsketch_maat.cpp) | 独立 MAAT 实例，每次扫描后清理中间状态 |
| [src/flowsketch_stats.cpp](src/flowsketch_stats.cpp) | 系统及策略分发、计数、直方图、去重和状态合并 |
| [src/flowsketch_sketch.cpp](src/flowsketch_sketch.cpp) | 加权 Frequent Items 排名和 HLL 估值 |
| [src/flowsketch_report.cpp](src/flowsketch_report.cpp) | 按策略选择结果字段，计算派生指标并生成 JSONL |
| [src/flowsketch_window.cpp](src/flowsketch_window.cpp) | 两种时钟、窗口移交、后台合并、封窗和退出排空 |
| [src/flowsketch_wire.cpp](src/flowsketch_wire.cpp) | 将聚合状态编码为 V1 帧，按大小拆分 Part，生成 Seal 和本地 WAL |
| [src/flowsketch_kafka.cpp](src/flowsketch_kafka.cpp) | 异步投递、等待确认、失败重试和重启补发 |
| [wire/](wire/README.md) | [消息定义](wire/flowsketch_v1.proto)、[状态表](wire/states.tsv)、隔离回放和互通验证工具 |
| [tests](tests) | 多线程聚合单测、抓包生成、Sapp 输出核对 |

## 构建和注册

仅在 `10.26.22.70` 的 `yzy_flowsketch` 容器内编译、测试和回放。构建需要 C++11、CMake、Python、MESA SDK（含 MAAT、cJSON 和 librdkafka）。回放需要 Sapp 运行基线以及网络和 IPC 隔离权限。当前镜像的 GCC 为 4.8.5。没有 `ctest` 时，[工作区脚本](scripts/workspace.sh)直接执行同一组 5 项测试。

在 Windows 的 `flowsketch_cpp/` 下使用 Python 3 和 Paramiko。先在用户的 SSH `known_hosts` 中核对 JumpServer 主机密钥。下列命令默认交互读取口令，也可传入 `--key` 指定现有 SSH 私钥，或由调用进程提供 `FLOWSKETCH_JUMP_PASSWORD`。不要把凭据放入仓库、命令行或日志。

```powershell
python -B sync.py inspect
python -B sync.py smoke
```

`inspect` 只读核验 SSH 服务端、容器、挂载、网络模式、工作目录与 overlayfs。`sync` 在核验后按需创建 `/home/yzy/flowsketch`，将内存中打包的源码通过 SSH 会话直接传入容器工作区，校验 SHA-256 后持锁安装。

- 当前镜像没有历史抓包。用 `smoke` 同步、构建并运行 5 项测试，再在隔离副本中生成 [TLS、QUIC 和 DNS 样本](tests/smoke.py)与 [HTTP 样本](tests/http_smoke.py)，对照单、双线程结果，逐个检查 L7 协议 ID 的字节数和包数、SNI 命中数、流数及报表。结果在 `sapp_run/log/smoke-1/` 和 `smoke-2/`。全程关闭 Kafka。
- `python -B sync.py test` 保留完整回归，需要 GDB 和只读基线里的 `wiki-zh.pcap`、`dns.pcap`、`http.pcap`、`pcap/http_base_ipv6.pcap`、`merged_all.pcap`。它还会运行平台时钟、wire 构建、模拟发送和输出开关测试。缺少样本时会明确报错。

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| `FLOWSKETCH_ROOT` | `/home/yzy/flowsketch` | 容器内的源码目录，需使用物理绝对路径 |
| `FLOWSKETCH_CONTAINER_HOST` | `yzy_flowsketch` | 预期的容器主机名，脚本会核对当前主机名 |
| `FLOWSKETCH_TOOLCHAIN_BIN` | `/opt/rh/devtoolset-11/root/usr/bin` | 编译器目录，不存在时使用系统 `PATH` |
| `FLOWSKETCH_SAPP_BASE` | `/home/mesasoft/sapp_run` | 独立的只读 Sapp 基线，不能与工作区互相包含 |

在容器中使用以下命令构建和回放。脚本检查 Docker 和 overlayfs 环境，再用 CMake 安装到独立目录。直发联调步骤见 [wire/README.md](wire/README.md)。

```bash
cd "${FLOWSKETCH_ROOT:-/home/yzy/flowsketch}"
bash scripts/replay.sh --smoke
```

- [默认配置](bin/flowsketch.conf) 开启统计和封窗 JSONL（`output_to_log=1`），关闭 Kafka 和 WAL（`send_kafka_flag=0`、`wal_enabled=0`）。单开 Kafka 使用内存队列，重启后无法补发。两者都开时，整批确认后才删除 WAL。单开 WAL 时只导出文件。启用 Kafka 或 WAL 都需要提供 `FLOWSKETCH_WIRE_OBS` 和 `FLOWSKETCH_WIRE_NODE`。
- 开启发送时，在运行目录的 `flowsketch_conf/flowsketch.conf` 的 `[KAFKA]` 段填写 `kafka_brokers`（多个 `host:port` 用英文逗号分隔）和 `kafka_topic`（Part 与 Seal 共用）。启动时读取并记录到 `log/flowsketch.log`，与 Flink 的 `--brokers`、`--topic` 对齐。回放仅允许 `10.26.22.71:9092` 和 `flowmind.metrics.test.v1`。旧单文件 JSON 同时缺省两个字段时沿用该测试目标。WAL 按观测和节点恢复，换目标前应先确认旧批次已发完。
- 安装、回放和手工调试都用 `.flowsketch.lock` 互斥。不要删除锁文件。每轮回放前将上轮的构建日志、`log/` 和运行摘要移入 `history/<UTC时间>.<随机后缀>/`，保留源码和构建路径。历史记录不自动清理。
- 调试脚本会在网络和 IPC 隔离的副本中启动 GDB，优先使用 `wiki-zh.pcap`，缺少该文件时使用 `smoke.pcap`。

```bash
cd "${FLOWSKETCH_ROOT:-/home/yzy/flowsketch}"
bash scripts/debug.sh
```

```gdb
break FLOWSKETCH_TCP_ENTRY
run
```

在 GDB 中也可以显式执行 `r -r smoke.pcap`。调试会写副本的顶层日志，回归对账请看按样本保存的目录。

在实验根目录内，CMake 把共享库和插件描述安装到 `sapp_run/plug/business/flowsketch/`。[回放脚本](scripts/workspace.sh) 将基线的 `plug/protocol/http/`、`plug/protocol/ssl/`、`plug/protocol/quic/` 和项目[加载清单](bin/conflist.inf) 复制到隔离副本，`etc/sapp.toml` 的 `cfg_file_plug_list` 指向副本的 `plug/conflist.inf`。协议配置来自 `conf/http/`、`conf/ssl/` 和 `conf/quic/`。原运行目录只读，回放使用隔离网络、IPC 和单独日志目录。

### 同一条 TCP 流上的多个 HTTP Host

使用 `callback_mode=0` 订阅 `HTTP_HOST,HTTP_REQ_LINE,HTTP_RES_LINE,HTTP_STATE`。Host 只接受每个请求的第一个有效值。流级 `FLOWSKETCH_HTTP` bridge 中的表以规范化域名为键，值为请求次数和已结算字节数。Sapp 为每个 HTTP 会话保留的 `pme` 指向对应表项，流水线响应也能找到同一 Host。表中每个不同域名只分配一次，另有两个方向各一个待结算的起点。若响应状态行独占一个块，会临时复制最多 256 B 供下一块核对。插件不保存正文或事务历史。TCP_ALL CLOSE 结算最后一段，将表移入 `fs_record_t::hosts`。

[合成测试](tests/http_smoke.py)的 `http-aba.pcap` 依次请求 A、B、A。客户端和服务端原始字节分别为 446、454，重组载荷分别为 176、238。三组请求和响应分别为 106 + 39、35 + 160、35 + 39 B。因此 A 有 2 次请求、219 B，B 有 1 次请求、195 B，总流量仍为 900 B。

`http-mixed.pcap` 验证跨包 Host、重复字段、缺失字段、无效值、CONNECT 和多个连接。系统行 6 流、38 包、3,975 B。7 个有效请求共 1,658 B，缺失或无有效 Host 的载荷共 265 B。请求榜第一名为 `a.example`（3 次），字节榜第一名为 `b.example`（1,173 B）。[消息边界回归](tests/http_boundaries.py)在分包前计算基准，覆盖分块编码、跨包起始行、流水线、100 Continue、HEAD、重传和提前关闭。隔离回放临时增大 `top_n`，逐个核对所有 Host 以及单、双线程输出。

`FS http worker=` 中 `entries` 为全部回调次数，`valid` 为有效请求数，`closes` 和 `multi` 为带有效 Host 和带多个不同 Host 的结束流。启用流量榜时，`assigned_bytes` 与 `unassigned_bytes` 分别表示进入 HTTP bridge 的重组载荷中能归属和未归属的字节，`missed_boundaries` 统计无法确定的边界。上述诊断按线程输出，未收到 HTTP 回调的流不在其中。批量模式、加密请求头、HTTP/2 和 HTTP/3 不在这条采集路径范围内。

### 在 CLOSE 读取 L7 协议

[回放准备脚本](scripts/workspace.sh)把基线的 `plug/platform/app_proto_identify/` 和 `tsgconf/tsg_l7_protocol.conf` 放入隔离副本。平台插件先注册 `L7_PROTOCOL_LABEL` 并负责识别。FlowSketch 在系统或任一策略启用 `l7_protocol_bytes` 或 `l7_protocol_packets` 时调用 `project_customer_register` 查找该标签。若找不到，插件初始化失败，避免将整个窗口误计为未识别。关闭所有 L7 指标后不再依赖该标签。

[采集入口](src/flowsketch.cpp)在 TCP_ALL、UDP 最终 CLOSE 时调用 `project_req_get_struct`，按[标签结构](src/flowsketch_l7.h)复制 `protocol_id[0]`。多标签只取第一个，单条流缺少标签、ID 数量为零或第一个 ID 为零时，字节和包数归入 0 组。生产插件返回的其他编号原样保留。FlowSketch 不读取 `TF_prot_code.conf`，也不把原始协议 ID 当成应用 ID。

例如隔离回放中，日志的 `FS L7 project=L7_PROTOCOL_LABEL id=6` 表示标签句柄为 6。首个合成样本的系统行有 1,608 B、6 包。策略 1001 仅命中 ID 68 和 2521，共 1,537 B、5 包。策略 1002 和 1003 未启用这两项，省略对应字段。系统行的两个分组如下。

```json
{
  "l7_protocol_bytes": {"32": 71, "68": 295, "2521": 1242},
  "l7_protocol_packets": {"32": 1, "68": 4, "2521": 1}
}
```

`FS l7 worker=` 里的 `nonzero` 和 `zero` 记录取得非零编号和零编号的流数。包数直接取 Sapp 在 CLOSE 时提供的双向累计包数，单条流多个协议标签只贡献一次。

### 从 ClientHello 到 CLOSE

新镜像的 `conf/quic/main.conf` 默认写有 `QUIC_PORT_LIST=0-65535;`。同一条 UDP/443 测试流在该设置下没有取得 SNI，显式指定 `443;` 后取得。回放脚本只在项目副本中替换这条默认值，测试范围限于 UDP/443。原始配置保持不变。副本还为 FlowSketch 增加了单独的日志规则，以保留 INFO 和调试记录。

1. 初始化时创建专用的 `FLOWSKETCH_SNI` bridge 并注册释放回调。Sapp 对同名 bridge 复用 ID，只允许一个释放回调。若名称已被占用，FlowSketch 会报告初始化失败。
2. `FLOWSKETCH_SSL_ENTRY` 从 `ssl_stream::stClientHello->server_name` 读取 TLS SNI，`FLOWSKETCH_QUIC_ENTRY` 从 `quic_info::client_hello->sni` 读取 QUIC SNI。每条流只保存首个有效值。ASCII 名称转小写并去掉一个末尾根点，国际化域名需已采用 A-label。空名、非法标签、过长名称和 IP 字面量跳过。遇到重复 ClientHello 时保留原值。
3. TCP_ALL 和 UDP 在最终 CLOSE 时通过同一 ID 取值，复制到 `fs_record_t::sni`。例如 `WWW.Example.TEST.` 得到 `www.example.test`。未取得 SNI 时该字段为空，流量照常统计。四元组复用时旧记录带着自己的副本等待归窗。写入失败由插件释放，成功后由 Sapp 在销毁流时调用释放回调。

在 `log/flowsketch.log` 查 `FS sni worker=`。每个工作线程的 `tls_close` 和 `quic_close` 分别统计关闭时带有效 SNI 的 TCP 和 UDP 流数，`store_errors` 统计内存分配或写入 bridge 失败的次数。启用排名后，本地 JSONL 和 V1 的候选表会包含规范化域名。只需要去重数时，可在系统和策略中关闭排名。

`python -B sync.py smoke` 会对两个合成样本核对系统和策略结果。首个样本单、双线程输出相同，`example.com` 为 1,242 B，`flowsketch.example` 为 295 B。第二个样本让 TLS 的 `EXAMPLE.COM.` 与 QUIC 的 `example.com` 分别由两个线程处理，期望去重为 1，榜首为 1,531 B。71 B 的 DNS 流计入原始协议 ID 32，不参与 SNI 统计。第二次回放仅在隔离副本临时开启 WAL，校验 `sapp_run/log/shared-sni/` 下的 Part、Seal 和报表，随后恢复配置。样本只覆盖部分分钟，`window_flags=64`。

## 修改配置

CMake 将主配置、策略文件和 MAAT 表定义一起安装到副本的 `flowsketch_conf/`。插件启动时由 [fs_config_read](src/flowsketch_config.cpp) 读取，配置在下一次初始化时生效。

| 想改什么 | 修改位置 |
|---|---|
| 回放或在线统计 | `[MODE]` 的 `run_mode` 取 0 或 1。脚本显式设置的 `FLOWSKETCH_CLOCK` 优先 |
| 窗口宽度和线程缓存 | `[WINDOW]` 的 `window_s`、`max_windows` |
| 本地报表、Kafka、WAL | `[KAFKA]` 的三个独立开关，默认依次为 1、0、0 |
| 配置版本和排名容量 | `[METRICS]` 的 `revision`、`lg_max_map_size`。使用 V1 输出时窗口固定为 60 秒，IP 排名容量参数固定为 12，SNI 和 HTTP 各固定为 10 |
| 精确对照 | `[METRICS]` 的 `enable_accuracy` 默认为 0。实验时改为 1，重启 Sapp 生效，详见[误差对照](#全部-32-项指标的误差对照) |
| 系统行输出项 | `[SYSTEM]` 模板有 30 个 `enable_*` 键，用 0 关闭单项，至少开启一项。旧配置缺少 L7、Host 或 SNI 开关时按关闭处理。排名开启时要填 `top_n` |
| 策略行输出项和匹配条件 | 在 [policies.json](bin/policies.json) 中编辑 `policies` 和 `filters`。策略的指标名不带 `enable_` 前缀 |

例如将 `[SYSTEM]` 下的 `enable_avg_bps` 改为 0，只关闭本地系统行的比特率，策略 1002 的 `avg_bps` 仍由它自己的 `metrics` 决定。Flink 会根据收到的基础计数计算派生项。修改统计口径时同步更新各节点的版本号。

修改过滤条件后，回放脚本通过 [compile_plan.py](scripts/compile_plan.py) 从 `policies.json` 重新生成 `rules.json`。每个 filter 可指定 IPv4 源和目的 CIDR、源和目的端口闭区间，也可同时引用多个策略。MAAT 方向为 `double`，当前最多支持 7 条编译规则。旧版 `flowsketch.conf` 如果以 `{` 开头，插件和脚本仍从这一份 JSON 读取系统、策略及条件，不再加载独立的策略文件。

## 统计口径

- `totals` 返回结束流数、包数及 Sapp 的 raw 字节。方向按 C2S、S2C 区分。首末包时间差按微秒累计。平均包长用合计字节除以合计包数，分母为零输出 null。
- 按最终 CLOSE 归入 UTC 对齐的 `window_s` 窗口。回放优先取触发包时间，明确由 DUMPFILE 关闭的流统一归入所有线程见过的最后一个 TCP/UDP 包所在窗。无包的 TCP SYN_REUSE 等同线程下一条同四元组首包确认时间。其他无触发时间的关闭用线程已见包的最大时间估算，标记 256。无法估算时记错并跳过，不能凭空包推断 EOF。
- 默认 `FLOWSKETCH_CLOCK=replay`。每线程待移交窗口数限制为 `max(2, min(4, max_windows))`，后台等待各线程越过窗口边界后合并。回放进度相差过大时，队首以外的旧窗通常写入临时文件。同时关闭本地报表和 WAL 时改用每线程最多 64 MiB 的内存缓存。退出时合并剩余窗口。
- `FLOWSKETCH_CLOCK=platform` 在 CLOSE 读取 SDK 时间，后台定时推进空闲槽，留 1 秒宽限。每线程最多 3 个待移交窗口。结果放在独立的 `log/session.XXXXXX/`。常规回放结束后可在已核验容器的工程根目录运行 `bash scripts/clock_replay.sh 1`，用隔离文件输入测试平台时钟。
- `complete` 表示行内统计有效性，`window_flags` 与本地封窗和 V1 Seal 一致。标记 64 和 256 增加不完整窗口数，单独出现时不会令整批 `valid=0`。另查日志中的 `reason_missing`、`estimated_worker`、`time_missing`、`dumpfile`，分别表示原因查询缺失、估算归窗、时间不可用、文件结束暂存次数。
- 源、目的 IP 去重分别为 IPv4 和 IPv6 维护 Apache DataSketches HLL_4（lgK=12），跨线程先 Union，再合计两个地址族的估值。端口去重使用 65536 位位图。
- TopN 使用 Frequent Items，Host 请求榜按次数加权，流量榜按字节加权，先合并全部草图，再按估值排序，返回候选上下界、最大误差和边界确定性。IP TopN 在内存中使用地址族和网络序地址字节。每条流入账时，源、目的键及其哈希分别按需计算一次，系统和命中策略复用，候选表仍各自更新。报表、回放暂存和 V1 的 `FI_UTF8` 状态沿用小写十六进制键，如 `4:c0a86bd4`。SNI 和 HTTP Host 使用独立的字符串键候选表。
- [Apache 官方发布页](https://datasketches.apache.org/docs/Community/Downloads.html) 的 [5.3.1 源码包](https://downloads.apache.org/datasketches/cpp/5.3.1/apache-datasketches-cpp-5.3.1-src.zip) 是本项目 [DataSketches 头文件](third_party/datasketches) 的来源。同步直接使用仓库内的文件，包括 common、fi、hll 的所需头文件目录及 LICENSE、NOTICE。构建使用 C++11，不需要修改 Sapp 或安装 DataSketches 动态库。

### 指标配置

系统启用全部 30 个可选项。`totals` 含 3 项，`directions` 含 4 项，其余 28 个开关分别对应一项。策略共用同一份指标注册表，可选择子集，未选中的字段不会输出。使用 Kafka 前先升级 Flink 的状态表和合并逻辑，再对齐各采集节点的配置版本。

| 配置项 | 口径 |
|---|---|
| `avg_bps`、`avg_pps` | 已结束流的原始位数或包数除以 `window_s`。`rate_status=observed_window` 表示可计算，`partial_window` 表示窗口不完整，`invalid` 表示统计对象无效。后两种情况下均值和速率均为 null |
| `network_protocol_bytes`、`network_protocol_packets` | 键为 `(IP 版本 << 8) + 传输协议号` 的十进制字符串，1030、1041、1542、1553 依次表示 IPv4 TCP、IPv4 UDP、IPv6 TCP、IPv6 UDP。仅输出非空组 |
| `l7_protocol_bytes` | 以首个原始 L7 协议 ID 的十进制字符串为键，按整条流的双向字节数精确累加。V1 状态 11，启用但没有字节时输出 `{}` |
| `l7_protocol_packets` | 同一 L7 协议 ID 累加 `c2s_packets + s2c_packets`。V1 状态 12，启用但没有包时输出 `{}`。两个 L7 开关可分别配置 |
| `distinct_src_ip_v4`、`distinct_src_ip_v6`、`distinct_dst_ip_v4`、`distinct_dst_ip_v6` | 复用合计项的四个 HLL，分别输出估值 |
| `distinct_domain_tls` | TLS 和 QUIC 共用一个 HLL_4（lgK=12），同域名跨协议去重，V1 状态 35 |
| `distinct_domain_http` | 按每条 TCP 流出现的全部有效 Host 去重，V1 状态 34 |
| `top_host_bytes` | 按重组 HTTP 消息字节排名，标注 `http_message_bytes`。Frequent Items（lg=10），V1 状态 25 |
| `top_host_requests` | 按有效请求次数独立排名，重复请求分别计数，每个请求最多计一次。Frequent Items（lg=10），V1 状态 24 |
| `top_sni_bytes` | 按首个有效 SNI 累加整条流的双向字节数。Frequent Items（lg=10）在合并后取前 N，V1 状态 23 |
| `duration_hist`、`bytes_per_flow_hist`、`packets_per_flow_hist` | H1 直方图单位依次为 ms、B、包。合并 65 个桶之后计算 P50、P90、P95、P99 的整数闭区间。空样本的分位数为 null |

当前配置的 1001 同时核对重叠规则、网络协议包数、L7 协议字节和包数分布、源 IPv4 去重、字节分布、SNI 与 HTTP Host 去重、各自的流量第一名和 Host 请求次数第一名。1002 与系统核对速率和时长分布，1003 验证未命中时的空分布。每流时长向下取整到毫秒后入桶，原 `duration_us` 累计值保留微秒精度。

### 全部 35 项指标的误差对照

日常统计和精度实验使用同一个 `flowsketch.so`。在容器 `yzy_flowsketch` 的 `/home/yzy/flowsketch/sapp_run/flowsketch_conf/flowsketch.conf` 修改已有的 `[METRICS]` 段。`enable_accuracy = 0` 或缺省时不建精确表，也不写对照文件。改为 `1` 后重启 Sapp，启动日志会显示 `FS enable_accuracy=1 reference=...`。实验结束后将该项改回 `0`，下次启动恢复日常统计。

精确对照只支持本地输出。保留 `output_to_log = 1`、`send_kafka_flag = 0` 和 `wal_enabled = 0`，其他组合会在初始化时报告配置冲突。此开关不改变时钟。实时采集用 `run_mode = 1`，也可在现有 GDB 会话中执行 `set environment FLOWSKETCH_CLOCK platform` 再 `run`。至少等一个完整的 60 秒窗口封窗。

每个有数据的窗口封窗时，插件在普通报表旁写入 `flowsketch.jsonl.reference.jsonl`，两份文件按 `start_ms` 和 `id` 对齐。在线目录是 `sapp_run/log/session.XXXXXX/`，回放时默认写到 `sapp_run/log/`。查看本次运行日志中的路径，将下方的 `session.XXXXXX` 替换为对应目录。汇总脚本的参数是普通报表。

```bash
cd /home/yzy/flowsketch
report=sapp_run/log/session.XXXXXX/flowsketch.jsonl
python -B tests/check_flow_accuracy.py "$report"
python -B tests/check_sni_accuracy.py "$report"
```

[精确表](src/flowsketch_reference.h)按同一批入窗的 CLOSE、策略和规范化 SNI 逐域名累计双向字节。Host 分别校验消息字节 `exact_bytes` 和有效请求数 `exact_requests`。[其他字段的精确统计](src/flow_reference.h)独立累加方向和协议计数，逐 IP 保存字节数，用集合统计端口，并将每流时长、字节和包数排序。封窗后释放该窗口的表。内存开销随未封窗的流数和不同键的数量增长，回放线程进度不齐时，待合并窗口的精确表也会留在内存中。对照文件只包含数值和排名，普通报表仍有排名键。

全量脚本按 revision 8 核对 35 项系统输出和各策略启用的字段，也兼容 revision 3 至 7。L7 逐个 ID 比较字节数和包数，再将两列分别求和，与该行总字节数和总包数对账。总量、方向、协议分布、端口数、累计微秒要求精确一致。均值和速率按精确计数重新计算，并检查浮点误差。3 组直方图各比较 65 个桶，另外用排序后的第 `ceil(N × p)` 项核对 P50、P90、P95、P99 区间。时长按毫秒向下取整。区间覆盖正确仍可能存在较大宽度。去重误差的分母为零时单独核对空集。

[全量对照](tests/check_flow_accuracy.py)和 [SNI 专项对照](tests/check_sni_accuracy.py)都排除首尾不完整窗，按非空窗口计算去重数的平均绝对相对误差。榜单按权重降序、同权重按键的字典序，分别核对入榜、名次、误差区间和返回项的权重误差。请求榜的单位是次，流量榜的单位是字节。WAPE 为返回项绝对误差之和除以这些项精确权重之和。采集丢包、流重建、策略匹配和协议解析位于两条统计路径的共同上游，需另做验证。

#### 独立的离线样本工具

在 `yzy_flowsketch` 容器内的项目根目录执行。先按上文完成构建配置。下列命令只生成合成统计，不读取网卡或历史抓包。

```bash
source scripts/workspace.sh
cmake --build build --target sni_accuracy -j2
work=$(mktemp -d "$SRC/tmp/sni-accuracy.XXXXXXXX")
(
    cd "$work"
    "$SRC/build/tests/sni_accuracy"
    for f in synthetic-*.jsonl; do
        [[ "$f" == *.reference.jsonl ]] && continue
        echo "$f"
        python -B "$SRC/tests/check_flow_accuracy.py" "$f"
    done
)
```

[合成测试](tests/sni_accuracy.cpp)分别生成 200、1,000、5,000 和 10,000 个不同域名，每档 10 个独立窗口。每个域名匹配一对不同的源、目的 IP，IPv4 和 IPv6 各占一半。模拟两个工作线程，各自按不同的随机顺序处理一次每个域名，每个线程给第 i 名贡献 `floor(10000000 / i)` 字节。另用相同的 5,000 个域名和相同的顺序，每个线程给第 i 名贡献 `10001 - i` 字节，观察流量接近时的排名误差。

## 验收和限制

回放副本的运行目录为 `$FLOWSKETCH_ROOT/sapp_run/`。在这个目录内，`plug/conflist.inf` 的业务段包含以下一行，`.so` 与 `.inf` 在同一目录。

```ini
[business]
./plug/business/flowsketch/flowsketch.inf
```

| 文件 | 内容 |
|---|---|
| `../build.log`、`exports.txt` | CMake 构建安装与七个 C 导出符号 |
| `log/gdb/session.log` | 以 wiki-zh.pcap 回放，核对 TCP 入口断点、源码行号与退出状态 |
| `log/plugin.log` | Sapp 加载的库路径、初始化及回调注册结果 |
| `log/__log_flowsketch_log.YYYY-MM-DD` | 本版 Sapp 写出的 MESA 原始运行日志。FlowSketch 与 MAAT 共用文件，通过模块名区分。常规回放结束后原文件移入 `log/<样本名>/` |
| `log/flowsketch.log` | 回放脚本从原始日志提取的 `flowsketch` 模块记录，含计划版本、线程数、各线程 TCP/UDP CLOSE 数、缺失 project、扫描错误、命中总数和最终状态 |
| `log/flowsketch.jsonl` | 后台输出的窗口统计，每行一个窗口的系统或单策略结果。系统 ID 为 0 |
| `log/flowsketch.seals.jsonl` | 数据窗、空窗、缺失窗和缺口记录。比较连续空窗时按起点和 count 还原覆盖范围 |
| `run.log` | 本次 Sapp 标准输出与错误输出 |
| `log/<样本名>/` | 每轮保存 `conflist.inf`、`sapp.toml`、`plugin.log`、`sysinfo.log`、`flowsketch.log`、`run.log`、`flowsketch.jsonl` 和 `flowsketch.seals.jsonl`。集成样本另存 `coverage.log`。顶层文件保留最后一轮 |

### 运行日志怎么看

[FLOWSKETCH_INIT](src/flowsketch.cpp) 在加载计划前调用 `MESA_create_runtime_log_handle("./log/flowsketch.log", level)`。日志级别、时间格式和按日文件由 MESA 处理。正常启动和退出用 `RLOG_LV_INFO`，初始化失败、汇总异常和无效批次用 `RLOG_LV_FATAL`。启用 `FLOWSKETCH_PROBE_TCP=1` 时句柄级别降至 `RLOG_LV_DEBUG`，可查看 TCP 探针及回调参数错误。正常报文不逐包写日志。

在 `$FLOWSKETCH_ROOT/sapp_run` 中，手工调试时查原始文件，回放后按样本查提取结果。

```sh
grep -h ', flowsketch, ' log/__log_flowsketch_log.*
cat log/pair-2/flowsketch.log
grep 'FS probe' log/tcp-repeat/flowsketch.log
grep 'FS sni worker=' log/sni/flowsketch.log
```

[回放脚本](scripts/workspace.sh) 在进程退出后才提取模块记录。手工运行 Sapp 时，顶层 `log/flowsketch.log` 可能仍是上次回放的快照。只有创建日志句柄失败时，插件直接向标准错误输出原因。统计数据与封窗记录单独写 JSONL。

**判断插件是否成功运行**　先在 `plugin.log` 核对 FlowSketch 的初始化和注册，再在本次 MESA 日志中查 `FS ready` 和 `FS windows=... valid=1`。隔离副本中传入无效的 `FLOWSKETCH_CLOCK` 时，插件记录了 `FATAL` 和 `FS initialization failed`，Sapp 进程仍返回 0。排查启动失败时要看原始日志，不能只看进程退出码。

### 样本与对账

[sni_test](tests/sni_test.cpp) 用模拟 bridge 检查首值、长度边界、重复回调、写入失败和释放后的记录。隔离回放在 `pair.pcap` 上追加一个 [RFC 9001 附录 A.2 的 QUIC Client Initial](https://www.rfc-editor.org/rfc/rfc9001.html#section-a.2)，生成 `sni.pcap`。单线程回放共 3 流、687 包、615,097 字节，日志为 `FS sni worker=0 tls_close=1 quic_close=1 store_errors=0`。在 `fs_on_close` 读取 bridge 后检查 `record.sni`，TLS 为 `zh.wikipedia.org`，QUIC 为 `example.com`，普通 DNS 为空串。

基准样本 `pair-1` 和 `pair-2` 使用 wiki-zh 与 dns，预期 2 流、686 包、613855 字节。修改测试策略时同步调整 [验收断言](tests/check.py)。另用 `http`、`http_base_ipv6` 和 `mixed` 验证多插件共存。容器自带的 libpcap 不接受多个接口抓取长度不同的 pcapng，[转换脚本](tests/mixed.py) 在隔离目录生成经典 pcap，保留帧、原始长度和微秒时间。对账覆盖以太网及 VLAN 上 IPv4/IPv6 直接承载的 TCP 和 UDP，不解析 IPv6 扩展头。

[长回放对账](tests/check_long.py)按下一条 SYN 和文件末包时间从抓包推导每流归窗。历史回放的两个三小时样本均覆盖 181 个时间窗，其中 178 个数据窗、3 个空窗。新版 [check.py](tests/check.py) 会核对系统全部 35 项和三个策略的字段集合，当前镜像缺少该组历史抓包。

### 覆盖率怎么判断

`log/flowsketch.log` 的 `valid=1` 表示插件完成了本次聚合与写文件。判断抓包覆盖率时还要看该样本的 `coverage.log`，依次对比抓包数、Sapp 传输层识别数、Sapp 建流后的包数和 FlowSketch 的包数。回放脚本分别核对插件是否与建流结果一致、上游差异是否与样本基线一致，保留已知差异。原始帧字节取自 pcap，Sapp 的 `Sapp_Drop` 字节列不能替代原始帧长。

| 样本 | syn_mandatory | 抓包 | TCP/UDP 识别 | 进入流统计 | FlowSketch | FlowSketch 字节 / 抓包字节 |
|---|---:|---:|---:|---:|---:|---:|
| http | 1 | 43 | 43 | 36 | 36 | 20,972 / 25,091 |
| http-relaxed | 0 | 43 | 43 | 43 | 43 | 25,091 / 25,091 |
| http_base_ipv6 | 1 | 13 | 13 | 13 | 13 | 4,391 / 4,391 |
| mixed | 1 | 936 | 911 | 911 | 911 | 433,194 / 434,844 |
| mixed-relaxed | 0 | 936 | 911 | 911 | 911 | 433,194 / 434,844 |

HTTP 样本有一条 7 包、4,119 字节的连接缺少 SYN。默认配置识别到 TCP，未为它建流。放宽建流条件后可计入。混合样本两轮都有 25 包进入 Sapp_Drop 的 IPv4 项，原因未进一步定位。`mixed-single` 以默认建流配置和单工作线程重放混合样本，与双线程 `mixed` 的分窗输出逐字节对比。实验只在副本中临时改动 `syn_mandatory`，然后恢复默认值。不要直接从这两份样本推断线上覆盖率。

### TCP 质量诊断

回放脚本为 `wiki-zh`、`tcp-repeat` 和 `tcp-swap` 单独启用 `FLOWSKETCH_PROBE_TCP=1`，在各自的 `log/<样本名>/flowsketch.log` 查 `FS probe`。三个样本的重传、乱序、重排标志计数均为 0、2、0。现阶段无法凭这些标志区分对照样本。TCP 质量诊断未进入指标注册表，RTT 尚缺有效样本来源。

本版支持本地定时切窗、空窗记录和 Kafka 直发。C++ 与 Flink 互通结果见[联调记录](../flink/README.md)。配置热更新和超量规则回退尚未接入。
