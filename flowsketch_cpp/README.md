# FlowSketch 单节点统计插件

当前配置为 **revision 2**。23 个开关控制 28 个业务输出，字段、存储和合并方式见[设计文档附录](../docs/FlowSketch_设计文档.md#附录-指标字段与合并公式)。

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
| [bin/conflist.inf](bin/conflist.inf) | 隔离回放的完整加载清单，FlowSketch 注册到 `[business]` |
| [bin/flowsketch.inf](bin/flowsketch.inf) | 声明 so、启停函数、TCP_ALL 与 UDP 入口 |
| [bin/flowsketch.conf](bin/flowsketch.conf) | MESA 分段主配置，控制时钟、窗口、输出、版本和系统指标 |
| [bin/policies.json](bin/policies.json) | 每条策略的指标，以及 IPv4 地址、端口过滤条件和策略编号的对应关系 |
| [src/flowsketch.h](src/flowsketch.h) | 可以被 C99 包含的四个入口声明。C++ 编译时使用 C 链接 |
| [src/flowsketch.cpp](src/flowsketch.cpp) | 管理 Sapp 生命周期和流私有状态，读取时间、地址与双向累计值 |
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

仅在 `10.26.22.70` 的 `yzy_tf_filter` 容器内编译、测试和回放。构建需要 C++11、CMake、Python、MESA SDK（含 MAAT、cJSON 和 librdkafka）。集成回放另外需要 Sapp 运行基线、配套抓包、GDB 以及网络和 IPC 隔离权限。仓库不包含 Sapp、SDK 或抓包。

在 Windows 的 `flowsketch_cpp/` 下使用 Python 3 和 Paramiko。先在用户的 SSH `known_hosts` 中核对 JumpServer 主机密钥。下列命令默认交互读取口令，也可传入 `--key` 指定现有 SSH 私钥，或由调用进程提供 `FLOWSKETCH_JUMP_PASSWORD`。不要把凭据放入仓库、命令行或日志。

```powershell
python -B sync.py inspect
python -B sync.py test
```

`inspect` 只读核验 SSH 服务端、容器、挂载、网络模式、工作目录与 overlayfs。`sync` 核验后在内存中打包的源码通过 SSH 会话直接传入容器工作区，校验 SHA-256 后持锁安装，包括 `wire/` 和已解压的 DataSketches。`test` 执行同样的同步，再依次做完整回放、1 秒平台时钟回放、wire 构建、mock 发送和输出开关测试，不执行共享 Kafka 发送。单独使用 `pack` 可在本地生成已忽略的 `flowsketch.zip`，不会覆盖已有文件。

| 环境变量 | 默认值 | 用途 |
|---|---|---|
| `FLOWSKETCH_ROOT` | `/home/yzy/flowsketch` | 容器内的源码目录，需使用物理绝对路径 |
| `FLOWSKETCH_CONTAINER_HOST` | `yzy_tf_filter` | 预期的容器主机名，脚本会核对当前主机名 |
| `FLOWSKETCH_TOOLCHAIN_BIN` | `/opt/rh/devtoolset-11/root/usr/bin` | 编译器目录，不存在时使用系统 `PATH` |
| `FLOWSKETCH_SAPP_BASE` | `/home/mesasoft/sapp_run` | 独立的只读 Sapp 基线，不能与工作区互相包含 |

在容器中使用以下命令构建和回放。脚本检查 Docker 和 overlayfs 环境，再用 CMake 安装到独立目录。直发联调步骤见 [wire/README.md](wire/README.md)。

```bash
cd "${FLOWSKETCH_ROOT:-/home/yzy/flowsketch}"
bash scripts/replay.sh
```

- [默认配置](bin/flowsketch.conf) 开启统计和封窗 JSONL（`output_to_log=1`），关闭 Kafka 和 WAL（`send_kafka_flag=0`、`wal_enabled=0`）。单开 Kafka 使用内存队列，重启后无法补发。两者都开时，整批确认后才删除 WAL。单开 WAL 时只导出文件。启用 Kafka 或 WAL 都需要提供 `FLOWSKETCH_WIRE_OBS` 和 `FLOWSKETCH_WIRE_NODE`。
- 开启发送时，在运行目录的 `flowsketch_conf/flowsketch.conf` 的 `[KAFKA]` 段填写 `kafka_brokers`（多个 `host:port` 用英文逗号分隔）和 `kafka_topic`（Part 与 Seal 共用）。启动时读取并记录到 `log/flowsketch.log`，与 Flink 的 `--brokers`、`--topic` 对齐。回放仅允许 `10.26.22.71:9092` 和 `flowmind.metrics.test.v1`。旧单文件 JSON 同时缺省两个字段时沿用该测试目标。WAL 按观测和节点恢复，换目标前应先确认旧批次已发完。
- 安装、回放和手工调试都用 `.flowsketch.lock` 互斥。不要删除锁文件。每轮回放前将上轮的构建日志、`log/` 和运行摘要移入 `history/<UTC时间>.<随机后缀>/`，保留源码和构建路径。历史记录不自动清理。
- 调试已安装的插件时，脚本会在网络和 IPC 隔离的副本中启动 GDB，预设挂起断点模式及 `-d -r wiki-zh.pcap` 参数。

```bash
cd "${FLOWSKETCH_ROOT:-/home/yzy/flowsketch}"
bash scripts/debug.sh
```

```gdb
break FLOWSKETCH_TCP_ENTRY
run
```

在 GDB 中也可以显式执行 `r -d -r wiki-zh.pcap`。调试会写副本的顶层日志，回归对账请看按样本保存的目录。

在实验根目录内，CMake 把共享库和插件描述安装到 `sapp_run/plug/business/flowsketch/`。回放脚本将 [加载清单](bin/conflist.inf) 复制到这个副本的 `sapp_run/plug/conflist.inf`，由 `etc/sapp.toml` 的 `cfg_file_plug_list` 引用。禁止将这份只有一个插件的清单覆盖到原运行目录。原目录只作为 Sapp、配置和抓包的只读来源。回放使用隔离网络、IPC 和单独日志目录。

## 修改配置

CMake 将主配置、策略文件和 MAAT 表定义一起安装到副本的 `flowsketch_conf/`。插件启动时由 [fs_config_read](src/flowsketch_config.cpp) 读取，配置在下一次初始化时生效。

| 想改什么 | 修改位置 |
|---|---|
| 回放或在线统计 | `[MODE]` 的 `run_mode` 取 0 或 1。脚本显式设置的 `FLOWSKETCH_CLOCK` 优先 |
| 窗口宽度和线程缓存 | `[WINDOW]` 的 `window_s`、`max_windows` |
| 本地报表、Kafka、WAL | `[KAFKA]` 的三个独立开关，默认依次为 1、0、0 |
| 配置版本和排名容量 | `[METRICS]` 的 `revision`、`lg_max_map_size`。使用 V1 输出时窗口固定为 60 秒，容量参数固定为 12 |
| 系统行输出项 | `[SYSTEM]` 中保留全部 23 个 `enable_*` 键，用 0 关闭单项，至少开启一项。排名开启时要填 `top_n` |
| 策略行输出项和匹配条件 | 在 [policies.json](bin/policies.json) 中编辑 `policies` 和 `filters`。策略的指标名不带 `enable_` 前缀 |

例如将 `[SYSTEM]` 下的 `enable_avg_bps` 改为 0，只关闭本地系统行的比特率，策略 1002 的 `avg_bps` 仍由它自己的 `metrics` 决定。Flink 会根据收到的基础计数计算派生项。修改统计口径时同步更新各节点的版本号。

修改过滤条件后，回放脚本通过 [compile_plan.py](scripts/compile_plan.py) 从 `policies.json` 重新生成 `rules.json`。每个 filter 可指定 IPv4 源和目的 CIDR、源和目的端口闭区间，也可同时引用多个策略。MAAT 方向为 `double`，当前最多支持 7 条编译规则。旧版 `flowsketch.conf` 如果以 `{` 开头，插件和脚本仍从这一份 JSON 读取系统、策略及条件，不再加载独立的策略文件。

## 统计口径

- `totals` 返回结束流数、包数及 Sapp 的 raw 字节。方向按 C2S、S2C 区分。首末包时间差按微秒累计。平均包长用合计字节除以合计包数，分母为零输出 null。
- 按最终 CLOSE 归入 UTC 对齐的 `window_s` 窗口。回放优先取触发包时间，明确由 DUMPFILE 关闭的流统一归入所有线程见过的最后一个 TCP/UDP 包所在窗。无包的 TCP SYN_REUSE 等同线程下一条同四元组首包确认时间。其他无触发时间的关闭用线程已见包的最大时间估算，标记 256。无法估算时记错并跳过，不能凭空包推断 EOF。
- 默认 `FLOWSKETCH_CLOCK=replay`。每线程待移交窗口数限制为 `max(2, min(4, max_windows))`，后台等待各线程越过窗口边界后合并。回放进度相差过大时，队首以外的旧窗通常写入临时文件。同时关闭本地报表和 WAL 时改用每线程最多 64 MiB 的内存缓存。退出时合并剩余窗口。
- `FLOWSKETCH_CLOCK=platform` 在 CLOSE 读取 SDK 时间，后台定时推进空闲槽，留 1 秒宽限。每线程最多 3 个待移交窗口。结果放在独立的 `log/session.XXXXXX/`。常规回放结束后可在已核验容器的工程根目录运行 `bash scripts/clock_replay.sh 1`，用隔离文件输入测试平台时钟。
- `complete` 表示行内统计有效性，`window_flags` 与本地封窗和 V1 Seal 一致。标记 64 和 256 增加不完整窗口数，单独出现时不会令整批 `valid=0`。另查日志中的 `reason_missing`、`estimated_worker`、`time_missing`、`dumpfile`，分别表示原因查询缺失、估算归窗、时间不可用、文件结束暂存次数。
- 源、目的 IP 去重分别为 IPv4 和 IPv6 维护 Apache DataSketches HLL_4（lgK=12），跨线程先 Union，再合计两个地址族的估值。端口去重使用 65536 位位图。TopN 用字节加权 Frequent Items，先合并全部草图，再按估值排序，返回候选上下界、最大误差和边界确定性。IP 键是地址族加网络序十六进制，例 `4:c0a86bd4`。
- [Apache 官方发布页](https://datasketches.apache.org/docs/Community/Downloads.html) 的 [5.3.1 源码包](https://downloads.apache.org/datasketches/cpp/5.3.1/apache-datasketches-cpp-5.3.1-src.zip) 是本项目 [DataSketches 头文件](third_party/datasketches) 的来源。同步直接使用仓库内的文件，包括 common、fi、hll 的所需头文件目录及 LICENSE、NOTICE。构建使用 C++11，不需要修改 Sapp 或安装 DataSketches 动态库。

### revision 2 新增指标

系统启用全部 23 个可选项。`totals` 含 3 项，`directions` 含 4 项，其余 21 个开关分别对应一项。策略共用同一份指标注册表，可选择子集，未选中的字段不会输出。

| 配置项 | 口径 |
|---|---|
| `avg_bps`、`avg_pps` | 已结束流的原始位数或包数除以 `window_s`。`rate_status=observed_window` 表示可计算，`partial_window` 表示窗口不完整，`invalid` 表示统计对象无效。后两种情况下均值和速率均为 null |
| `network_protocol_bytes`、`network_protocol_packets` | 键为 `(IP 版本 << 8) + 传输协议号` 的十进制字符串，1030、1041、1542、1553 依次表示 IPv4 TCP、IPv4 UDP、IPv6 TCP、IPv6 UDP。仅输出非空组 |
| `distinct_src_ip_v4`、`distinct_src_ip_v6`、`distinct_dst_ip_v4`、`distinct_dst_ip_v6` | 复用合计项的四个 HLL，分别输出估值 |
| `duration_hist`、`bytes_per_flow_hist`、`packets_per_flow_hist` | H1 直方图单位依次为 ms、B、包。合并 65 个桶之后计算 P50、P90、P95、P99 的整数闭区间。空样本的分位数为 null |

当前配置的 1001 同时核对重叠规则、协议包数、源 IPv4 去重和字节分布。1002 与系统核对速率和时长分布，1003 验证未命中时的空分布。每流时长向下取整到毫秒后入桶，原 `duration_us` 累计值保留微秒精度。

## 验收和限制

回放副本的运行目录为 `$FLOWSKETCH_ROOT/sapp_run/`。在这个目录内，`plug/conflist.inf` 的业务段包含以下一行，`.so` 与 `.inf` 在同一目录。

```ini
[business]
./plug/business/flowsketch/flowsketch.inf
```

| 文件 | 内容 |
|---|---|
| `../build.log`、`exports.txt` | CMake 构建安装与四个 C 导出符号 |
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
```

[回放脚本](scripts/workspace.sh) 在进程退出后才提取模块记录。手工运行 Sapp 时，顶层 `log/flowsketch.log` 可能仍是上次回放的快照。只有创建日志句柄失败时，插件直接向标准错误输出原因。统计数据与封窗记录单独写 JSONL。

**判断插件是否成功运行**　先在 `plugin.log` 核对 FlowSketch 的初始化和注册，再在本次 MESA 日志中查 `FS ready` 和 `FS windows=... valid=1`。隔离副本中传入无效的 `FLOWSKETCH_CLOCK` 时，插件记录了 `FATAL` 和 `FS initialization failed`，Sapp 进程仍返回 0。排查启动失败时要看原始日志，不能只看进程退出码。

### 样本与对账

基准样本 `pair-1` 和 `pair-2` 使用 wiki-zh 与 dns，预期 2 流、686 包、613855 字节。修改测试策略时同步调整 [验收断言](tests/check.py)。另用 `http`、`http_base_ipv6` 和 `mixed` 验证多插件共存。容器自带的 libpcap 不接受多个接口抓取长度不同的 pcapng，[转换脚本](tests/mixed.py) 在隔离目录生成经典 pcap，保留帧、原始长度和微秒时间。对账覆盖以太网及 VLAN 上 IPv4/IPv6 直接承载的 TCP 和 UDP，不解析 IPv6 扩展头。

[长回放对账](tests/check_long.py)按下一条 SYN 和文件末包时间从抓包推导每流归窗。两个三小时样本均覆盖 181 个时间窗，其中 178 个数据窗、3 个空窗。基准组合还通过 [check.py](tests/check.py) 核对系统全部 28 项和三个策略的字段集合。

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

本版支持本地定时切窗、空窗记录和 Kafka 直发。C++ 与 Flink 互通结果见[联调记录](../flink/README.md)。配置热更新、超量规则回退和应用协议统计尚未接入。
