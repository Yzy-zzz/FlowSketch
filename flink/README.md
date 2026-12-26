# FlowSketch 分钟统计与 Kafka 联调

本工程把 Kafka 中的 V1 统计消息合并成 60 秒和 300 秒窗口。`--mode stream` 持续读取，默认的 `--mode replay` 读到启动时各分区的末尾后退出。两种模式均从保留的最早消息开始，不提交消费偏移，不向 Kafka 写结果。

## 构建

使用 JDK 11 或更高版本和 Maven，编译目标为 Java 8。Flink 1.17.2 及其 shaded Jackson 由集群提供。作业包包含 Kafka Connector、Protobuf 3.21.9、DataSketches Java 3.3.0 和 Memory 2.1.0。

在本目录执行 `mvn package` 可生成作业包。Windows 离线构建使用本机已有的 Maven 缓存。脚本从 `-UserCache` 复制 DataSketches 依赖与父 POM 到 `target/repo`，通过 `-MavenCache` 读取其他依赖，并单独打包测试工具。两个参数默认指向用户 Maven 仓库和 Maven 安装目录下的 `repository`。

```powershell
.\build-offline.ps1
```

[Wire.java](src/main/java/flowsketch/v1/Wire.java) 由 [V1 协议](../proto/flowsketch_v1.proto) 生成。更改协议后先同步[采集端副本](../flowsketch_cpp/wire/flowsketch_v1.proto)，再用本地 protoc 重新生成并构建。本机使用以下 protoc 路径。

```powershell
.\build-offline.ps1 -Protoc 'D:\Python3.12\Lib\site-packages\torch\bin\protoc.exe'
```

- `target/flowsketch-flink-0.1.0.jar` 的入口为 [flowsketch.metrics.MetricsJob](src/main/java/flowsketch/metrics/MetricsJob.java)。
- `target/flowsketch-test.jar` 包含 21 份合成 WAL 和测试工具。[fixture.cpp](../flowsketch_cpp/wire/fixture.cpp) 生成 9 份三节点样本、1 份质量标志样本、3 份 SNI 样本和 2 份 L7 样本。另有 3 份来自 [HTTP 合成回放](../flowsketch_cpp/tests/http_smoke.py)的 revision 6、7 和 8，其余 3 份来自 [Sapp 双线程同域名回放](../flowsketch_cpp/tests/smoke.py)的 revision 3、4 和 5。单测使用本地资源，无需连接 Kafka。

配置 revision 8 将 `top_host_bytes` 改为按 HTTP 请求和响应的重组字节排名（状态 25），输出 `attribution=http_message_bytes`。保留状态 22 读取历史报表，同一策略同一窗口内禁止混合两种口径。先升级读取端，再统一切换采集端配置版本和 HTTP 订阅。

配置 revision 7 新增 `top_host_requests`（状态 24）。每个有效请求贡献 1 次。Flink 独立合并请求数和字节数两张候选表，分别按估计值降序排列，值相同时按域名升序排列。请求榜的 `estimate`、`lower`、`upper` 和 `max_error` 单位都是次。旧版本未发送状态 24 时省略请求榜。

配置 revision 6 新增 `distinct_domain_http`（状态 34）和 `top_host_bytes`（状态 22）。每条 TCP 流上的有效 Host 全部进入独立的 HLL。采集端按各 Host 的有效请求次数分摊双向字节，Flink 合并 1,024 槽的候选表后排名。`attribution=estimated_by_request_count` 表示字节数为分摊估计。FI 上下界仅描述候选表误差。测试使用两线程合成 WAL 验证一分钟结果，再将同一组数据分别放到五个分钟窗验证去重和排名。

配置 revision 5 新增 `l7_protocol_packets`（状态 12），沿用 revision 4 的 `l7_protocol_bytes`（状态 11）。先升级消费端，再开启采集。两个状态分别按 0 至 65535 的原始协议 ID 求和，各自只传一个双向计数。Flink 合并 1 分钟和 5 分钟窗口时保留两个字段，独立于网络协议分组（状态 10）。0 组包含未取得标签的流。启用但无匹配计数时输出 `{}`，未启用则省略字段。旧版只有字节数的样本不会产生包数分组。

计数超出 Java 非负 long 范围或求和溢出时会报错。跨节点、跨分钟合并要求同一 revision 下协议 ID 含义一致，当前消息不传字典内容。

配置 revision 3 新增 `distinct_domain_tls`（状态 35）和 `top_sni_bytes`（状态 23）。先更新消费端，再让采集端发送这两个状态。HLL 先求并集，排名先合并所有候选，最后按作业的 `--top` 取前 N 项。SNI 候选表使用 1,024 个槽位，IP 使用 4,096 个，规格不匹配时作业会拒绝该状态。三节点测试中 `shared.example` 在各节点均为第二，汇总后以 180 B 排第一，五分钟重复样本合计 900 B。

## 运行作业

在配置好 Flink 的环境中运行。联调时将 `--brokers` 设为 `10.26.22.71:9092`，`--nodes` 要覆盖预期节点。默认主题为 `flowmind.metrics.test.v1`，默认消费组为 `flowsketch-flink`。并行运行多个作业时，分别指定 `--group`。同一主题内有多组观测数据时，用 `--observation` 选择观测 ID，作业会在核对消息和 Kafka key 后、去重前执行过滤。

```bash
flink run -p 2 target/flowsketch-flink-0.1.0.jar \
  --mode replay --brokers 10.26.22.71:9092 --topic flowmind.metrics.test.v1 \
  --group flowsketch-fixture --observation lab-1 --nodes node-0,node-1,node-2 --top 1
```

此例读取测试工具写入的合成样本。持续消费使用 `--mode stream`，此时必须指定 `--observation`。在 TaskManager 标准输出查找 `FLOWSKETCH-1m`、`FLOWSKETCH-5m` 和 `FLOWSKETCH-LATE-`。

### 测试工具

[SeedTestTopic](src/test/java/flowsketch/metrics/SeedTestTopic.java) 仅在传入 `--create-test-topic` 时创建测试主题并写入三节点样本。主题已存在时会拒绝执行。[ReplayWal](src/test/java/flowsketch/metrics/ReplayWal.java) 使用 `--check` 离线校验一个节点的 WAL，只有显式指定 `--send-test` 才会发送到已存在的测试主题。两个工具与插件共用授权目标 `10.26.22.71:9092` / `flowmind.metrics.test.v1`。离线验收仅运行单测或 `--check`，不创建主题、不发送消息。

将 `WAL_DIR` 指向一个节点的分钟文件目录，文件名为起始毫秒数加 `.wal`，例如 `0.wal` 和 `60000.wal`。目录不可为文件系统根目录或符号链接，文件须为普通文件。最多 1,000 个文件，合计不超过 8 MiB。下例在 Linux 上仅检查本地数据。

```bash
java -cp 'target/flowsketch-flink-0.1.0.jar:target/flowsketch-test.jar' \
  flowsketch.metrics.ReplayWal --check "$WAL_DIR" lab-1 node-0
```

## 插件直发联调

插件在运行目录的 `flowsketch_conf/` 中读取 [flowsketch.conf](../flowsketch_cpp/bin/flowsketch.conf) 和 [policies.json](../flowsketch_cpp/bin/policies.json)。主配置的 `[KAFKA]` 段有三个开关 `output_to_log`、`send_kafka_flag`、`wal_enabled`，只接受 0 和 1，默认值为 `1 0 0`。开启 Kafka 或 WAL 时需要 `FLOWSKETCH_WIRE_OBS` 和 `FLOWSKETCH_WIRE_NODE`，回放脚本会提供这两个值。

以下步骤仅供另行授权的在线联调。采集端在 `10.26.22.70` 的 `yzy_flowsketch` 容器中使用 `/home/yzy/flowsketch`，只读基线为 `/home/mesasoft/sapp_run`。隔离启动器只向插件提供到 `10.26.22.71:9092` 的专用连接。共享 Kafka 仅允许使用 `flowmind.metrics.test.v1`。

1. 按[采集端说明](../flowsketch_cpp/README.md#构建和注册)准备隔离环境及三小时样本。
2. 按[直发脚本说明](../flowsketch_cpp/wire/README.md#direct-kafka-test)构建、验证并执行 `prepare`，记录输出的观测 ID 和节点。选择 `0 1 0` 仅发 Kafka，选择 `1 1 1` 同时保留本地报表和 WAL。
3. 以上述作业命令为基础，改用 `--mode stream --topic flowmind.metrics.test.v1`，填写本次的 `--observation`、`--nodes` 和独立消费组。作业运行后，在原回放目录执行一次 `send`。
4. 核对 ACK、日志和检查点，使用新的消费组执行有界回放以核对尾窗。若开启本地报表，可用 `python -B wire/window_digest.py "$d/run/log"` 生成摘要。

关闭本地报表和 WAL 时，内存发送队列最多保留 1,024 批、64 MiB 消息。各回放线程另有最多 64 MiB 的进度差缓存。超限时会报错，进程退出后无法恢复未确认的内存消息。

**开启 WAL 后的恢复** 同时开启 Kafka 和 WAL 时，发送线程读取 `run/flowsketch-outbox/<观测ID>+<节点>/` 中已提交的 WAL，逐条等 ACK，收到 Seal 的 ACK 后才回收文件。退出排空期限为 15 秒，仍有积压就保留并报错。重启补发要复用工作目录和身份，已有 WAL 保留原 epoch、序号和字节。重新回放相同输入会产生新 epoch，不能用于补发旧消息。每个身份最多 10,000 个已提交文件和 1 GiB，满额会令合并线程报错。损坏的 WAL 停止该队列投递，未完成的 tmp 文件保留并计入字节额度。只开启 WAL 而关闭 Kafka 时，文件导出到 `log/flowsketch.wire.*`，不会自动投递。

## 历史验证基线

以下数据来自既有隔离回放，供复测时对比。仓库只附带合成 WAL。

### 三小时混合回放

| 环节 | 三小时混合回放的核验结果 |
|---|---|
| Sapp 与插件 | 2 个线程，178 个数据分钟、3 个空分钟，退出前已合并 176 个数据分钟。`errors=0 valid=1`。统计和封窗 JSONL 均与原基线逐字节一致 |
| Kafka | 178 个 Part、181 个 Seal，共 359 个 ACK，未确认文件为 0。只发送键和原始 Protobuf Frame，WAL 文件头、抓包和 JSONL 保留在采集端 |
| 持续消费 | 读入 359 条，180 个分钟窗和 36 个五分钟窗均与有界结果逐字段一致，迟到旁路为 0，检查点成功 3 次。验收后主动取消，两个任务槽已释放 |
| 有界核对 | 正常结束。181 个分钟窗，37 个五分钟窗。两个宽度各自汇总均为 1,434 流、6,414 包、957,535 字节。系统和三条策略的逐分钟计数与标志摘要、五分钟加和均通过 |
| 旧样本回归 | 复测 `lab-1`，26 条去重至 20 条，6 行结果符合原基线 |

**流式结算** 时间戳取分钟末毫秒。默认水位线允许 30 秒乱序，`--lag-seconds` 可取 0 到 3600。空闲 10 秒的分区不再阻塞活跃分区。水位线由后续事件推进，全部分区都静默时，墙上时间不会强制结算尾窗。此次流式输出尚缺最后一个分钟和最后一个五分钟，有界读取在输入结束时补齐两者。迟到帧只按窗口宽度打印 ID 与起始时间，不回写已发布结果。全员没有发任何帧的独立分钟仍无输出。

首次试验 在空闲后恢复输入时，有 3 条帧在两个宽度都迟到。新版按观测 ID 和节点将同一发送方的帧路由到同一个去重子任务，在 MapState 中按完整 ID 检查内容摘要。持续模式下去重状态的处理时间 TTL 为 25 小时，每 30 秒启动检查点。冷启动会重读保留的消息。打印结果可能重复，未验证故障恢复或持久化结果的恰好一次语义。

仅发送 Kafka 时，插件收到 359 次确认，积压为零，未产生统计 JSONL、WAL 或待发目录。Flink 有界作业生成 218 份报表，除观测 ID 外与开启报表和 WAL 的结果一致。模拟 Kafka 还核对了重发顺序、字节一致性、互斥、损坏校验、磁盘配额和关闭 WAL 时对原待发文件的保护。

### 抓包回放

一组抓包回放使用 `syn_mandatory=1`，双线程导出 17 份聚合 WAL，共 39,672 字节。Java 工具校验 CRC32C、节点、观测 ID、epoch、序列、Part 与 Seal 后按原始帧字节写入测试主题。

| 核对点 | 结果 |
|---|---|
| 原始文件 | 132,140 帧，72,978,138 字节，未截断 |
| Sapp 识别 | TCP 65,848 包，UDP 34,106 包，合计 99,954 包 |
| 建流与插件 | 358 条 TCP 流，4,609 条 UDP 流，共 94,055 包、65,940,774 字节。单、双线程 JSONL 与封窗文件逐字节一致。在独立副本关闭 SYN 要求后为 4,990 流、99,954 包，此组只在本地容器对照 |
| Kafka | 1 个 Part 和 17 个 Seal 全部收到 ACK，分区 2 的 offset 为 18 至 35 |
| Flink | 作业用时 1,874 ms，状态为 FINISHED。源输出和去重输出均为 18 条，17 个分钟窗与 4 个五分钟窗的时间、标志、缺口符合预期。两种宽度的系统总量均与插件一致，不能将两个宽度相加 |

**验收限制**

下列为历史回放结果。新版插件已将回放时间估算标记为 256，并为有效策略补发已启用的空直方图、位图和草图。两类问题已通过隔离样本和本地 Java 测试验证，历史 Kafka 消息保持原样。见[设计文档](../docs/FlowSketch_设计文档.md)。

- 4,911 流由文件结束触发关闭。另 56 条单向 TCP 流共 221 包，TCP_ALL 收到 CLOSE 时无包，`opstate=0`，读取 `MSO_STREAM_CLOSE_REASON` 失败。插件按线程末包时间归窗，报告 `errors=56 valid=0`。当时的 Seal 没有单独传递这类错误。全部流集中在最后一分钟，不能用这些窗口推算逐分钟流量。末分钟 flags 为 64，末五分钟为 80，包含文件结束后未覆盖的 3 个分钟，Flink 对不完整窗口的速率和均值输出 null。
- 系统和 3 条策略的总量、已发送的直方图、协议分组、端口基数、IP 估计值（比较到小数点后 4 位）和配置范围内的 Top 项均已核对。策略 1003 未命中，C++ 本地报告有全零包数直方图，WAL 省略未分配的状态 52，Flink 也就缺少此字段。

### 三节点合成样本

Kafka 测试主题有 3 个分区，收到 26 条消息，含 6 条相同 ID、相同内容的重传。去重算子输出 20 条，两个窗口算子各读入 20 条，最终输出 6 行。

| 事件时间区间（秒） | 状态 | 核对结果 |
|---|---|---|
| [0,60) 和 [180,240) | complete | 各 480 B、6 包、6 流，4 个源 IPv4、4 个目的端口，第一名 180 B |
| [60,120) | empty | 三个节点均有正常空 Seal |
| [120,180) | partial | 节点拒收，标志位 32 |
| [240,300) | partial | 缺少 node-2 的 Seal，标志位 16 |
| [0,300) | partial | 已见 960 B、12 包、12 流，仍为约 4 个源 IPv4，第一名 360 B，标志位 48，速率和均值为 null |

## 实现边界

- [Contract](src/main/java/flowsketch/metrics/Contract.java) 校验 METRICS 包、规格摘要和状态形状。按观测范围、节点、epoch 和序列号去重。冲突消息及错误规格会让本次回放失败，尚未实现坏消息旁路。
- [WindowTotals](src/main/java/flowsketch/metrics/WindowTotals.java) 核对预期节点、Part 连续性和 Seal。窗口至少收到一条消息才会创建。全员缺报且无任何记录的独立分钟没有输出。正常空窗使用 `status=empty` 和空计划列表。未接入管理端的完整指标清单。
- [PlanTotals](src/main/java/flowsketch/metrics/PlanTotals.java) 合并计数器、协议分组、位图、H1 直方图、HLL 和 FI。先合并再求值。TopN 参数目前对所有计划统一生效。
- 当前按观测范围和配置版本汇总，适用于小规模联调。持续模式已验证单节点回放和检查点生成。跨节点乱序、故障恢复、持久化结果和告警仍待验证。
