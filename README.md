# FlowSketch

基于 C++ 边缘流量采集与 Apache Flink 流式归并的网络流指标统计系统。采集端在单节点完成按时间窗与策略维度的增量统计及草图汇总（HLL / Frequent Items / 直方图），经 Protobuf V1 帧写入 Kafka；计算端在 Flink 中完成跨节点去重、合并与多粒度时间窗输出（60s / 300s）。

## 目录结构

| 目录 | 说明 |
|---|---|
| `flowsketch_cpp/` | C++11 流量指标采集模块（基于 Sapp / MAAT / Apache DataSketches），负责窗口聚合、V1 编码、WAL 与 Kafka 投递 |
| `flink/` | Java / Apache Flink 消费与聚合作业，负责帧去重、跨节点指标/草图合并、60s 与 300s 窗口输出（支持持续流式与有界回放） |
| `proto/` | 两端共用的 V1 线协议与契约定义（`flowsketch_v1.proto`、`states.tsv`、策略示例及契约校验脚本） |
| `docs/` | 系统设计文档与容量验证说明 |

## 数据流

```mermaid
flowchart LR
    A[Network Traffic / Sapp] --> B["FlowSketch C++ Window & Sketch"]
    B -->|Protobuf V1 Part + Seal| C[Kafka]
    C --> D[flink: Dedup & Multi-Node Merge]
    D --> E[60s / 300s Metrics Output]
```

## 快速导航

- 采集端构建、配置与统计口径：[flowsketch_cpp/README.md](flowsketch_cpp/README.md)
- Flink 作业构建、运行与联调说明：[flink/README.md](flink/README.md)
- 通信协议定义：[proto/flowsketch_v1.proto](proto/flowsketch_v1.proto)
- 详细设计文档：[docs/FlowSketch_设计文档.md](docs/FlowSketch_设计文档.md)
- 离线验证与容量测算：[docs/验证与容量.md](docs/验证与容量.md)

## 运行约定

`flowsketch_cpp/` 是仓库中的采集端源码目录。Sapp 加载 `plug/business/flowsketch/flowsketch.so`，配置放在 `flowsketch_conf/`。默认只写本地报表，Kafka 和 WAL 均关闭。共享 Kafka `10.26.22.71:9092` 仅允许使用 `flowmind.metrics.test.v1`，Flink 使用独立消费组。

本目录是开发根目录。Windows 下在 `flink/` 运行离线构建，在 `flowsketch_cpp/` 运行 `python -B sync.py smoke` 同步并执行合成样本回放。完整回归 `python -B sync.py test` 另需[历史抓包](flowsketch_cpp/README.md#构建和注册)。C++ 编译、测试和 Sapp 回放仅在 `10.26.22.70` 的 `yzy_flowsketch` 容器内进行。工作区为 `/home/yzy/flowsketch`，只从 `/home/mesasoft/sapp_run` 读取基线，回放在工作区副本中隔离执行。这两组离线验证均无需连接共享 Kafka。

两端使用 [V1 协议](proto/flowsketch_v1.proto) 与 [状态表](proto/states.tsv)。修改协议时同步 `flowsketch_cpp/wire/` 下的副本，并重新生成 Flink 的 Java 绑定。仓库内的合成 WAL 保留 `FMW1` 文件头，离线单测可直接读取，无需启动 Kafka。
