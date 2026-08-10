# 快速开始

> [English quick start](../quickstart.md) · 中文快速开始

先安装 MiniKafka 并运行一个确定性的故障实验，再继续阅读架构与行为参考资料。

MiniKafka 是一个 Direct-first Python 参考实现，用一个小型、可执行的系统呈现
Kafka 最有辨识度的领域语义：分区追加日志、Offset、消费组、复制、高水位、
幂等写入与事务。它用于学习这些机制，不兼容 Kafka 线协议。

## 安装

需要 Python 3.12+ 与 [uv](https://docs.astral.sh/uv/)。

```bash
git clone https://github.com/system-in-miniature/mini-kafka.git
cd mini-kafka
uv sync
```

## 第一个实验

```bash
uv run python -m minikafka.labs.leader_failure
```

生产者先以 `acks=1` 收到 Offset `0` 的确认；尚未复制的 Leader 被替换后，
输出中会出现 `records after failover: 0`。这把确认级别的持久性权衡压缩成一个
确定性的双 Broker 模拟。

## 下一步

继续阅读[架构总览](architecture.md)，了解实验中的每一步分别落在代码库的什么位置。
