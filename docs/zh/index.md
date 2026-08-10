# MiniKafka 中文首页

> [English home](../index.md)

MiniKafka 是一个紧凑、可运行的 Python 教学模型，用于理解 Kafka 的核心数据平面
机制。它优先采用直接 API 与确定性实验，不追求线协议兼容。

## 从这里开始

- [快速开始](quickstart.md)
- [教程目录](tutorial/index.md)
- [架构总览](architecture.md)
- [MiniKafka 到 Kafka 的机制映射](kafka-mapping.md)

## 学习模式

### 机制教程

通过[十章教程](tutorial/index.md)从概念与运行时路径理解存储、生产者、复制、
消费组、事务和协议边界。

### 自主重建

进入[二十阶段重建旅程](journey/index.md)，依次理解问题、测试契约、概念边界和
按机制分组的代码差异。

### Agent 带教

按照 [CLI 使用教程](agent-guide.md)，让 Codex 互动讲解、实现并验收一个 Stage。

## 项目边界

MiniKafka 是教学实现，不是 Kafka 兼容 Broker。把观察迁移到生产 Kafka 前，
必须先核对机制映射和行为矩阵。
