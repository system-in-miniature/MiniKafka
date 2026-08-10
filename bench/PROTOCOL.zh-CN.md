# MiniKafka 基准协议

> 这是教学实现的方法论基准，不与生产系统比较绝对值。绝对数字只记录当前机器；
> 主要产出是同一实现、同一 Harness 下的相对对照。

## 环境与统计

原始 JSON 保存 CPU、完整 `lscpu`、逻辑核数、内存、内核/WSL2、Python 和未受
控制的供电、Governor、主机负载与温度声明。每个点预热一次并正式运行五次；
吞吐报告 Median、MAD、Min/Max 与全部原始样本。

## 场景

- 固定 64 字节 Value；Batch 对照使用 4,096 条消息和 1/16/128/1,024 条显式组。
- Consumer Catch-up 从同一份 100,000 消息单分区日志的 Offset 0 读到精确尾部。
- RF=1 使用 Leader Ack；RF=2 执行真实 Follower Fetch/Write 并使用 `acks=all`。
- 分区对照使用 16,384 条消息、每分区每批 128 条和 1/4/8 分区。

Harness 校验每个分区的最终 Record Count 与精确 100,000 条消费结果。运行：

```bash
bash bench/run_all.sh --date YYYY-MM-DD
```

> [English edition](PROTOCOL.md)
