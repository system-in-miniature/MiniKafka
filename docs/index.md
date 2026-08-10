# MiniKafka

> [Chinese home](zh/index.md)

MiniKafka is a compact, executable Python model for studying Kafka's core
data-plane mechanisms. It favors a direct API and deterministic experiments
over wire compatibility.

## Start here

- [Quick Start](quickstart.md)
- [Tutorial contents](tutorial/index.md)
- [Architecture tour](architecture.md)
- [MiniKafka to Kafka mapping](kafka-mapping.md)

## Learning modes

### Mechanism Tutorial

Use the [ten-chapter tutorial](tutorial/index.md) for a concept-first study of
storage, producers, replication, consumer groups, transactions, and protocol
boundaries.

### Self-Guided Rebuild

Use the [twenty-stage Journey](journey/index.md) to understand each problem,
test contract, concept boundary, and grouped code diff in a browser.

### Agent-Guided Rebuild

Use the [CLI guide](agent-guide.md) when you want Codex to teach, implement,
explain, and verify one Stage interactively.

## Scope

MiniKafka is a teaching implementation, not a Kafka-compatible broker. Consult
the mapping and behavior matrix before transferring an observation to
production Kafka.
