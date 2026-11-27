# Kafka network event lab

A small, synthetic event-streaming exercise using a single Kafka broker in KRaft mode. A Python producer emits JSON records; a consumer writes an idempotent SQLite projection and commits offsets after the write. Neither the events nor the hostnames represent a real network.

```mermaid
flowchart LR
  P[Synthetic producer] -->|JSON| K[Kafka KRaft broker]
  K -->|consumer group| C[Consumer]
  C --> D[(SQLite projection)]
  C -->|commit after write| K
```

## Run locally

Prerequisites: Docker Compose, Python 3.10+, and sufficient local memory. The broker is bound to loopback and uses unauthenticated plaintext: use only a trusted local machine.

```sh
docker compose up -d
# Wait for the broker to be ready, then create a topic with 24-hour retention.
docker compose exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --create --if-not-exists --topic network-events --partitions 3 --replication-factor 1 --config retention.ms=86400000
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python src/consume.py --group lab-readers
# In another terminal, activate the virtual environment and run:
python src/produce.py --count 100 --duplicate-every 10
```

Stop the consumer with Ctrl-C and restart with the same group and SQLite file: committed offsets resume while repeated event IDs are ignored. A crash after the SQLite write but before the Kafka commit causes a replay, which the unique key handles. This is an at-least-once design for one local projection, not a general exactly-once guarantee. Malformed messages stop the consumer without committing; a dead-letter strategy is intentionally left out.

For a fresh replay, use a new group and a new SQLite file, e.g. `python src/consume.py --group replay-1 --db replay.sqlite3`. Replay is limited by retention and existing Kafka data; deleting a local database alone does not reset offsets. Same-group parallel consumers need a shared transactional sink to provide global deduplication; independent SQLite files do not provide that guarantee.

## Measure and test

Run `python -m unittest discover -s tests -v` for isolated tests. With a fresh topic, run `python tests/live_check.py` to exercise deduplication, consumer-group restart, offsets and replay against Kafka. Processing output includes observed end-to-end event age, affected by clock skew and scheduling; it is not a precise broker-only latency metric. During a run, record `docker stats --no-stream` and elapsed time for the producer, together with message count, host resources, Kafka version, and warm-up. See [resource report](docs/resource-report.md). The recorded local broker run is documented in the resource report; the automated replay check also passed; multi-consumer scenarios remain unverified.

## Cleanup

Stop with `docker compose down`. To also delete this lab's local topic data, use `docker compose down -v`; this is irreversible. Remove the virtual environment and local SQLite files if no longer needed. See [troubleshooting](docs/troubleshooting.md).

## Boundaries

Single-node, replication factor one, no authentication, no TLS, and no high-availability claim. A multi-broker deployment requires different listener, replication, and security settings. [Apache Kafka Docker documentation](https://kafka.apache.org/39/getting-started/docker/).
