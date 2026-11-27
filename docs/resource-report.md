# Resource report

One local functional run, 2026-11-27; Docker Engine 29.1.3, one Kafka 3.9.1 KRaft broker, container memory limit 1 GiB. Host reported 28 logical CPUs and approximately 15 GiB RAM. These figures are a small functional check, not a capacity benchmark.

* Two runs of 100 unique synthetic event IDs, with 10 deliberately repeated messages per run.
* Consumer persisted 100 distinct events, reported 220 consumed records including 120 duplicate records, and exited cleanly before and after restart.
* Producer wall times: 0.598 s and 0.069 s; first includes startup/retries. One observed event-age sample was 1,218.32 ms.
* A single `docker stats` snapshot near the run showed 2.58% CPU and 503.9 MiB / 1 GiB memory. This is not an idle baseline, a peak measurement, or sustained throughput.

A separate automated run with three unique records verified duplicate handling, restart with the same group, and replay using a new group. Multiple simultaneous consumers, long retention, and fault tolerance across brokers were not measured.
