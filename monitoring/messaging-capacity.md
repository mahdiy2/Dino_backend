# Messaging capacity and acceptance evidence

## Decision

Keep rollout disabled. The development host sustains the initial small-group baseline. A burst to a popular private recipient mixed with a 50-person group and live reads still exceeds the one-second socket delivery target. No production capacity or hardware sizing decision follows from these runs.

## What was measured

The loopback harness creates its own PostgreSQL, Redis, Gunicorn gateways and dispatch workers. This development machine exposes eight logical processors and about 31 GiB RAM. It also runs the traffic driver. The one-vCPU, 2 GB test VPS has not been measured. No test points at a deployed service.

The driver rotates through 100 sending identities. These are active across a run, without a barrier forcing 100 simultaneous calls. Every fifth submission goes to the group. At 100 submissions per second with 50 members, this yields 80 private deliveries and up to 980 encrypted group deliveries per second. The 250 ms live-read timer batches up to 50 IDs per account. Optional retry resends unconfirmed IDs after five seconds. Mobile receipt batching, physical networks, background scheduling, UI rendering and push providers have separate costs.

ACK spans emission to the sender event. Delivery spans emission to the first recipient socket event per intended recipient. Both include queueing after emission. Inspect scheduling lag separately. Exact reconciliation compares canonical, recipient and wire IDs, group hints, confirmations and SQL receipt state. Wire duplicates and missing events are separate from device-visible history. Queue drain includes asynchronous summary refreshes.

## Measurements

| Checkpoint and workload | ACK p95 ms | Delivery p95 ms |
|---|---:|---:|
| DO, 1,000 connected, 20/s for 30 minutes, group 5, no reads | 28.16 | 115.32 |
| EI, group 50, distributed, no reads | 50.57 | 386.18 |
| EI, group 50, popular recipient, no reads | 117.77 | 750.51 |
| EI, group 50, distributed, live reads | 158.02 | 1484.51 |
| EI, group 50, popular recipient, live reads | 152.14 | 1781.27 |
| EN, group 50, popular recipient, live reads | 200.67 | 2305.26 |
| EN, same workload with two workers | 219.79 | 1305.33 |

EI and EN rows are short 200-send bursts at 100/s across two gateways with 110 connected clients, during the DV soak. The baseline and these bursts reconciled all submitted operations. Short runs are sensitive to host contention. Compare repeated runs under fixed background load before attributing a change to an individual patch.

In EN with one worker, inclusive worker timings were about 3.01 s for private processing, 1.70 s of that in contact publication, 1.35 s for group processing and 0.21 s for claims. Timings overlap. Prioritizing undelivered jobs increased claim time and failed to reduce tail latency. The original lease order remains. The third worker in EI raised ACK p95 to 522.10 ms. Test lock waits, pool checkout pressure, broker timing and receipt batching together before changing concurrency.

The separate EI reconnect probe moved 150 sockets to opposite gateways in 929.82 ms. Subsequent 20/s distributed group-5 live traffic had 35.46/98.47 ms ACK/delivery p95. EA tested six concurrent 2 MiB uploads and replays against a disposable file sink. Six writes and six SQL receipts remained after transient busy responses. Neither probe covers a full reconnect storm with media or external object storage.

## Reproduction on a disposable development host

Use the Python 3.12 environment and benchmark dependencies documented in MESSAGING_PROGRESS.md. Run from the backend root. Keep load tests separate from compilation and other load drivers. Save stdout and stderr separately in restricted temporary files. Only publish reviewed numeric aggregates.

```bash
.venv312/bin/python -m tests.benchmark_messaging --external-worker --gunicorn --users 1000 --messages 36000 --rate 20 --group 5 --bound --live-reads --retry-reads --sample-seconds 30
.venv312/bin/python -m tests.benchmark_messaging --external-worker --gunicorn --users 1000 --messages 144000 --rate 20 --group 5 --bound --live-reads --retry-reads --sample-seconds 30
.venv312/bin/python -m tests.benchmark_messaging --external-worker --gunicorn --gateways 2 --users 110 --messages 200 --rate 100 --group 50 --bound --hot-recipient --live-reads --retry-reads --worker-phases --workers 2
```

Check connected users, active senders, submissions, elapsed submission time and scheduling lag first. Check each missing, duplicate, unexpected, invalid, lost, unacknowledged and pending counter. Review all errors, retries and disconnects even if final counts reconcile. Compare first, last and peak sample values. Driver RSS grows with retained reconciliation sets. Gateway and worker RSS are separate and exclude PostgreSQL and Redis. Sparse samples can miss short lock waits and queue peaks. Inspect the aggregate artifacts under benchmarks and the checkpoint notes before comparing different versions.

## Two-hour DV result

The earlier build ran at 20/s with 1,000 connected clients, 100 sending identities, group 5 and live reads without read retries. All 144,000 submissions received ACKs and matched canonical rows. Intended recipient rows, wire IDs and 115,200 group hints reconciled with no missing or duplicate events, disconnects or pending dispatches. ACK/delivery p95 was 63.03/424.20 ms. **Receipt verification failed.** Of 230,400 requested reads, 131 lacked confirmation and 131 SQL rows failed the delivery/read check. Matching counts do not establish that the exact IDs match.

The driver recorded 125 unclassified errors by the 240-second sample and no further errors. The test overlapped development activity and temporary memory pressure. The logs do not establish the cause. Across 239 samples the pending queue peaked at 541 and the oldest job at 15.97 s. Gateway RSS started at 268 MiB, peaked at 341 MiB and finished at 338 MiB. Worker RSS finished at 105 MiB. Repeat on the current code with confirmation-aware retries, no concurrent builds and breakdowns by error category before closing this gate. Aggregate evidence is in benchmarks/stability-dv.jsonl.

## Latest five-minute ES result

With no competing builds, the latest code accepted and stored all 6,000 sends at 20/s. All 9,600 requested read receipts and 4,800 group hints reconciled. No errors, disconnects, pending dispatches, missing or duplicate events occurred. ACK/delivery p95 was 113.12/261.67 ms. The 1,000-client run used 100 sending identities and a five-member group. Retries were enabled but none were needed. The separate EP smoke exercised a deliberately missed confirmation. This short run cannot establish two-hour stability or large-group burst capacity. See benchmarks/functional-es.jsonl.
