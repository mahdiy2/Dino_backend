# Messaging recovery and rollback rehearsal

Use a disposable PostgreSQL and Redis snapshot with synthetic accounts, isolated gateway queues and stub push providers. No production switch is authorized. Keep all rollout defaults off. Configure the database, Redis host, port, database number and any custom async queue names explicitly in the process environment. Never print credentials, subscription addresses, payloads, recipient names or key material.

## Observe before intervening

Run from the backend checkout with the isolated interpreter. The PostgreSQL option requires the sync schema. The push option requires message_push.

```sh
.venv312/bin/python -m messaging_operations --push --postgres
.venv312/bin/python -m messaging_operations --push --postgres --prometheus
```

Record aggregate samples before and after each intervention. Exit 2 means a threshold or lease check failed. A stale or missing sample means health is unknown. A sync backlog value of 10001 is a lower bound. Offline clients can leave dirty rows even after worker queues drain.

| Signal | Check | Recovery evidence |
|---|---|---|
| Collector stale | Confirm interpreter, read access, schema and collector exit status. Preserve the previous good sample during a failed scrape. | Sample time advances across two scrapes. |
| Dispatch stalled | Compare oldest age, due, expired leases and retry counts. Check worker liveness, PostgreSQL, Redis and broker connectivity. Restore the dependency and restart a failed worker under supervision. Allow expired leases to be reclaimed. | Oldest age falls, completed counts reconcile with fixture messages and no lease remains abandoned. |
| Broker unavailable | Check connectivity, subscription counts and compatible Socket.IO versions on workers and gateways. The standalone Redis publisher retries via SQL when no subscribers are present or publication is unconfirmed. Keep a subscribed gateway running while draining during rollback. | Pending broker failures return to zero. Verify device sync independently because a subscriber count does not establish delivery. |
| Provider stalled | Check provider worker configuration, network and credentials without logging tokens. Keep the provider worker running during rollback. | Pending depth drains, no expired leases remain and duplicate provider attempts are accounted for. An expired intent can complete without a notification. |
| Database pressure | Check lock waits, idle transactions, connection usage and pool hold times. Reduce synthetic load and inspect long transactions before changing pool limits. | Waiters clear and the same short workload completes without checkout timeouts. |
| Missing realtime events | Check both gateways use the same Redis queue. Verify affinity, reconnect, membership eviction and the recipient sync cursor. | Each authorized device persists one row per canonical ID and no revoked account receives content. |

A failed dispatch with no active lease can be expedited individually with `messaging_operations --retry-failed JOB_ID` after the cause has been corrected. This writes SQL. Never reset leases or delete outstanding work. Provider retention is separate and opt-in. With approved retention on an isolated copy, `messaging_operations --prune-push-days DAYS` removes at most 500 completed, expired, unleased rows per call. Check counts between batches.

## Drain and rollback gates

1. Preserve a consistent SQL and Redis snapshot. Record canonical, recipient and pending counts. Keep user history, keys and staged operations intact. Isolate other producers because legacy tasks share queues.
2. Quiesce legacy writers and wait for in-flight handlers to finish. Keep legacy consumers running through delayed retries. Inspect failed tasks in a restricted environment. Do not clear any list or sorted set. Never infer completion from an empty ready list.
3. On the isolated copy, verify additive dispatch and sync migrations and concurrent indexes. Run `migrate_chat_message_persistence.py` without arguments for verification. If rows are missing, use `--apply` only on the authorized disposable copy, then repeat verification. Stop on mismatched scope, timestamps, content or keys. Earlier batches may have committed. Resolve conflicts against the preserved sources before resuming.
4. Use `messaging_operations --check-drain` with the same environment as the workers. It reads ready, delayed, in-flight and failed legacy counts and pending SQL dispatch and provider counts. Exit 2 blocks the gate. Exit 3 indicates unavailable legacy inspection. Any other nonzero result also blocks the gate. Readings across stores are separate. Repeat after workers finish and reconcile IDs independently. An older worker using destructive dequeue can still lose a popped task even when all counts are zero.
5. For rollback rehearsal, stop new flagged submissions, retain compatible schema and workers, and drain existing jobs through completion. Keep a single scheduler leader and avoid running embedded and independent timers together. Restore legacy routing only after reconciling all accepted client IDs, canonical rows, intended recipient rows, tombstones and pending device work. Preserve sync access for clients with outstanding receipts.
6. Stop the rehearsal if any accepted ID is missing, visible rows duplicate, unauthorized delivery occurs, stale sessions replay, or any verification is inconclusive. Keep the snapshots and aggregate evidence. Do not restore an older database over newly accepted data.

Device parity, proxy failover, complete legacy worker reconciliation and long performance runs remain separate acceptance gates. A passing queue check alone cannot authorize rollout.

## Optional PostgreSQL unread projection

Keep `MESSAGING_UNREAD_PROJECTION` off on every reader during installation or
reinstallation. The original two-table installation is insufficient. Rehearse on
a disposable copy with an explicit isolated `DATABASE_URL`, the directional
history indexes installed and a recoverable snapshot. Quiesce writers including
account maintenance, imports and workers for the upgrade. Run one installer
with `.venv312/bin/python -m migrate_messaging_unread --install`.

The migration adds sender identity to unread items and counts, installs directed
contact heads and indexes, and maintains both projections through four triggers.
Allow for DDL locks, extra write latency, disk usage and account deletion cascades.
The DDL lock wait is capped at three seconds. Backfill commits batches of up to
250 unread candidates or 100 directional pairs. Concurrent writes can still
cause lock waits or transaction aborts. After interruption or contention resolve
the cause and rerun the same installer with readers off. Never truncate the
projection or bypass triggers. Null heads serialize updates to hidden pairs.

Run the module without arguments for a read-only repeatable snapshot comparison.
It checks enabled triggers, exact unread rows, sender and recipient IDs, totals,
and the latest visible timestamp and row ID in both directions. Budget a full
canonical history scan. Any mismatch blocks enablement. Investigate stale rows
before retrying, since backfill does not purge arbitrary orphan records.
Reverify after imports, restores and account maintenance. On the fixture compare
pages, totals, hides, replacement accounts and concurrent reads with canonical SQL.
Check plans after ANALYZE. Exact counts still read eligible rows and deep offsets
cost more. Measure broker time, write latency and lock waits under contention.

For rollback disable the flag on every reader and retain all three tables,
indexes and triggers. Verify canonical unread responses and the legacy Redis
contact timestamp history separately. Flag rollback retains trigger write cost.
Preserve canonical history and pending work throughout.

### Legacy worker claims

Upgrade consumers before relying on the drain check. With durable processing enabled, the worker requires Redis scripting and retains each ready envelope in a sorted set named by appending `:inflight` to the ready queue name. The score is the Redis claim time in Unix seconds. A successful handler removes only its own claim. A failed handler writes the delayed or failed destination before removing that claim.

A nonzero `legacy_inflight` blocks rollback and remains visible even if new durable acceptance stops. Stop admissions and wait for active handlers before diagnosing a stranded claim. Preserve a restricted snapshot. Reconcile the task ID against canonical SQL and any external provider result before deciding whether a replay is safe. A crash can happen after the effect but before acknowledgement. There is no automatic replay of ambiguous effects. Do not copy queue members into logs, delete the set, or assume Redis data survives a nonpersistent restart. Keep the gate closed if evidence is missing.

### Rollback routing and retained work

Before a mixed-version rehearsal, drain or replace all gateways that predate account-room joins. Ensure clients reconnect to a compatible gateway. Check paired retired and current same-name sessions for private messages, group messages, receipts, reactions and tombstones with acceptance both enabled and disabled. A username-only event list after account deletion is deliberately withheld. Preserve the restricted snapshot before its normal Redis expiry. Missing timestamps and ambiguous ownership require manual reconciliation. Never assign those records to a replacement account.

In the isolated rehearsal, configure every compatible consumer with `ASYNC_TASK_RETAIN_CLAIMS=true` before switching off durable acceptance. This option defaults off. Verify Redis scripting permissions and the same ready, retry and failed queue names on workers and the collector. Keep claim retention enabled throughout draining. If both switches are off the legacy consumer uses destructive dequeue. Mixing both consumer modes defeats interruption accounting.

Use `python -m messaging_operations --legacy --push --postgres --prometheus` for aggregate samples and `python -m messaging_operations --check-drain --legacy` with writers quiesced. The CLI reads explicit queue overrides from the environment. Queue depths are atomic, ages are sampled separately on the Redis clock. Only ages and counts leave Redis. The oldest claim age includes active handlers. Retry delay measures elapsed time since the earliest overdue retry, with future retries reported as zero seconds. A flagged age over the configured maximum returns exit 2. Inspection errors return 3. Treat both as blocked and investigate worker heartbeats, Redis access and external effects. Age alone never authorizes replay or deletion.

### Reconcile one held claim

Use the following procedure only with an authorized snapshot and independently verified results. This procedure never sends a notification or requeues a task.

1. Stop admissions and quiesce consumers. Preserve the Redis snapshot, the SQL snapshot and restricted provider evidence. If any effect is ambiguous or incomplete, leave the claim held.
2. In a restricted environment prepare a JSON object of at most 4 KiB from the snapshot. Include `queue` (full in-flight key), `rank` (zero-based sorted-set rank), `claimed_at` (integer Redis score), `claim_id` (the first 32 lowercase hex characters of the member) and `task_id` (the original envelope ID). Exclude the payload. Pass this object through protected standard input to `messaging_operations --verify-held`. Never use command-line arguments for these values. This read-only check verifies identity only.
3. Only after independent proof of **all** effects and explicit authorization to acknowledge the claim, set `effect_confirmed` and `quiesced` to JSON true in the reference. Supply it on protected standard input to `messaging_operations --settle-confirmed`. The assertions are operator attestations. The program cannot verify a provider effect. It atomically compares the queue, rank, time, claim and task ID, then removes only the exact matching member. Keep the restricted proof and snapshot.
4. An unmatched reference exits 2. A Redis error exits 3 and may mean the reply was lost after settlement. Repeat read-only inspection and reconcile against a fresh snapshot before any further action. Ranks can change after each settlement. Recheck all depths and the SQL reconciliation independently. Never infer that a missing claim proves the provider completed its effect.

### Cursor read pressure

With MESSAGING_SYNC_V2 enabled, each gateway process admits one page per account at a time and at most MESSAGING_SYNC_CONCURRENCY pages concurrently (default 4, minimum 1). Size this against the gateway SQL pool and measured write demand. Multiply by worker count when estimating total reads. This is local admission control. Different processes may still contend on the PostgreSQL account lock.

A busy response means the client should retry with jitter using its unchanged cursor. It is also returned on SQL pool timeout or transient database unavailability. Older clients recover on their normal poll. Never clear a cursor on busy, reissue an outbound message or mark receipts confirmed in response. If busy responses persist, compare database checkout pressure, sync backlog and acceptance latency before increasing concurrency. Reducing the limit requires restarting the affected gateways. The switch for disabling cursor reads remains MESSAGING_SYNC_V2.

### Attachment admission

When durable messaging is enabled, private and group attachments share two processing slots per gateway process. Saturation returns HTTP 503 with Retry-After of two seconds. Retain the staged file, original operation ID and any confirmed upload result. Retry with backoff and the same ID. Check storage latency alongside SQL pool pressure because account and group membership locks are held during upload and receipt commit. Rolling back disables this admission limit. Account and membership checks continue.

### Read receipt fanout

Upgrade all standalone dispatch workers before enabling durable receipt writers.
A private read can reopen a completed private job or fence an earlier lease.
Its delivered timestamp suppresses duplicate delivery and push. A group read
queues a coalesced `group_read` job. Its `groups:` reference identifies an account
incarnation, not a canonical message. The worker emits only an empty
`groups_updated` invalidation to that account room. Clients reload authorized
summaries. Older clients refresh on reconnect or manual refresh.

On rollback keep compatible workers running until the normal queue drain
checks pass. Older workers cannot interpret `group_read` and will retry it.
Do not delete those rows or clear leases manually. Monitor broker failures,
oldest pending age and group-list request volume while ramping up.

### Interpreting dispatch pressure

The dispatch sample reads one SQL snapshot. The Grafana queue panel separates
private jobs (including rearmed read refreshes), group delivery, group-list
refreshes and expiry. These gauges count work items. A single group job may
represent many recipient deliveries. Compare queue age, due work and expired
leases with the breakdown before changing worker counts. An increase in
private jobs with live reads warrants a contact snapshot timing comparison.
The worker batches empty group invalidations for current account rooms and
checks the lease of each row on completion. A broker failure falls back to
individual retries. Never clear a lease to reduce the gauge.

For local diagnosis use the disposable tests.benchmark_messaging module with
--worker-phases. Its inclusive timings overlap, and claim calls include idle
polls. Use --live-reads --retry-reads to exercise confirmation recovery.
--lose-first-read-ack suppresses one confirmation in the synthetic client.
Compare the requested and confirmed read sets with SQL state. A recovered
timeout or busy response still counts as a pressure signal. The optional
--uploads workload uses a temporary filesystem sink in place of object
storage and reconciles exact write counts, bytes and SQL replay receipts.
None of these probes measure when decrypted content becomes visible.

## Mixed gateway rehearsal

On an isolated development host with the benchmark dependencies, run the following command from the backend checkout.

```bash
.venv312/bin/python -m tests.benchmark_messaging --external-worker --gunicorn --gateways 2 --users 2 --rollout-probe
```

This creates disposable SQL and Redis instances. One gateway advertises `bound_private_v1` and `sync_v2` and one has both switches disabled. The offline recipient never connects. Check that the enabled gateway commits before worker startup, the disabled gateway reconciles the original ID from both the full envelope and a probe, and new bound work returns `bound_messaging_unavailable`. The worker starts with the flags off and must drain existing jobs. Retrying the deferred operation twice on the enabled gateway must produce only one more canonical row. Expect two canonical rows, zero pending dispatches, zero delivered and zero seen.

Deploy compatible schema and workers before gateways. Verify every gateway supports reconciliation before releasing clients that depend on it. During rollback retain that gateway code and the worker even with new durable admissions disabled. A client must keep the original operation, peer binding and staged files on a capability mismatch. Never downgrade a bound submission to a username-only send. A missing acknowledgment requires reconciliation under the original operation ID. A successful dispatch alone does not establish device delivery.

The probe covers a flag transition on compatible binaries. It does not certify older binaries, mobile persistence across the transition, provider drains or production configuration.
