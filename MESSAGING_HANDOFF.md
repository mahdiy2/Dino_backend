# Continuation prompt for the next Codex chat

Continue implementing the approved DinoSocial messaging redesign in the existing workspace at /home/i_am_new/Projects/DinoSocial. This is a continuation of active implementation, not a request for a new plan. The two independent Git worktrees are backend/Dino_backend and android/Dino_app. The latter contains both Android and iOS, including Kotlin Multiplatform. Preserve all uncommitted changes and untracked files. Do not reset, re-clone, discard, overwrite or blindly reapply previous edits. No live deployment, live load testing or destructive migrations. No secrets in output.

Before coding, read this entire file and backend/Dino_backend/MESSAGING_PROGRESS.md in full. Checkpoint L in MESSAGING_PROGRESS.md supersedes all previous resume instructions. Read MESSAGING_NEXT_CHAT.md after these two files for detailed continuation steps. Inspect git status --short and git diff in each nested checkout. Continue implementation immediately from the current working trees. Preserve all modified and untracked files. Maintain the ledger after each checkpoint, and periodically report estimated percentage implemented and remaining. Do not claim completion until the original acceptance criteria have been verified.

## Where implementation paused

About 65% implemented and 35% remaining by rough engineering estimate. Resume with the Android media handoff AbstractMethodError and queue verification in Checkpoint L. Defer native iOS testing until Mac access returns. Long tests are deferred as implementation prerequisites. Check the existing J soak without waiting or restarting it. All acceptance and rollout gates remain open.

## Original request and approved plan

Implement the following approved messaging architecture redesign plan in full. The scope includes Android, iOS, and the backend.

Start by inspecting the existing implementation and validating the previous investigation's findings. Then proceed with implementation, testing, benchmarking, and verification.

You have permission to substantially refactor or rebuild the messaging architecture where necessary. Prioritize production-grade reliability, scalability, maintainability, and data integrity over preserving flawed implementations.

Preserve existing functionality, encryption, user data, and message history. Do not deploy to the live server or perform destructive migrations without my approval.

Work through all phases systematically. Maintain a persistent progress checklist in the repository so work can continue across context resets or future sessions. Do not stop after planning. Begin implementation immediately.

Approved plan follows below:

# DinoSocial Messaging Architecture Redesign

## 1. Objective and architectural direction

Rebuild the messaging core across Android, iOS, and the backend, retaining existing functionality, encryption, message history, and compatible infrastructure.

The goal is a production-grade messaging system that provides durable sending, reliable offline delivery, automatic recovery, consistent synchronization, and measurable scalability.

I recommend replacing the existing delivery architecture while preserving the valuable parts of the implementation, including PostgreSQL, Room, Redis, message encryption, and client-generated message IDs.

### Initial performance targets

| Metric | Target |
|---|---:|
| Concurrent connected users | 1,000 |
| Simultaneously active senders | 100 |
| Sustained incoming messages | 20/sec |
| Short message bursts | 100/sec |
| Server acceptance latency, p95 | Under 300 ms |
| Online delivery latency, p95 | Under 1 second |
| Lost accepted messages in reliability tests | 0 |
| Duplicate visible messages in reliability tests | 0 |
| Automatic retry duration | Until resolved |

These are acceptance targets to validate through benchmarking. The existing VPS has one virtual CPU and approximately 2 GB of RAM. Establish its actual capacity before recommending infrastructure upgrades.

### Research foundations

The redesign follows established engineering practices documented in:

- Socket.IO delivery guarantees — application-level acknowledgments, persistence, and event recovery.
- Android offline-first architecture — durable local storage and queued operations.
- AWS transactional outbox pattern — reliable coordination between database transactions and asynchronous processing.
- AWS retry and backoff guidance — preventing retry storms during outages.
- Flask-SocketIO deployment guidance — distributed socket deployments and cross-process coordination.
- PostgreSQL locking and queue processing — concurrent background processing and work claiming.
- Apple background execution guidance — background execution opportunities and platform limitations.

## 2. Establish the performance baseline

Before restructuring the backend, build a reproducible benchmark and instrument the current implementation.

### Identified scalability problems

| Finding | Consequence |
|---|---|
| Single Eventlet application worker on the test VPS | Limited isolation when operations block or consume CPU |
| Repeated unread-summary calculations | Additional database and Redis work for individual messages |
| Full unread inbox retrieval on cache misses | Increasing cost as message history and pending counts grow |
| Pending-message processing for every group upon connection | Expensive connection and reconnection handling |
| Membership-version Redis checks per group member | Network round trips grow with group size |
| Repeated group membership retrieval | Redundant database activity |
| Overlapping group persistence between workers and socket handlers | Database contention and duplicate-key failures |
| Process-local socket membership maps | Incorrect routing risks when adding application instances |
| Read synchronization loading all outstanding private messages | Potentially unbounded queries and updates |
| Repeated client deduplication persistence | Increasing device-side processing costs |

The test VPS logs confirm violations of the group-message idempotency constraint. The deployment documentation also records a race between the socket handler and asynchronous worker.

The precise cause of the reported ten-user overload remains unconfirmed and must be measured.

### Benchmark implementation

Create an isolated load-testing environment using disposable accounts, representative PostgreSQL data, Redis, and the deployed Socket.IO protocol.

Measure:

- CPU, memory, network utilization, and event-loop delay.
- Database queries and transaction duration per message.
- Connection-pool utilization, lock contention, and slow queries.
- Redis command counts, latency, and cache misses.
- Socket event counts, reconnect rates, and acknowledgment latency.
- Background queue depth, oldest pending task, retries, and failures.

Run progressively larger workloads at 10, 25, 50, 100, 250, 500, and 1,000 connections.

Test private conversations, busy groups, mixed activity, media uploads, typing indicators, receipts, accumulated offline messages, and simultaneous reconnects.

Record baseline results and repeat identical workloads after each major optimization. Keep disruptive load tests isolated from the live service.

## 3. New messaging architecture

              ANDROID / iOS
 ┌─────────────────────────────────────┐
 │          Conversation UI            │
 ├─────────────────────────────────────┤
 │       Shared Messaging Engine       │
 │                                     │
 │  Local message database             │
 │  Persistent outgoing queue          │
 │  Incoming message processor         │
 │  Synchronization coordinator        │
 │  Attachment processing             │
 │  Delivery and read receipts         │
 └──────────────────┬──────────────────┘
                    │
             Socket.IO + HTTPS
                    │
 ┌──────────────────▼──────────────────┐
 │          Realtime Gateways          │
 ├─────────────────────────────────────┤
 │        Messaging Application        │
 │                                     │
 │  Authentication and authorization   │
 │  Message acceptance                 │
 │  Idempotency                        │
 │  History and synchronization        │
 │  Delivery and read state            │
 └─────────┬─────────────────┬─────────┘
           │                 │
 ┌─────────▼────────┐ ┌──────▼─────────┐
 │    PostgreSQL    │ │     Redis      │
 ├──────────────────┤ ├────────────────┤
 │ Messages         │ │ Presence       │
 │ Recipient state  │ │ Routing        │
 │ Sync cursors     │ │ Caching        │
 │ Durable outbox   │ │ Event fanout   │
 └─────────┬────────┘ └────────────────┘
           │
 ┌─────────▼───────────────────────────┐
 │       Independent Workers          │
 ├─────────────────────────────────────┤
 │  Message distribution              │
 │  Push notifications                │
 │  Retry and recovery                │
 │  Conversation projections          │
 │  Maintenance and cleanup           │
 └─────────────────────────────────────┘

PostgreSQL becomes the authoritative backend record of accepted messages and outstanding delivery work. Redis accelerates communication and caching. Redis loss must remain recoverable from durable storage.

The mobile database becomes the authoritative source for conversation UI state.

Use a modular backend with independently runnable gateways and workers. Defer additional messaging infrastructure such as Kafka until benchmarks demonstrate a requirement.

## 4. Rebuild Android and iOS messaging delivery

### Shared messaging engine

Create a Kotlin Multiplatform messaging engine shared between Android and iOS.

Move the following responsibilities out of chat ViewModels:

- Outgoing message preparation and execution.
- Encryption preparation.
- Persistent retry handling.
- Incoming message processing.
- Database persistence.
- Message synchronization.
- Receipt management.
- Attachment submission and recovery.
- Connection lifecycle management.

The engine runs within the authenticated application lifecycle. Conversation screens observe database-backed state and submit operations through the engine.

### Durable outgoing messages

Implement a persistent, account-scoped outbox.

When the user presses Send:

1. Generate a stable client message ID.
2. Persist the outgoing message and submission intent in one local transaction.
3. Display the pending message from local storage.
4. Prepare encryption and attachment dependencies.
5. Submit the operation when connectivity and credentials allow.
6. Retain the operation until the backend confirms durable acceptance.
7. Atomically reconcile the server message ID and remove completed work.

Protect locally staged content using platform-backed secure storage and existing account protections. Preserve account and encryption-key ownership across retries.

A message requiring unavailable encryption information remains visibly pending. The engine retrieves the necessary information when available.

### Message lifecycle

| State | Behavior |
|---|---|
| PENDING | Safely persisted locally |
| PREPARING | Preparing encryption or attachment dependencies |
| SENDING | Transmission in progress |
| AWAITING_ACK | Waiting for durable backend confirmation |
| SENT | Backend acceptance confirmed |
| DELIVERED | First recipient device has persisted the message |
| READ | Recipient has viewed the message |
| FAILED | Permanent rejection or action required |
| CANCELLED | Sender canceled a pending operation |

Ensure state transitions are monotonic and tolerate duplicate or out-of-order events.

### Retry and recovery

- Eliminate Android's immediate-send bypass for durable messaging operations.
- Remove retry-count-based deletion of pending messages.
- Use exponential backoff with randomized jitter and a capped delay.
- Resume outstanding work after connectivity restoration, application restart, and authenticated session recovery.
- Preserve the original client message ID across all retries.
- Distinguish temporary connectivity failures from permanent authorization, membership, blocking, or invalid-content failures.
- Provide visible retry, cancel, and failure information.
- Apply bounded concurrency and preserve conversation ordering.

Use Android WorkManager for persistent background recovery. Use appropriate iOS background execution and transfer APIs alongside foreground recovery. Persist all unfinished work so operating-system suspension cannot erase it.

### Attachments and voice messages

Unify text, images, videos, voice recordings, and shared-content delivery under the same reliable submission lifecycle.

Persist staged files, upload progress, operation IDs, successful upload results, and final message submission state.

Recover interrupted uploads and reuse successful uploads when message transmission fails. Release staged files only after successful handoff or explicit cancellation.

## 5. Rebuild backend message acceptance and distribution

### Transactional message acceptance

Implement one canonical message acceptance service for private and group messages.

Each accepted submission performs a database transaction containing:

- Idempotency validation.
- Canonical message persistence.
- Conversation ordering information.
- Required delivery records or durable group distribution instructions.
- Durable asynchronous work records.

Return the sender's acceptance acknowledgment immediately after the transaction commits.

Move nonessential work outside this transaction, including push notifications, expensive conversation updates, and live recipient distribution.

Duplicate submissions return the original message ID and confirmation without creating another logical message.

### Durable asynchronous processing

Replace destructive queue consumption for critical messaging work with a PostgreSQL transactional outbox.

Workers will:

- Claim bounded batches using database locking and expiring leases.
- Process operations idempotently.
- Record successful completion.
- Retry transient failures with backoff.
- Recover abandoned operations after worker crashes.
- Expose permanently failing work for investigation and controlled replay.

Keep message acceptance independent of temporary Redis and notification-service outages.

### Group messaging

Eliminate competing writes between socket handlers and background workers.

- Establish a single owner for canonical group message creation.
- Capture the authorized audience and membership version during acceptance.
- Process delivery records in efficient batches.
- Revalidate authorization before distributing sensitive content.
- Replace per-member Redis membership checks with bounded batch validation.
- Maintain recipient-specific encryption and delivery state.
- Preserve existing public-room expiration policies.

A worker restart or repeated distribution job must produce the same logical recipient records.

## 6. Reliable incoming delivery and synchronization

### Application-wide incoming processing

Process incoming messages independently of conversation visibility.

Incoming message
        │
        ▼
Validate identity and destination
        │
        ▼
Persist message or recoverable encrypted payload
        │
        ▼
Commit local transaction
        │
        ▼
Queue delivery acknowledgment
        │
        ▼
Update conversation UI and notification state

Replace the persistent seen-ID cache as the correctness mechanism with database uniqueness constraints and transactional upserts.

A duplicate message may be acknowledged only when the corresponding durable local record exists.

### Delivery and read receipts

Remove the behavior that marks outstanding messages delivered and read simply because a conversation was opened or a group was joined.

Implement separate guarantees:

- Sent requires backend database commitment.
- Delivered requires durable storage on the first recipient device.
- Read requires appropriate conversation visibility and message viewing.

Persist outstanding receipts locally, batch them, and replay them after reconnecting.

Separate unread counts from undelivered counts so background message ingestion doesn't incorrectly clear unread indicators.

### Incremental synchronization

Introduce versioned synchronization APIs with stable server ordering and opaque continuation cursors.

Support:

- Initial conversation synchronization.
- Incremental changes since the last durable cursor.
- Bounded pagination.
- Missed-message recovery.
- Delivery and read-state reconciliation.
- Deletion and reaction updates.
- Multi-device history synchronization.

Advance local synchronization cursors only after successfully committing their associated changes.

Replace timestamp-only history pagination with deterministic ordering using timestamp and a unique tie-breaker.

Run synchronization on authentication, reconnect, foreground resume, detected sequence gaps, and explicit refresh. Avoid downloading complete conversation histories during routine reconnects.

## 7. Backend performance and scalability optimization

### Database

- Replace full inbox scans with indexed, bounded queries and maintained conversation summaries.
- Add composite and partial indexes for pending delivery, history pagination, synchronization, and worker claims.
- Verify indexes using PostgreSQL execution plans.
- Use bulk inserts and updates for group distribution and receipts.
- Eliminate redundant repository queries and unnecessary commits.
- Configure connection-pool limits based on measured database capacity.
- Move legacy Redis-to-SQL hydration out of frequent request paths after verified backfill.

### Redis

- Pipeline related commands.
- Eliminate repeated per-member network round trips.
- Cache frequently requested conversation and membership information with explicit invalidation.
- Coordinate presence and socket routing across instances.
- Prevent cache outages from blocking durable message acceptance.

### Real-time server

Replace the existing Eventlet-dependent runtime with a tested, supported deployment configuration.

Initially benchmark Flask-SocketIO's threaded WebSocket deployment with bounded worker resources and compare it against the existing runtime. Validate the selected configuration under the full workload before switching production.

Enable independently scalable gateway instances behind Nginx with appropriate session affinity and shared Redis coordination. Remove dependence on process-local socket maps for cross-instance delivery.

Separate background schedulers and maintenance jobs from gateway instances to prevent duplicate execution.

### Reduce unnecessary traffic

- Batch delivery and read receipts.
- Coalesce conversation-list changes.
- Debounce typing indicators.
- Avoid redundant presence broadcasts.
- Introduce reconnect jitter.
- Apply backpressure to expensive operations.
- Limit media-processing concurrency separately from text messaging.

Prioritize durable chat operations over disposable presence and typing events during overload.

## 8. Observability and operational reliability

Add structured metrics, logs, and correlation identifiers spanning the entire message lifecycle.

Track:

- Message acceptance and delivery latency.
- Pending messages and oldest outstanding operation.
- Retry counts and acknowledgment timeouts.
- Duplicate submission rates.
- Synchronization failures and backlog.
- Database and Redis performance.
- Gateway connection counts.
- Worker throughput and abandoned jobs.
- Group distribution completion.
- Push notification failures.

Remove message payloads, plaintext content, encryption material, and sensitive credentials from diagnostic logs.

Provide operational dashboards, health checks, alerts, and recovery procedures for stalled delivery, database saturation, worker failure, and growing queues.

## 9. Testing and acceptance criteria

### Reliability testing

| Scenario | Required result |
|---|---|
| Immediately leave chat after Send | Message remains recoverable and is eventually sent |
| Kill application after local acceptance | Message survives restart |
| Disable internet while sending | Automatic recovery without duplication |
| Recipient remains offline for days | Message remains available |
| Both participants offline | Delivery resumes when connectivity permits |
| Lose server acknowledgment | Same operation safely retries |
| Restart backend during submission | Accepted messages remain durable |
| Restart Redis | Durable messages and outstanding work recover |
| Kill background worker mid-operation | Abandoned work is reclaimed |
| Fail local database write | No false delivery acknowledgment |
| Receive duplicate socket events | One visible message |
| Open conversation during synchronization | No premature read receipts |
| Disconnect during attachment upload | Submission remains recoverable |
| Reconnect with thousands of pending messages | Complete bounded synchronization |
| Change group membership during distribution | No unauthorized delivery |
| Log out and change accounts | No cross-account message replay |

Run automated common Kotlin tests, Android instrumentation tests, iOS simulator/device tests, backend integration tests, and two-device end-to-end messaging scenarios.

### Performance testing

Validate the target workload with:

- A 30-minute sustained mixed workload.
- A two-hour stability test.
- Repeated short traffic bursts.
- Simultaneous reconnect storms.
- Large offline backlogs.
- Active group conversations of increasing membership.
- Concurrent attachment uploads.
- Database, Redis, and worker failure injection.

Reconcile submitted client IDs, canonical backend records, and recipient records after each test. Measure tail latency, errors, resource saturation, and recovery time.

Publish a capacity report identifying the maximum verified workload, remaining bottlenecks, and minimum infrastructure demonstrated to meet the target.

## 10. Migration and rollout

Implement the redesign in independently verifiable stages.

| Phase | Deliverable |
|---|---|
| 1 | Baseline profiling, reproducible load tests, and instrumentation |
| 2 | Transactional backend acceptance and durable worker processing |
| 3 | Shared Android and iOS persistent messaging engine |
| 4 | Reliable incoming processing, receipts, and incremental synchronization |
| 5 | Attachment recovery and group distribution redesign |
| 6 | Database, Redis, gateway, and deployment optimization |
| 7 | End-to-end failure testing and capacity validation |
| 8 | Controlled rollout and retirement of obsolete delivery paths |

Use additive database migrations, versioned protocol changes, feature flags, and backward-compatible server handlers during migration.

Preserve existing conversation history, encryption keys, message identifiers, attachments, and outstanding recoverable submissions.

Backfill existing records and verify consistency before enabling the new delivery system. Keep rollback available without discarding newly accepted messages.

### Completion criteria

The redesign is complete when:

- Android and iOS provide equivalent delivery guarantees.
- Leaving a conversation cannot cancel an accepted message.
- Temporary connectivity failures cannot silently discard messages.
- Offline recipients reliably recover outstanding messages.
- Delivery and read receipts accurately reflect recipient state.
- Duplicate retries do not produce duplicate visible messages.
- Server and worker restarts preserve accepted work.
- The agreed performance targets are demonstrated through repeatable load tests, or any infrastructure shortfall is quantified with a verified scaling recommendation.

The implementation should deliver a maintainable, measurable messaging architecture capable of growing beyond the initial 1,000-connection target without requiring another fundamental redesign.

---

# Current implementation handoff

## Checkpoint L • current handoff • 2026-12-20

See the final section of MESSAGING_PROGRESS.md and MESSAGING_NEXT_CHAT.md. The following F and B snapshots are retained for historical context only. G through L supersede the corresponding earlier tasks and measurements.

## Historical Checkpoint F • 2026-12-20 08:10 UTC • supersedes A–E

**Historical F instructions, superseded by L.** The user requested a new-chat handoff during implementation. Roughly 60% of engineering work is implemented, 40% remains. This is a judgment call, not a measured acceptance percentage. Keep all eight phase checkboxes open. Neither repository has a new commit. Backend HEAD 3b5374b and mobile HEAD 4ab8041. No live operations. Preserve both dirty trees including untracked files. Do not execute prior editing scripts from /tmp.

### Immediate actions, in order

1. **Check the soak before starting any replacement.** The original Checkpoint B run ended without a final result. The replacement is a frozen Checkpoint D copy in /tmp/dinoCsoak.OXjXpx (path also in /tmp/dinoCsoak-path), old exec session 60836, loopback port 41911. External worker, Werkzeug threading, PostgreSQL/Redis, 1,000 WebSocket clients, 100 rotating senders, groups of 5, 36,000 submissions at 20/s. Traffic began 07:53:10 UTC, nominal end 08:23:10 UTC plus drain and cleanup. At 08:10 UTC there were still connections, no final JSON, and **28 SQLAlchemy QueuePool timeouts** at get_by_username in reject_unavailable_sender (22 private, 6 group), pool 5 + 10 overflow, 30s timeout. Disconnect-related group presence warnings also appeared. The host was concurrently running builds, an emulator and other tests. Cause not isolated. A result with these errors cannot pass. Inspect before increasing pool sizes. Determine why connections dropped, measure connection hold times, handle disconnect/reconnect work, transient send errors and DB backpressure. In particular check worker/gateway external work inside transactions. Current checkout has later lease, publication and push changes absent from the frozen build.
2. **Check emulator-5574 only.** Old task emulator had disconnected. Restarted same disposable DinoMessaging API 37 AVD read-only, no KVM, session 13445, log /tmp/dinoCavd. Boot watchdog killed system_server at least twice. After checking ro.boot.qemu.avd_name == DinoMessaging, extended only this read-only emulator's global system_server_watchdog_timeout_ms to 600000. At 08:10 UTC zygote running but sys.boot_completed still blank. A passive watcher (session 19862) writes /tmp/dinoCboot. No instrumentation has run. Other attached emulators 5554 and 5556 are off limits. Use explicitly scoped adb install and am instrument after building fresh debug and test APKs. Do not target all connected devices. Stop only the verified disposable AVD when finished. No Xcode/Swift on this host.
3. Continue code changes. The last completed build /tmp/dinoC6 includes the new receipt routing and iOS-shared ownership changes. **TextSubmission is tested.** Do not redo Checkpoint B's initial build or baseline. Test any further edits. The next unimplemented backend work was distributed SID eviction and disconnect, pipelined presence refresh, and separating expiry/maintenance schedulers. Redis connection tokens already store instance:sid with expiring owner keys in app/socket_events.py. Validate ownership and expiry before using any remote SID. Installed python-socketio PubSubManager supports remote leave_room and disconnect. No changes were made to this routing yet.

### Verification at this stop

- [x] Latest exact mobile command from B passed 114 desktop/common and 53 Android JVM tests with zero failures, errors or skips. androidApp:assembleDebugAndroidTest succeeded. Room v16, composer preservation, real crypto/reopen, stale owner and key, private wire reuse, group reply decryption, ordering across retries, bounded projection, racing edits/tombstones, read before socket arrival and attachment draft changes are included. These are JVM results. No emulator, iOS compilation, end-to-end UI or native DI parity claim.
- [x] Socket suite passed 58 tests. Full backend discovery /tmp/dinoCfull ran 286 with seven failures and four errors. The exact test-name set matches /tmp/oldreg from unchanged baseline (registration, public-key fixtures, referrals, daily selection and disguised SVG). Do not conceal these or claim a green suite. PostgreSQL integration /tmp/dinoCpg2 passed, including repeated migration/index installation and 2,500-message offline backlog. Only the history and dirty feed queries have captured EXPLAIN evidence. Re-run after further relevant changes.
- [x] Added --gunicorn --external-worker mode and ran a separate short production-server smoke on the latest worker. benchmarks/gunicorn-worker.jsonl has 100 connections, 100 distinct senders, 200 messages at 20/s, five-member group, 68.48/240.72 ms acceptance/delivery p95, all ACKed and reconciled with no missing, unexpected or duplicate rows or wire events. This was concurrent with the longer run. No sustainable capacity, visible UI deduplication or VPS conclusions.
- [x] New client receipt routing selects v2 for locally stored rows and sends only the remainder to legacy handlers. The Room transaction can queue a visible history row before the socket arrival. An invalid sync cursor can reset only its matching stored value. New iOS file protection and background execution changes still require macOS validation.

### Remaining work beyond immediate triage

- [ ] Complete mobile engine lifecycle. Exercise actual Android transport/Koin and shared gateway with real encrypted submissions, storage failures, auth renewal, stale callbacks, cancellation and restart. Remove remaining Android runBlocking and synchronized I/O. Bound concurrency across independent conversations. Verify missing keys and permanent failures produce appropriate visible controls. Private wire cache needs recipient key rotation policy. Group wire is regenerated for current audience. Review missing owner keys, public plaintext staging, delayed group ACK/history, shared posts and stable IDs across every path.
- [ ] Validate account-scoped encrypted inbox projection into existing legacy chat tables on real devices, including pending and ACK reconciliation, duplicate socket/history events, reaction removals, read state, revocation, deleted-before-arrival, public TTL and account switches during writes. Fix starvation when 50 unprojectable rows block progress, decryption fallback handling, malformed or missing-key pages, reconnect/gaps, account name reuse, notifications and conversation summaries. Make receipt replay durable through outages and prevent legacy double sends in all paths.
- [ ] Attachments use encrypted local drafts before peer lookup, with upload checkpoints. Continue protected file staging, transient auth recovery versus explicit logout, media session changes, stale-key handling, voice/shared content, streaming and upload progress, WorkManager cancellation tests. Implement native iOS background URLSession transfers and test suspension, expiration, foreground recovery and file protection on an authorized Mac. Swift/iOS sources have not been compiled here.
- [ ] Backend work includes the pool incident, distributed routing and scheduler separation above, authoritative acceptance across remaining legacy service paths, membership/key races, push execution after Redis enqueue, controlled cleanup, unread summaries, coalescing, rate limits, privacy-safe telemetry and dashboards. messaging_operations.py defaults to aggregate health and has explicit --retry-failed JOB_ID. No production execution. Verify Redis ZADD GT compatibility on target. Keep DURABLE_MESSAGING, MESSAGING_SYNC_V2 and MESSAGING_BACKFILL_VERIFIED off by default. Validate migrations, verified backfill, rollback and old queue draining on disposable snapshots only.
- [ ] Execute all original reliability cases and target tests on final code, including 30-minute and two-hour runs, bursts, storms, uploads, group scaling, database/Redis/worker failure injection, Android and iOS devices and two-device visible state. Publish a capacity report only from measured evidence. No live deployment, live load or destructive migration.

### Exact additional checks

From the workspace root, no production environment or credentials are required.

```bash
date -u
ss -ltn | grep -E ':(41911|5574) '
tail -1 /tmp/dinoCsoak-result
grep -c 'sqlalchemy.exc.TimeoutError' /tmp/dinoCsoak-log
cat /tmp/dinoCboot
HOME=/tmp/dinoandroid "$HOME/Android/Sdk/platform-tools/adb" -s emulator-5574 shell 'getprop ro.boot.qemu.avd_name; getprop sys.boot_completed'
```

If a final JSON object exists, validate totals, losses, recipient IDs, duplicates, pending work and error logs before saving just the sanitized JSON in benchmarks. Missing /tmp files after a session change are not evidence of success. Keep the dated incident record above. Use Checkpoint B's mobile command with :androidApp:assembleDebug added when preparing instrumentation. After verifying the disposable device and installing the matched APKs, use adb -s emulator-5574 shell am instrument -w -e class com.dino.message.chatfeature.data.db.ChatStorageRegressionTest com.sec.message.test/androidx.test.runner.AndroidJUnitRunner. Verify installed instrumentation names first.

From backend/Dino_backend, after the environment setup in Checkpoint B, the new short workload command is

```bash
.venv312/bin/python -m tests.benchmark_messaging --external-worker --gunicorn --users 100 --group 5 --messages 200 --rate 20
```

The previous long workload used --external-worker --users 1000 --group 5 --messages 36000 --rate 20 without --gunicorn. It is not a comparable final benchmark. Do not start another until the current run is accounted for.

# Historical handoff from the first session

The following snapshot is retained for earlier implementation details and commands. Follow Checkpoint L and the latest progress ledger for current status. The old resume instructions have been superseded.

## Checkpoint B, 2026-12-20

The working tree is the deliverable in progress. Both nested Git repositories were clean before the work. Neither has a new commit. Backend HEAD was 3b5374b and mobile HEAD was 4ab8041. Preserve all modified AND untracked files. Use git status --short and git diff in each nested checkout. The root is not a Git repository. The iOS app is under android/Dino_app/iosApp and its Kotlin code is under composeApp/src/iosMain. Avoid unrelated credentials, deployment directories and real account data.

The last verbal estimate was approximately half implemented. This is a rough engineering estimate, not a measured acceptance percentage. No phase has passed all of its production gates. No live access, deployment or destructive migration took place. Keep DURABLE_MESSAGING and MESSAGING_SYNC_V2 off by default. The legacy path is still reachable and retains the old race.

### Resume here first

1. **The final change has NOT been compiled or tested.** I added commonMain TextSubmission.kt with TextSubmission.stage and TextPreparer, wired both gateways, Android CoreKoinModule and SignedInFeatures, and changed private and group text sends in both ViewModels and the private composer. The intermediate file /tmp/preparation.py has already been applied. Do not run that script again. Run the mobile command below before making assumptions. Fix compilation, runtime DI and protocol errors. Add tests that encrypt using the existing crypto, reopen the local draft after restart, recover missing recipient/group keys, and check no _local_* field reaches the socket. Verify group replies and sender history remain decryptable. Exercise both transport implementations with matching and mismatched accounts and keys.
2. Check /tmp/soak-result and /tmp/soak-log before starting any equivalent job. A 36,000-message, 20/s, 1,000-connection, five-member-group external-worker run began its traffic at 07:26:23 UTC on 2026-12-20. Expected end around 07:56:23 UTC plus cleanup. It was still running around 07:41 UTC. The process used a frozen /tmp/dinosoak copy from before the later v2 sync and receipt work. Old exec session 22330 may be inaccessible after a new chat. If a valid final JSON line exists, save it in benchmarks and reconcile. An absent final result is not a pass. Do not duplicate a running workload. The environment may stop background processes at turn end or discard /tmp.
3. Check emulator-5574, a new disposable Android API 37 software emulator started for this task, with no /dev/kvm. It reached adb shell and zygote, but sys.boot_completed was still blank at last check. Never use a user's personal device or AVD for these tests. Inspect /tmp/avdl2. If ready, run isolated Android instrumentation. No device tests have run. After testing, stop only this disposable emulator. No Xcode or Swift on this Linux host. Gradle explicitly disables iosSimulatorArm64Test here. Obtain a macOS simulator/device run through an available authorized environment before claiming parity.
4. Address correctness risks below before expanding or enabling the system. Continue coding and testing, updating this ledger after each checkpoint. Do not spend a session recreating existing scaffolding.

### Implemented and exercised to date

- [x] Traced the original race, cache work, local routing and Android send bypass. A previous report described a ten-user incident. The cause was never demonstrated. The original deployed worker count and VPS logs were not independently verified here.
- [x] tests/benchmark_messaging.py launches private temporary PostgreSQL and Redis and real loopback Socket.IO WebSockets, disposable accounts, mixed private/group sends, basic SQL counts and aggregate time, pool peak, gateway CPU/RSS, Redis commands/misses, sender and recipient p95, and partial ID reconciliation. tests/requirements-benchmark.txt contains extras. Raw results are in benchmarks/eventlet-baseline.jsonl, threaded-inprocess.jsonl and threaded-worker.jsonl.
- [x] Short sweeps of 50 sends at 20/s per tier reached 10, 25, 50, 100, 250, 500, 1000 on both paths. At 1,000 the old Eventlet run had 3992.59/3889.97 ms acceptance/delivery p95, new threaded in-process worker 50.57/130.66 ms. At 25 and 50 the new path exceeded 300 ms acceptance. Separate Redis worker at 100 users and 200 sends had 18.58/65.75 ms p95. Short runs recorded zero missing expected events, lost ACKed rows or duplicate wire events. These are exploratory runs, with concurrent builds and different host load. They do not prove capacity, visible UI deduplication, or VPS performance. Threaded tests used Werkzeug, not production Gunicorn. The original two sweeps used sender index n modulo min(100, group size or users). The harness now rotates group senders and private senders separately. Restore the original selection as an option for exact comparison.
- [x] app/services/durable_messaging.py, MessageDispatch, app/socket_events.py, message_service.py and run_message_worker.py provide flag-gated SQL acceptance, idempotency, recipient records/key material in one transaction, post-commit ACKs, bounded leased claims with SKIP LOCKED, fencing and jittered retries, per-user room publication and group authorization checks. Standalone worker uses Flask without app schema/timer startup and publishes through the Socket.IO Redis queue. Worker still delegates push enqueue to the existing system. Runtime selection via SOCKETIO_ASYNC_MODE=threading, and MESSAGING_PROCESS=gateway suppresses three periodic jobs.
- [x] Added viewer-bound history keysets with legacy next_before compatibility, SQL unread/undelivered separation on the durable path, socket receipts_v2, per-account changed-message feed over sync_v2/changes_v2 and GET /api/messages/v2/sync. PostgreSQL migration migrations/messaging_sync_v2.sql and migrate_messaging_sync.py add dirty-ID capture and batched backfill. app/services/message_sync.py numbers committed rows per account under an advisory lock, hydrates authorized current state and tombstones. Test ran on a disposable PostgreSQL cluster including concurrent duplicate submissions, repeated installation, reactions, receipt state, deletion, membership removal and invalid cursor owner. No production migration was run.
- [x] Corrected the legacy helper migrate_chat_message_persistence.py to parse the actual three-part group Redis keys, scan lists/hashes, avoid overwriting existing canonical rows, preserve keys and verify. Defaults to verification, --apply is for an authorized snapshot only. One new FakeRedis backfill test passed. More edge cases remain.
- [x] Android AppSocketManager now persists before sending and holds private/group submissions until matching acceptance. Account-scoped queue restoration, WorkManager MessageRecoveryWorker, key checks, unlimited durable retry and jitter, rejection tracking, and shared gateway changes. New Room v15 schema, entity/DAO/store and 14→15 migration add encrypted inbox, receipt state, sync cursor, and submission projection. Queue insert and projection, ACK mapping and deletion, and page plus cursor each have transactional Room methods. Shared SubmissionControls shows pending/failure status and actions. Screen read requests use visible lazy-list keys. Removed private seen-cache shortcut and group write-error swallowing. History clients accept new signed cursor and old timestamps.
- [x] Common MessageInbox handles live and pending encrypted events outside chat, retries pending receipt batches and pages sync for capable servers. Room tests cover reopen, duplicates, account scope, late delivery confirmations, stale cursors and atomic queue state. Android media retries transient message failures beyond seven tries, preserves the existing successful upload handoff, and common foreground media replay now checkpoints upload results. SignedInFeatures waits for queue drain during the existing iOS background recovery callback. Native iOS transfer APIs were not implemented.
- [x] Last successful mobile run /tmp/k6 BEFORE TextSubmission changes built instrumentation APK and passed 109 desktop/common tests and 53 Android JVM tests, no failures or skips. Initial backend full discovery ran 276 tests with 7 failures and 4 errors. All 11 reproduced on the unchanged backend snapshot in /tmp/dinobase, see /tmp/testslog and /tmp/oldreg. Failures involve registration/public-key access, referral, daily selection and disguised SVG handling. Recheck full discovery on final code. A later socket run passed 53 including five new cases (/tmp/socktests), then all six durable cases passed after adding backfill coverage (/tmp/du2). The standalone PostgreSQL test passed (/tmp/pgt). Do not combine counts from different runs into a claimed final suite.

### Outstanding implementation and risks, in priority order

- [ ] **Send integrity.** Last draft code uses the sender's existing public key to encrypt local text and previews before destination encryption. Verify self-key readiness, offline behavior, original sender identity at every suspend boundary, and safe handling of no local key. Current UI can clear the draft before persistence succeeds. Eliminate that loss window, move remaining ViewModel preparation to an authenticated application scope, use serial per-conversation scheduling with bounded parallelism, avoid network/crypto while holding SharedRealtimeGateway's mutex or blocking Android main with runBlocking, cache a prepared encrypted wire payload durably and reuse it across retries. The current draft path re-fetches keys and re-encrypts on retry. Do not send local-only fields to legacy servers. Review public-room plaintext staging, unsupported keys and group membership changes. Enforce monotonic lifecycle and granular operation-specific controls. Ensure ACKed group sends appear for the sender without relying on the worker echo. Remove duplicate private in-memory pending rows only after reconciling persisted IDs.
- [ ] **Reliability and failure handling.** Correlate all permanent server errors to client ID and scope. Private blocked/validation responses still lack correlation. Distinguish auth refresh, missing key and permanent rejection. Test storage failures, account switching during callbacks, deletion races, stale keys, media session changes, queue limits, and WorkManager cancellation. Paused rows, legacy queued entries lacking projection and account changes need recovery tests. Android failure handling has asynchronous DB writes that need fencing and exception handling. Align timeout/backoff across both transports. Test the latest code after changes.
- [ ] **Incoming and sync.** Finish projecting the encrypted inbox into the actual chat databases, visible rows, receipts, deletion/reaction state, conversation lists and notifications. The new inbox is a durable staging layer and its arrivals query is not yet a full UI source. Deduplicate conflicting socket/history paths. Current view code can still emit legacy receipts alongside v2. Handle read-before-stage, malformed data, account/session boundaries, invalid cursor recovery, reconnect/foreground/gaps, migration secrets, retention, attachments and public expiry. Prevent repeated pending-page broadcasts per ACK batch. Verify server membership/account identity at every new event. Test large backlogs, concurrent edits and deletions, missed ACKs and multi-device state. Check per-account same-name reuse and omitted legacy encrypted-key cases.
- [ ] **Attachments.** Complete durable staging before peer-key preparation, encrypted/protected storage and file ownership, upload progress and recovery, voice and shared posts. Review session invalidation purges and stale key handling. Avoid deleting recoverable media on a transient auth failure. Add iOS background URLSession transfers, suspension tests and retry scheduling. Existing BGTask and foreground hooks are partial. Verify public room expiration and authorization during delayed group fanout.
- [ ] **Backend.** Ensure PostgreSQL ownership across all submission paths including existing application services. Harden membership snapshots, prevent missing-key partial audience acceptance, avoid per-user external work within held SQL transactions, tune lease renewal/fencing and ordering, push failure persistence, controlled replay and cleanup. Redis outages and socket coordinator failures still need injection. Add post-backfill hydration switch, indexes and EXPLAIN evidence, bounded unread summaries, pooling based on measurement, cross-instance presence/routing, Nginx affinity, production threaded WSGI benchmark and dedicated schedulers. Protect credentials, payloads and keys throughout logging, add correlated metrics, dashboards, health probes, alerting and recovery procedures.
- [ ] **Verification and rollout.** Execute all original reliability cases and performance scenarios. Run 30-minute and two-hour tests against the final implementation, repeat bursts, storms, uploads, group scaling and failure injection. Add per-recipient canonical ID reconciliation and end-device visibility assertions. Measure event-loop delay, network, transactions, locks, slow queries, Redis latency, queue age and worker failures. Report measured host constraints and sustainable capacity. Do not infer VPS capacity from these local development numbers. Verify additive migrations, backfill, rollback, rollout flags and legacy-drain procedures on disposable copies. No switch, destructive migration or live load without approval.

### Commands and environment

From /home/i_am_new/Projects/DinoSocial/android/Dino_app the last good build command was

```bash
JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4" ANDROID_USER_HOME=/tmp/dinoandroid JAVA_HOME="$HOME/.jdks/jbr-21.0.11" GRADLE_USER_HOME=/tmp/dinogradle bash gradlew --offline --max-workers=2 -Pkotlin.compiler.execution.strategy=in-process '-Dorg.gradle.jvmargs=-Xmx4g -XX:ActiveProcessorCount=4' :composeApp:desktopTest :androidApp:testDebugUnitTest :androidApp:assembleDebugAndroidTest
```

If /tmp/dinogradle is gone, copy the existing ~/.gradle/caches and ~/.gradle/wrapper into a new writable Gradle home. The original home is read-only. Avoid relying on stale APK outputs. For the disposable emulator only, use ANDROID_HOME=$HOME/Android/Sdk, ANDROID_AVD_HOME=$PWD/.gradle/dinoavd, ANDROID_USER_HOME=/tmp/dinoandroid, ANDROID_EMULATOR_HOME=/tmp/dinoandroid, and HOME=/tmp/dinoandroid for adb only. Check adb -s emulator-5574 shell getprop sys.boot_completed and use ANDROID_SERIAL=emulator-5574 for a scoped test run. The old emulator exec session was 7746. Use the same Android SDK, not a real phone.

From /home/i_am_new/Projects/DinoSocial/backend/Dino_backend

```bash
.venv312/bin/python -m unittest tests.test_message_socket
.venv312/bin/python -m unittest discover -s tests
mkdir -pm700 /tmp/dinorun
export XDG_RUNTIME_DIR=/tmp/dinorun PYTHONPATH=/tmp/dinopg
.venv312/bin/python -m tests.postgres_messaging
.venv312/bin/python -m tests.benchmark_messaging --external-worker --users 100 --group 5 --messages 200 --rate 20
```

The Python 3.12 environment exists in the checkout. Additional test-only packages were installed to /tmp/dinopg with UV_CACHE_DIR=/tmp/dino-uv uv pip install --target /tmp/dinopg --python .venv312/bin/python pgserver==0.1.4 platformdirs==4.3.6 aiohttp psutil requests websocket-client. Docker daemon was absent. redis-server is installed. Run each backend suite in a fresh process. Do not source production .env files. Do not copy fixture credentials or raw sensitive logs into reports. Only use the loopback benchmark or an explicitly authorized isolated environment.
