# Accord store: TiDB on dist-kv

- Author: Sunny Bains
- Status: in progress (2026-12-25; briefly superseded the same day, then
  reinstated: sql-rust is not used yet). Phases 1 and 2 done against an
  in-memory store; no live run yet.
- Branch: `local-hlc-oracle` on sunbains/tidb

## Summary

This fork replaces TiDB's Percolator storage driver with one built for Accord.
The driver speaks dist-kv's V3 API (`/distkv.v3.Kv/*`) directly. Accord orders
every transaction itself, so the driver needs:

- no timestamp oracle service (TSO);
- no prewrite, commit-secondary or lock-resolution phases;
- no `tikvpb` protocol;
- no compatibility path back to Percolator.

TiDB, md-server and dist-kv are each optimized for Accord. The fork keeps no
legacy protocol support.

## Accord's model and TiDB's

| TiDB concept | Percolator driver | Accord driver |
| --- | --- | --- |
| `start_ts` | PD TSO | the process HLC, in microseconds, as a snapshot **label** |
| snapshot read | `KvGet`/`KvScan` at `start_ts`, resolving locks | V3 `Execute` with field 7 `at` = (`start_ts` µs, node `u32::MAX`). A replica answers once it has closed through the label. |
| buffered writes | client-go `MemDB` | the driver's own buffer (`membuffer.go`): client-go exports `MemDB` only as an alias with no constructor outside the Percolator transaction |
| commit | prewrite primary and secondaries, TSO `commit_ts`, commit | one V3 `Execute` carrying every write and its guards. Accord's `executeAt` is the version; the client never chooses it. |
| conflict detection (SI) | write-write locks | an `Unchanged{key, since}` guard on every written key, where `since` is the 40-byte `snapshot` token from the transaction's first snapshot read reply (the server's encoding of what that read could see; never built by the client). A failed guard is a write conflict. |
| `SELECT … FOR UPDATE`, `LockKeys` | pessimistic locks | the locked keys join the guard set: the commit fails if any changed since the snapshot |
| `commit_ts` | TSO | the reply's `commit` timestamp, converted from µs and observed into the HLC |
| async commit, 1PC | optimizations | inherent: every commit is one decision |
| lock resolution, TTL heartbeats | required | none: nothing is ever left locked |
| coprocessor | pushed to TiKV | executed inside TiDB over V3 snapshot scans with unistore's handler. Pushdown to dist-kv query graphs comes later. |

### Timestamps

The process HLC (`pkg/store/hlcclock`) counts microseconds, the unit of
dist-kv's HLC. A reading `u` is encoded in TSO form as
`(u / 1000) << 18 | u % 1000`. The logical part stays below 1000, so the two
forms convert exactly and without loss. The physical part is still
milliseconds, so the rest of TiDB (GC lifetimes, `TIDB_PARSE_TSO`, TTL) reads
the timestamps unchanged.

- **Monotonic:** each reading is strictly greater than every earlier reading
  and every observed timestamp.
- **Read-your-writes:** after a commit at `executeAt = E`, the driver calls
  `Observe(E)`. Every later transaction in the process then starts above `E`
  and sees its own writes.
- **Clock skew:** dist-kv waits for closure through a label, so a clock running
  ahead costs latency and never correctness. A clock running behind reads an
  older snapshot, as a stale read would. Across processes, a client sees
  another process's commit once its own clock, or an observed reply, passes
  that commit's `executeAt`.

### Identity and retries

Each process needs a V3 client id that no other live process uses: dist-kv
deduplicates retries on (client, sequence), so a shared id could return one
process another's reply. md-server is to hand out fresh ids at start; until it
does, the store path names the id (`client=N`) and the driver refuses to guess
one. Each request's sequence
comes from the same HLC reading (time-like, as dist-kv recommends, which keeps transaction
ids near `executeAt` and on the fast path). An uncertain commit retries with
identical bytes, so it gets the original outcome or a definite refusal, never
a second execution.

## Components

1. `pkg/store/accord/wire`: V3 protobuf encoding and decoding, `Execute` over
   gRPC with a raw codec, the timestamp and token conversions, and the error
   codes.
2. `pkg/store/accord`: `kv.Storage` (`storage.go`), `kv.Transaction`
   (`txn.go`), `kv.Snapshot` (`snapshot.go`), the commit plan
   (`commit.go`), the write buffer (`membuffer.go`) and the oracle
   (`oracle.go`). Reads go to the router's `distkv.v3.Kv`, which places them;
   the driver keeps no region cache.
3. Coprocessor (`cop.go`): `kv.Client.Send` runs DAG, analyze and checksum
   requests in process with unistore's `cophandler`, over a `DBReader` whose
   `Source` hook reads dist-kv snapshots. Old-format rows convert to rowcodec
   on the way in; dist-kv keeps the bytes TiDB wrote.
4. Store registration (`driver.go`): `--store=distkv --path=router:port?client=N`.
   One router; metadata services (GC states, keyspaces, resource groups,
   global config) from md-server are not wired yet.

## Phases

1. Wire client, HLC in microseconds, unit tests against encoded fixtures. Done.
2. Snapshot, Transaction and Storage: bootstrap and DDL in a single TiDB. Done
   against the in-memory store (`sql_test.go`); the live run waits on dist-kv.
3. In-process coprocessor: `SELECT`, aggregation, `ANALYZE`, `ADMIN CHECK`.
   `SELECT` and aggregation pass in-memory; `ANALYZE` and `ADMIN CHECK` are
   untested.
4. GC: a safe point from dist-kv's closed timestamp and TiDB's oldest snapshot.
5. Multi-TiDB, and pushdown of plans to dist-kv query graphs.

## Specification

[`accord-store/AccordTxn.tla`](accord-store/AccordTxn.tla) models processes
with their own HLCs, a store that closes timestamps on its own cadence,
snapshot reads that wait for closure and return the label's position as the
token, and a commit as one Accord decision. That decision guards each written
key "unchanged since" the token and picks `executeAt` above the closed
timestamp and above every version of its keys.

| Property | Form | Meaning |
| --- | --- | --- |
| `SnapshotIsolation` | `[]` | Two committed transactions that write a common key do not overlap: one's `executeAt` is at or below the other's snapshot. |
| `ReadYourWrites` | `[]` | A process's open snapshot is above its last commit's `executeAt`. |
| `NoBackdating` | `[][…]_vars` | No commit lands at or below the closed timestamp. |
| `ClosedMonotone` | `[][…]_vars` | The closed timestamp only advances. |
| `CommitDecides` | `~>` | `reading ~> idle`: every started transaction is decided. |

**Fairness.** `WF(Close)`: dist-kv's Runtime-owned fence runs every 250 ms.
`WF(Read(p))`: a replica that has closed through the label answers.
`WF(Decide(p))`: the client resends identical bytes until a decided answer
(`wire.Client.Execute`). `Begin` and `Tick` are not assumed.

**Bounds.** Two processes, two keys, `MaxT = 5`, two transactions per
process. A decision with no free `executeAt` below `MaxT` is a bound refusal,
not system behavior.

**Results, TLC 1.7.4 on fry (2026-12-25):**

- The base model passes every property over 983,952 distinct states (depth 24).
- Without `Observe`, `ReadYourWrites` is violated.
- Without the guard, `SnapshotIsolation` is violated.
- Without `WF(Close)`, `CommitDecides` is violated.

**Correspondence:**

| Spec | Implementation | Test evidence |
| --- | --- | --- |
| `Begin` | `Store.Begin` → `newTxn` at `hlcclock.Now`; every label goes through `label()`, which maps `kv.MaxVersion` to the clock's reading | `TestTxnAtMaxVersionReadsThePresent` |
| `Read` | `snapshot.read`: `wire.Request{At: (label, u32::MAX)}`; the first reply's `Snapshot` is kept as the token | `TestSnapshotReadsAtTheLabel`, `TestBlindWriteTakesAPosition` |
| `Commit` | `planCommit` + `commit`: one request with every write and an `Unchanged{since: token}` guard per written and `FOR UPDATE` key | `TestCommitIsOneDecisionAndIsObserved` |
| `Conflict` | a failed guard: `kv.ErrWriteConflict` (retryable), or `kv.ErrKeyExists` for an absent guard; nothing written | `TestConcurrentWritersConflict`, `TestLockedReadAndUniquenessGuards`, `TestSQLWriteConflict` |
| `Observe` | `hlcclock.ObserveMicros(reply.Commit.HLC)`, refusing a timestamp beyond `MaxMicros` | `TestCommitIsOneDecisionAndIsObserved`, `TestRangeIsCheckedBeforeConversion` |
| `WF(Decide)` | `wire.Client.Execute`'s identical-bytes retry | `wire_test.go` |
| `WF(Read)` | a snapshot read blocks until dist-kv closes through the label; no client timer | live only |
| `SnapshotIsolation` | the written-key guard | mutant: dropping it fails four tests |
| `ReadYourWrites` | `Observe` before the next `Begin` | `TestTxnMergesBufferOverSnapshot` |

Beyond the model: the buffer's staging, savepoints and the union iterator are
TiDB mechanics with their own tests (`membuffer_test.go`, `txn_test.go`).

## Open

- Pessimistic locking without locks: `LockKeys` takes no lock; it adds the
  keys to the commit's guards and returns their start-label values, and
  `IsPessimistic` is false. A pessimistic-mode statement therefore learns of a
  conflict at commit, not at the lock. `tidb_txn_mode` is not changed yet.
- GC reclaims nothing yet. TiDB publishes its safe points to md-server
  (below), but dist-kv's V3 retention floor ignores them today: it derives
  the floor itself (closed timestamp, holds, command reclaim). dist-kv#538
  caps the floor per tenant at the chosen GC safe point. md-dkv-bridge will
  mirror md-server's per-keyspace safe point to dist-kv's manager with
  `UpdateGCSafePointV2`, the null keyspace going to the default tenant. Until
  then, a stale or AS OF read can be refused as too old (code 16, reported
  as `ErrTxnAbortedByGC`) when dist-kv's own floor passes it.
- Dropped tables: the store has no delete-range support, so DDL's emulator
  deletes a dropped table's keys at once. `RECOVER TABLE` and `FLASHBACK
  TABLE` cannot bring the rows back.
- Coprocessor rows report commit timestamp 0 (`_tidb_commit_ts` reads NULL):
  V3 rows carry no version.
- No etcd of its own: md-server is the PD, but it is an etcd client, not an
  etcd server. Multi-TiDB DDL ownership and schema sync use `etcd=`, the
  etcd behind md-server, until md-server serves them from md-meta.
- `SupportDeleteRange` is false and GC is phase 4.
## Done

- md-server is the store's PD (`pd=`): resource groups, keyspaces, GC
  states, placement and members. Client ids come from its durable
  `AllocID`, never reissued, as dist-kv requires (live on fry).
- Range reads page (dist-kv#530) at one label and are fetched lazily.
- Schema versions' commit timestamps come from V3 history reads.
- GC worker: with md-server as PD, `StartGCWorker` runs TiDB's GC worker.
  The store is a `kv.LockFreeStorage`: every commit is one Accord decision
  and leaves no locks, so the worker skips lock resolution, delete ranges and
  per-store concurrency. It only advances the txn and GC safe points through
  PD master's GC-states API. Safe points are TSO-shaped
  (`oracle.GoTimeToTS`, equal to `hlcclock.FromMicros` of the label), and
  dist-kv converts them with `ToMicros`. Long transactions behave as on TiDB
  master: past the txn safe point, a read fails with `ErrTxnAbortedByGC`.
- Snapshot-too-old: V3 code 16 (dist-kv#535) is reported as
  `ErrTxnAbortedByGC` and never resent at the same label.

- A transaction that writes before it reads anything takes its token from a
  snapshot read of its first written key at the label.

## Decided

- 2026-12-25: `since` is the reply's `snapshot` token, never a client-built
  encoding. The 40-byte layout is not a client contract: the HLC bits are split
  across msb and lsb with flags, and the token must sit at or above the
  ordered fence horizon. The snapshot read that yields it costs no Accord
  round (dist-kv, from its code).
