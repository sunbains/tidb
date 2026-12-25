# Accord store: TiDB on dist-kv

- Author: Sunny Bains
- Status: in progress (2026-12-25; briefly superseded the same day, then
  reinstated: sql-rust is not used yet)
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
| buffered writes | client-go `MemDB` | the same `MemDB`: a data structure, not a protocol |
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

Each process takes a fresh V3 client id at start, allocated through md-server,
so a restart never reuses an id with a lower sequence. Each request's sequence
comes from the same HLC reading (time-like, as dist-kv recommends, which keeps transaction
ids near `executeAt` and on the fast path). An uncertain commit retries with
identical bytes, so it gets the original outcome or a definite refusal, never
a second execution.

## Components

1. `pkg/store/accord/wire`: V3 protobuf encoding and decoding, `Execute` over
   gRPC with a raw codec, the timestamp and token conversions, and the error
   codes.
2. `pkg/store/accord`: `kv.Storage`, `kv.Transaction` and `kv.Snapshot` over
   the wire client. It reuses client-go's `MemDB` for the buffer. Reads go to
   the router's `distkv.v3.Kv`, which places them; the driver keeps no region
   cache.
3. Coprocessor: `kv.Client.Send` runs DAG, analyze and checksum requests in
   process over a snapshot range reader (unistore's `cophandler`).
4. Store registration: the `distkv://router[,router…]?pd=md-server` path
   selects the driver. md-server supplies the cluster's metadata services: GC
   states, keyspaces, resource groups and global config.

## Phases

1. Wire client, HLC in microseconds, unit tests against encoded fixtures.
2. Snapshot, Transaction and Storage: bootstrap and DDL in a single TiDB.
3. In-process coprocessor: `SELECT`, aggregation, `ANALYZE`, `ADMIN CHECK`.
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

**Correspondence (to fill in as phase 2 lands):**

| Spec | Implementation |
| --- | --- |
| `Begin` | `hlcclock.NowMicros` |
| `Read` | `wire.Request{At}` and the reply's `Snapshot` |
| `Commit` / `Conflict` | one `wire.Request` with `Unchanged` guards on the write set; `Matched` or `Failed` |
| `Observe` | `hlcclock.ObserveMicros(reply.Commit.HLC)` |
| `WF(Decide)` | `wire.Client.Execute`'s identical-bytes retry |

## Open

- Pessimistic locking without locks: guards give optimistic semantics. The
  driver defaults `tidb_txn_mode` to optimistic until dist-kv's lock-manager
  design lands.
- A transaction that writes before it reads anything has no reply token yet.
  It takes one from a snapshot read of its first written key at the label.

## Decided

- 2026-12-25: `since` is the reply's `snapshot` token, never a client-built
  encoding. The 40-byte layout is not a client contract: the HLC bits are split
  across msb and lsb with flags, and the token must sit at or above the
  ordered fence horizon. The snapshot read that yields it costs no Accord
  round (dist-kv, from its code).
