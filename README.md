# ra.mbt

[![MoonBit](https://github.com/jackalcooper/ra.mbt/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jackalcooper/ra.mbt/actions/workflows/ci.yml)

A MoonBit implementation of replicated state machines with fixed-membership
Multi-Raft. It runs on MoonBit's native async runtime with no external package
dependencies. The protocol and scheduler also run synchronously under a logical clock.

The design borrows the machine/effect split and shared WAL from
[RabbitMQ Ra](https://github.com/rabbitmq/ra) and the explicit completion boundary
from [etcd Raft](https://github.com/etcd-io/raft). The implementation, packet format
and WAL format are independent. There is no Erlang or OTP dependency.

## Run locally

CI uses the stable MoonBit toolchain and the Linux native target.

```sh
moon check --target native --deny-warn
moon test --target native
moon run cmd/example --target native
moon run cmd/bench --target native --release
```

The [KV example](cmd/example/main.mbt) commits a write, crashes the leader, elects
another leader and retries the request. The state machine deduplicates by application
request ID. The restarted replica catches up and all three states must agree.

| Package | Purpose |
| --- | --- |
| `jackalcooper/ra` | Protocol, machine callbacks, bounded group mailboxes and WAL codec |
| `jackalcooper/ra/sim` | Logical time, controllable packet delivery, crash and WAL replay |
| `jackalcooper/ra/runtime` | Linux native files, locks, sync, timers and framed TCP |
| `cmd/bench` | Three file-backed nodes and 1,000 independent Raft groups |

## Embed a state machine

Implement `Machine` for a state type. Supply a fresh initial value for each group and
replica. `apply(meta, command)` returns the new state, a string reply and an array of
string notifications. The metadata carries the group, log index and term. Keep apply,
snapshot and restore deterministic. Convert invalid client input into a deterministic
error result rather than raising after commit.

```moonbit
let cluster = @sim.Cluster::new([1, 2, 3], fn() { KV::{ values: {}, seen: {} } })
ignore(cluster.post(1, Campaign))
ignore(cluster.run(2))
let put = Put::{ request: "a", key: "hello", value: "MoonBit" }
let command = @json.to_json(put).stringify()
ignore(cluster.post(1, Propose("first", command)))
let outputs = cluster.run(3)
```

The snippet uses the types and imports from the example. `post` reports admission
to the mailbox. Only `Reply` indicates a committed and applied client command.
The first string in `Propose` correlates the reply. Clients should put a stable
request ID in the command if retries must be deduplicated. `Redirect` carries a
leader hint (zero means unknown). `Busy` means the leader reached the uncommitted
entry limit. The mailbox and outstanding entry limits each default to 256 per group.

`Notify` is a best-effort leader effect. Delivery can be missed or repeated across
failover. Use an application outbox with durable acknowledgements for stronger
delivery requirements. Local state inspection can be stale. Submit a read through
the replicated log when ordering against writes matters.

## Durability boundary

A host owns many groups and one WAL sequence. In a turn, each runnable group
processes one event. Votes, term changes, log splices, snapshots and commit
advances are collected into one frame. There is at most one outstanding batch.

1. `Host::prepare` stages the turn. Status and local state are hidden while it is pending.
2. Append `batch.bytes` to the node WAL and sync it. An empty batch needs no I/O.
3. `Host::confirm(batch)` applies committed entries, advances application state and
   releases replies, packets and effects. A stale or foreign batch is rejected.
4. After an uncertain write or failed sync, discard the host and recover from disk.
   Never acknowledge a partial write or skip a pending batch.

`runtime.Node::step` implements this contract for an embedded transport. With
`Node::run`, one background timer advances the groups, a bounded sender per peer
coalesces framed packets, and the callback receives application outputs. A slow
peer can lose packets. Later heartbeats probe again. The callback must not block.
Use a separate existing directory per node and the same positive, unique voter IDs
on every replica. See the [TCP integration test](runtime/node_wbtest.mbt) for
listener setup, routing, cancellation and reopening files.

On an application error the affected group stops and emits `Stopped`. Other groups
continue. Fix the application and call `restart` with a fresh state to replay without
external effects. A shared WAL failure stops the whole node. This isolates raised
application errors, not process aborts, memory exhaustion or infinite loops.

## Recovery and testing

A WAL frame uses the magic `RAW1`, a little-endian length, its complement, CRC-32
and a JSON transaction with the node ID and sequence. The reader discards an
incomplete final frame and rejects a complete corrupt frame. Recovery replays only
committed commands while retaining the uncommitted suffix for subsequent Raft
reconciliation. A `Checkpoint` event snapshots the applied prefix. Lagging peers
receive a snapshot when their next index precedes that prefix. To reclaim disk
space, close the node and reopen with `repack=true`. Repacking keeps all groups,
including groups not mounted by the last process.

The simulator exposes `take_packets` and `deliver` for deterministic schedules.
Tests cover minority partitions, duplicate votes, stale appends, snapshots, application
failures, crash boundaries, torn WAL tails and TCP replication. The benchmark
distributes leaders across three nodes and submits 30 waves of 1,000 commands.
It measures each full wave through follower drain and checks all 3,000 replica
states. Messages are delivered in process. Each node writes and syncs a real file.
The reported timings are not TCP throughput or individual request percentiles.

## Scope

This is an experimental implementation for trusted peers. Membership is static.
There is no peer authentication, TLS, rolling protocol negotiation, ReadIndex,
online WAL segment rotation or compatibility with RabbitMQ clusters. Run the TCP
driver only on a trusted isolated network. A packet body, including an entire
snapshot or an Append of up to 32 entries, must fit the configured frame limit
(16 MiB by default). Keep commands and snapshots small. Log indexes are 32-bit,
recovery reads the WAL into memory, and repacking requires temporary disk space.
Validate workload limits and independent crash safety before production use.
