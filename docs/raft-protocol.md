# Raft protocol

The reference is [Ongaro and Ousterhout, extended Raft paper](https://raft.github.io/raft.pdf), especially Figures 2, 3, 8 and 13 and sections 5 and 7. The implementation is in `Node/src/main/java/raftify`. The protocol is in `proto/raft.proto`.

## Static configuration and election

Every voter uses the same cluster ID and sorted set of 1–20 unique voter IDs. This is the fixed genesis configuration. The stored configuration and authenticated RPC metadata must match. Endpoint addresses may move with stable identities. There is no membership RPC, PreVote or automatic eviction. A majority is floor(N/2)+1. Even-sized clusters have no special cases.

```mermaid
sequenceDiagram
  participant A as Follower A
  participant B as Voter B
  participant C as Voter C
  A->>A: Timeout, increment term and persist self vote
  par Request votes
    A->>B: RequestVote with last term and index
    B-->>A: Persisted grant
  and
    A->>C: RequestVote
  end
  A->>A: Majority, initialize progress and append no-op
  A->>B: AppendEntries
  A->>C: AppendEntries
```

Each voter serializes state transitions on one monitor. A monotonic clock drives randomized 850–1699 ms election intervals, sampled by a 100 ms scheduler. Granting a vote or accepting leader contact resets the timer. Elections restart on timeout. Votes compare last log term then index, including the snapshot boundary. Replies count once per configured peer in the current term. A single voter wins immediately. A higher valid term on a request or reply forces step-down and clears the previous term's vote durably. Same-term AppendEntries never clears a vote.

## Log replication

```mermaid
sequenceDiagram
  participant L as Leader
  participant F as Follower
  L->>F: AppendEntries with previous index and term
  F-->>L: Conflict hint
  L->>F: Retry from earlier matching prefix
  F->>F: Replace conflicting uncommitted suffix and sync
  F-->>L: Success
  L->>L: Advance match index and current-term quorum commit
  L->>F: Heartbeat carrying commit index
  F->>F: Apply proven prefix in order
```

Replication batches contain up to 64 entries. A follower checks contiguous indexes, nondecreasing terms and previous log identity before writing. It rejects committed conflicts and same-term divergent commands. An empty or shorter matching request preserves the suffix. The follower advances only through the last index proven by that RPC. Success updates match and next monotonically. Rejection backs off at the outstanding position, bounded below by confirmed progress. One bounded-duration peer call is active per destination. Network operations occur outside the monitor.

The leader persists its own entry before counting itself. It advances through the majority match index only if that entry belongs to its term. Its initial no-op establishes this prerequisite before client commands. A minority may retain a leader role and append speculative entries. It cannot acknowledge new commitments. The implementation caps outstanding client entries at 128. A lost response is ambiguous. GET commits a QUERY entry to avoid returning stale minority reads.

## Snapshots and restart

```mermaid
sequenceDiagram
  participant L as Leader
  participant S as Local disk
  participant F as Lagging follower
  L->>S: Force replacement image with snapshot and tail
  L->>S: Atomic rename and directory sync
  F-->>L: Required prefix missing
  L->>F: InstallSnapshot with included term and index
  F->>F: Check configuration, state and digest then sync
  F-->>L: Acknowledge durable image
  L->>F: Append remaining suffix
```

Each node holds an exclusive file lock. Store serializes one protobuf image with a SHA-256 checksum, forces the temporary file, atomically replaces the old image on the same filesystem and forces the directory before success. Term, vote, log, ID, configuration, commit cursor and any snapshot are in that unit. A crash leaves the old or new complete image on a filesystem honoring these operations. A failed save disables the voter until restart. Startup ignores orphan temporary files, refuses corrupt or mismatched images and rejects missing state without explicit bootstrap. A retained initialization marker guards against accidental deletion of the state file alone. Never bootstrap an empty replacement for a lost identity.

The applied cursor is reconstructed from the snapshot and a deterministic replay through the saved commit. Every 32 or more newly committed entries trigger checkpointing. The checkpoint replaces its prefix and preserves the suffix in the same atomic image. Installation checks the digest, ordered unique jobs, metadata bounds and cluster identity. Older snapshots cannot roll back applied state. An aligned suffix survives only when the last included term and index match. Unary snapshot transfer is limited to 16 MiB. There is no incremental snapshot streaming. The store favors a simple crash boundary over throughput.
