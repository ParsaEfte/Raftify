# Failure recovery

## Leader failover

```mermaid
sequenceDiagram
  participant A as Old leader
  participant B as New candidate
  participant C as Other voter
  participant G as Core
  A--xB: Lost heartbeat
  B->>C: RequestVote in higher term
  C-->>B: Persist vote
  B->>C: Replicate current-term no-op
  C-->>B: Acknowledge
  G->>B: Retry same job ID
  B-->>G: Applied state
  A->>B: Old term request after healing
  B-->>A: Higher term forces step-down
```

1. Inspect `core status`, per-voter health, disk space and TLS expiry. Check the configured IDs, network paths and clocks. A process can be live while writes are unavailable. Node readiness uses recent contact and term progress. Core readiness commits a barrier and pings SQL.
2. If quorum is lost, recover the original voter directories and networking. Preserve each term, vote and log. Never shrink membership to make quorum. A majority can continue without a failed voter. A returning voter catches up through log batches or InstallSnapshot.
3. On disk errors, fence the affected process, preserve its directory and fix the storage fault. A failed writer rejects further work. Restart against the same durable image. A stray state.tmp is ignored. If state is missing or corrupt, do not clear the marker, restore a stale individual backup or enable bootstrap. There is no automated safe voter replacement. Preserve a surviving quorum and plan a separately reviewed migration.
4. On HTTP timeout or 503 retry exactly the same key and body. Check status if a job ID is available. A successful SQL insert can survive before any quorum acknowledgment. Reconciliation resumes after restart. No resubmission with a fresh key is necessary.
5. On SQL outage restore connectivity and validate the exact key versions. Pending counts are visible on voters. Inspect the SQL submission marker and receipt by job ID without dumping encrypted payloads or credentials. Back up SQL with transaction durability enabled and protect point-in-time recovery logs. Losing the only SQL copy loses message contents regardless of voter health.
6. After an SMTP interruption, monitor retry and terminal state. A lost worker leaves a recoverable claim. The next owner consults the SQL receipt under lock. A new leader rejects the previous term's token. Even a valid final authority check cannot fence an external relay after the check returns. A pause, lost SQL connection or crash can cause duplicates. Reconcile relay logs by Message-ID before any operator-authorized resubmission of FAILED jobs. Terminal jobs never reset on repeated ENQUEUE.

## Backup and rollback

Before changing software or schemas, stop admission and delivery, stop the voters, record configuration and versions, and take a consistent protected backup of the entire cohort and SQL with separate key escrow. Keep old processes fenced. Prefer rolling back a compatible binary against the current durable state. Never mix independent historical snapshots or restart an old cohort alongside the live cluster. A full disaster restore can lose newer commitments and repeat side effects. It requires a reviewed recovery boundary and SMTP reconciliation. Such a restore is outside the normal crash-recovery guarantee.
