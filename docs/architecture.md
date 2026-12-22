# Architecture and ownership

| Component | Durable responsibility | Trust and failure boundary |
|---|---|---|
| Go Core | Insert and authenticate immutable ciphertext, reconcile unsubmitted rows, execute authorized SMTP attempts and record relay receipts | Holds root keys, API token, SQL and mail credentials. Multiple workers share SQL row locks. |
| InnoDB | Unique idempotency digest, job ID, key version, sealed message, submission marker, last attempt token and receipt | Single logical payload store. Requires independent durability, backups and availability. |
| Java voters | One local term, vote, log, committed cursor, static configuration and snapshot per member | A majority orders job transitions. Membership does not depend on SQL or Core. |
| SMTP relay | Accept or reject a message | Beyond the atomicity boundary of SQL and Raft. |

The choice to execute delivery inside Core confines keys and plaintext to one trusted application tier. The Java leader selects the next eligible job, commits its ownership token, commits authority checks, and orders the outcome. There is no key distribution RPC. Voters can elect and recover while Core is down.

## Client commitment

```mermaid
sequenceDiagram
  participant C as Client
  participant G as Go Core
  participant D as MySQL
  participant L as Java leader
  participant F as Followers
  C->>G: POST /encrypt with idempotency key
  G->>D: Insert sealed envelope or retrieve existing job
  D-->>G: Stable job ID
  G->>L: Submit ENQUEUE
  L->>F: AppendEntries
  F-->>L: Durable acknowledgments
  L->>L: Commit with majority and apply
  L-->>G: COMMITTED with job
  G->>D: Mark submitted
  G-->>C: 202 and job ID
```

The Core follows hints only within the configured voter set. It bounds RPCs, retries with jitter, and returns uncertainty if it cannot confirm commitment. A background loop reconciles the oldest unmarked row. A lost submission marker can generate another log entry but cannot reset an existing job. Idempotency is scoped to the entire installation. Clients should generate independent high-entropy keys and persist them until terminal status.

## Secure job lifecycle

```mermaid
stateDiagram-v2
  [*] --> ACCEPTED: encrypted SQL insert
  ACCEPTED --> READY_FOR_DELIVERY: committed ENQUEUE
  READY_FOR_DELIVERY --> DELIVERY_CLAIMED: committed CLAIM
  DELIVERY_CLAIMED --> DELIVERY_CLAIMED: expired claim replaced
  DELIVERY_CLAIMED --> RETRY_PENDING: retryable RESULT
  RETRY_PENDING --> DELIVERY_CLAIMED: due CLAIM
  DELIVERY_CLAIMED --> DELIVERED: relay acceptance RESULT
  DELIVERY_CLAIMED --> FAILED: permanent refusal or exhausted retries
```

ACCEPTED belongs to the SQL intake. Raft begins with READY_FOR_DELIVERY. The state machine stores a sorted map of opaque IDs. ENQUEUE inserts once. CLAIM compares the prior token and due time and uses the new entry index as the next token and its term as the epoch. A claim lasts 45 seconds. FENCE and QUERY are committed barriers. RESULT requires the same token, claiming term and claimed stage. Duplicate or inapplicable inputs leave the state unchanged. Result retries after leadership loss require reclaiming the job. The correlation ID tracks a request and never substitutes for job identity.

A single polling loop per Core locks the row, consults receipts, authenticates the envelope and rechecks authority before the SMTP envelope and before DATA. DATA acceptance is recorded in SQL before submitting DELIVERED. Permanent 5xx errors become FAILED. Other failures normally back off for 1, 2, 4, 8 and 16 seconds, then fail on a retryable outcome at claim six or later. Abandoned claims count toward that budget. A storage, authentication or authority failure leaves the claim to expire and emits a warning. Repair inaccessible payloads promptly. Terminal jobs remain visible and retained.

The SMTP Message-ID is derived from the job ID. If the relay accepts mail but its reply or the SQL receipt is lost, the next attempt can send a duplicate. If only the Raft result is lost, the stored receipt suppresses another send. This provides durable processing and at-least-once attempts under recovery assumptions, with best-effort duplicate suppression. Relay acceptance does not prove inbox delivery. See [RFC 5321, sections 4.5.4 and 6](https://www.rfc-editor.org/rfc/rfc5321).
