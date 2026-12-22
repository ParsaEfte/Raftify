# Raftify implementation report

Branch `development/raft-consensus` starts at `61dbd66`. The original main branch and historical data were left intact. All commits are local. [Audit](audit.md) records original file references and impact. [Verification](testing.md) records exact commands, observed test results and failed checks.

## Implemented and tested

The Java consensus engine replaces random candidate ranking, all-ready gating, election resets, unversioned leadership broadcasts and Core vote counting. Static voters persist terms, votes, log positions, commit progress and configuration. They elect using log freshness, replicate matching prefixes, require current-term majority commitment and recover via checkpoints and replay. The Go API selects a leader through authenticated responses. Its acknowledgment follows application of the enqueue. It uses immutable SQL jobs, per-attempt derived AES-128-GCM keys and durable idempotency. The leader authorizes delivery and a trusted Core worker performs decryption and SMTP. The original private-key transfer, global recipient, latest-row selection and unauthenticated plaintext lookup are retired.

The final test matrix includes 12 Java tests, race-enabled Go tests, 1/3/4/5-voter process runs and an isolated MySQL workflow with SMTP and leader loss. The Compose smoke test passed twice. On restart the previous delivered record remained visible. A second submission was accepted by the sink. All three status reports showed term 2 and last, commit and applied indexes of 16 at the sampled point. Metrics reported one accepted transaction since restart. Containers were stopped, named verification volumes and ignored local secrets retained. No real SMTP or historical database credentials were used.

Safety assumes a fixed authenticated voter set, durable atomic local storage, honest crash-fault peers and a majority for progress. The program refuses to acknowledge an uncommitted minority write. Payload recovery separately requires SQL and key durability. Email attempts can repeat across the SMTP acceptance boundary. See [protocol](raft-protocol.md), [security](security-model.md) and [recovery](failure-recovery.md).

## Implemented with incomplete verification

- Linux service units and rollback steps have a staged installer test. Native systemd activation, power-loss durability, full-device exhaustion, backup restoration and a multi-host rollout remain unverified.
- Real STARTTLS, SMTP AUTH, public HTTPS and production MySQL TLS configuration need an environment with appropriate certificates and test services. The mock proves relay protocol behavior and downgrade refusal. It cannot prove inbox delivery.
- Quorum arithmetic is tested through 20 members. Resource behavior at 20 JVMs, large retained snapshots, overload, long-running rotation and concurrent production workers remains unmeasured. The legacy C++ configuration edit was source-reviewed only.

## Not implemented

Dynamic membership, joint consensus, PreVote, formal model checking, Byzantine protection, online data reclamation, threshold cryptography, fully automated migration and exactly-once SMTP are outside this implementation. No hidden availability fallback exists when quorum is lost. See [limitations and follow-up work](known-limitations.md).

## Blocked by environment or dependencies

Go vulnerability data and OSV returned HTTP 403. The OWASP Maven scan timed out. Run full advisory checks with supported feeds before any release decision. The original credentials still require external revocation and Git history requires separate handling.

## File and commit inventory

The exact file-level inventory including legacy generated deletions is available from `git diff --name-status --no-renames 61dbd66 HEAD`.

| Commit | Change and affected paths |
|---|---|
| 42f13b6 | Document(Baseline) — Audit Raftify data flow in docs/audit.md and add output ignores |
| 3b11f47 | Add(Storage) — Persist per-voter Raft images, introduce proto/raft.proto, Node/pom.xml, core/wire and scripts/generate.sh |
| 749f737 | Add(Election) — Elect voters by term and log freshness in Raft.java and ElectionTest.java |
| ecb8f71 | Add(Raft) — Replicate and commit the job outbox in Raft.java, Jobs.java and LogTest.java |
| 337cbfc | Add(Snapshots) — Compact and recover committed jobs with SnapshotTest and SimulationTest |
| 3f93d85 | Replace(Node) — Serve Raft over authenticated gRPC in Node.java and Rpc.java, add development certificates, remove old Java service, properties, schemas and checked-in stubs |
| e220f1c | Replace(Core) — Submit authenticated idempotent jobs via core/cmd, replace database, crypto, reporting, broadcast and key-transfer packages, update Go module files |
| 200140a | Add(Delivery) — Fence SMTP attempts through Raft in delivery.go and delivery_test.go |
| d312cce | Test(System) — Verify partitions and message recovery with integration_test.go, workflow_test.go and scripts/test-system.sh |
| d03644c | Add(Deployment) — Package isolated voters and Core in compose.yaml, core/Dockerfile, deploy, scripts, setup.sh and delete.sh |
| 64a5e07 | Fix(Legacy) — Remove embedded SQL credentials in CoreBaseCPP/Project1/database.h |
| 23dd3cf | Format(Node) — Normalize new voter and test sources |
| 484827a | Fix(Delivery) — Recheck authority before SMTP and extend recovery, authorization and failure tests |
| 9b03a34 | Fix(Node) — Narrow identity and storage boundaries in Rpc, Storage, Store, Raft and test adapters |

The documentation commit replaces both READMEs and adds the remaining engineering reports under docs.

## Final source check

Gitleaks 8.24.2 reported no leaks in the staged checkout after replacing the old README. The scan excluded historical revisions and ignored development secrets. The following commands reproduce the scope in a new temporary directory.

```bash
tree=$(mktemp -d)
git checkout-index --all --prefix="$tree/"
/tmp/raftify-check/gitleaks dir --redact --no-banner "$tree"
```
