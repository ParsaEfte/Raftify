# Known limitations and risk register

This branch is a research implementation. Passing the available tests does not certify a production deployment.

| Boundary | Residual risk and next validation |
|---|---|
| Fault model | Crash, restart, delay and partition with honest participants and stable storage. Malicious voters, CA compromise, rollback of durable state and undetected hardware corruption violate assumptions. No formal proof or model checking. |
| Membership | Fixed genesis of 1–20 voters. No dynamic replacement, joint consensus, automatic repair, PreVote or forced leadership transfer. A partitioned candidate may raise the term on healing. Process tests cover 1, 3, 4 and 5. |
| Persistence | Full-image rewrites and synchronous filesystem operations inside the protocol monitor can delay elections. Snapshots and state are in memory. Benchmark throughput, heap, recovery and fsync behavior on the target filesystem. Inject real power failures and ENOSPC before production consideration. |
| Retention | Terminal jobs, receipts and deduplication history remain indefinitely. There is a 100,000-job admission guard per cohort, a 16 MiB inbound gRPC bound and no chunked transfer. These are guardrails, not demonstrated capacity. SQL intake can outgrow consensus capacity. Monitor disk usage and stop admission before saturation. There is no safe online purge or migration protocol. |
| Availability | One logical SQL store, key vault and relay are external dependencies. Only job metadata is replicated by Raft. Lost SQL data or master keys cannot be reconstructed by voters. Missing payloads and authentication errors require operator repair. |
| Timing | Voter timeouts use monotonic time. Claim expiry uses leader wall time captured in commands. Clock jumps may delay recovery or cause early retries. Maintain synchronized clocks. A SQL connection loss or process pause can invalidate locking during an external send. |
| Side effects | No atomic SMTP and SQL commit. An accepted email can repeat after a crash or missing acknowledgment. Retryable responses exhaust the budget. Abandoned claims can be reclaimed repeatedly. No guaranteed inbox delivery, bounce processor or automatic requeue of FAILED jobs. |
| Security | Single API principal, dedicated cluster CA, local key files and uncompromised services are assumed. No tenant ACLs, automatic rotation, HSM, online revocation, threshold encryption or Byzantine tolerance. Exposure in prior commits requires external remediation. |
| Operations | Linux units, live relay authentication, real SQL TLS, restore drills, key rotation under load and multi-host networking need verification. Dev Compose uses root containers for some services, local cleartext HTTP and a plaintext sink. Do not expose it publicly. |
| Dependencies | Go vulnerability data was inaccessible and the Maven dependency scan did not complete. Perform a full advisory review on a network with supported feeds, upgrade affected components and repeat tests. No clean vulnerability result is claimed. |
