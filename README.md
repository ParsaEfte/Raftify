# Raftify

Raftify is a research implementation of a secure email queue. A Go API encrypts each request in MySQL. Independent Spring Boot voters replicate an outbox over mutual TLS. The elected Java leader coordinates each attempt. A trusted Core worker decrypts locally and talks to SMTP.

**Status** — Experimental. The test suite exercises real elections, replication, snapshots, restarts, partitions and email recovery. This is a static-membership crash-fault system. It has no Byzantine protection, threshold decryption or exactly-once email guarantee. See [test evidence](docs/testing.md) and [limitations](docs/known-limitations.md).

## Run a local cluster

Use Java 17, Maven 3.9, Go 1.24.3, OpenSSL 3+ and Docker Compose on a Linux or macOS host with the same CPU architecture as Docker. From a fresh checkout, run

```bash
./scripts/dev.sh
docker compose up -d
docker compose exec core /core status
```

Wait for a leader and a ready quorum. The helper creates disposable keys under `.dev` and builds a Linux Core binary. Only the development API is published, on loopback. The SMTP sink discards the body. Use synthetic data.

```bash
auth="Authorization: Bearer $(cat .dev/token)"
key=$(openssl rand -hex 16)
curl -i -H "$auth" -H "Idempotency-Key: $key" \
  -H 'Content-Type: application/json' \
  -d '{"email":"reader@example.org","plainText":"Hello from Raftify"}' \
  http://127.0.0.1:8080/encrypt
# Substitute the jobId in the response.
curl -H "$auth" http://127.0.0.1:8080/jobs/JOB_ID
docker compose logs smtp
docker compose down
```

Keep the same key and body on every retry. A 202 means the enqueue committed and applied. It carries a job ID and observed stage. A 409 means the key already has another payload. A 429 or 503 calls for a bounded retry with backoff. A timeout or 503 may still lead to mail, even if the caller never receives an ID. GET uses a committed read barrier. DELIVERED records SMTP acceptance only.

## Upgrading from the thesis prototype

Keep the original JSON fields. Add bearer authorization and an idempotency key. Replace key IDs, ciphertext responses and the old decrypt endpoint with job status. Deploy new identities, new voter directories and a fresh MySQL schema. Do not run both senders against the same pending messages. Revoke historical SMTP and database credentials before reuse of any infrastructure.

- [Baseline audit](docs/audit.md) and [architecture](docs/architecture.md)
- [Raft protocol](docs/raft-protocol.md) and [security model](docs/security-model.md)
- [Deployment](docs/deployment.md) and [failure recovery](docs/failure-recovery.md)
- [Testing](docs/testing.md), [limitations](docs/known-limitations.md) and [implementation report](docs/report.md)
