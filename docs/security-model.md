# Security model

## Trust boundaries

- Core and its operators can read mail and release plaintext to SMTP. Keep its keys, SQL privileges, API token and relay credentials separate from voter hosts. No API returns plaintext or key material. One shared bearer token authorizes all API consumers. This is a single trust domain.
- Each voter has an exclusive private key and one DNS subject alternative name equal to its voter ID. Use a dedicated CA per cluster and no wildcard names. Require both client and server usage on voter certificates. Only the client identity `core` may submit application requests and obtain gRPC status. Java checks the TLS peer, leaf validity, exact RPC sender and configuration. Clients verify the server identity against the voter ID independently of the dial address. Authorization assumes honest CA issuance, protected keys and crash-fault voters.
- Membership metadata is a guard against mistakes. It is not secret. A compromised voter falls outside Raft's safety model. Do not clone a voter, reuse its identity in a different cohort or accept voter-supplied endpoint addresses. Leader hints only select configured clients.
- The SQL account can read encrypted payloads and operational metadata. A malicious database can delete, replay or alter operational records. SQL integrity and availability are trusted. The old two schemas shared credentials and offered no independent trust boundary.
- Disable unauthenticated network access to voter diagnostics. Loopback is the default. Expose only through an authenticated management network. Diagnostic responses contain identifiers, counters and an applied-state hash. Never log request bodies, SQL DSNs, TLS keys or relay response strings.

## Envelope format and rotation

Core hashes the idempotency key with SHA-256 for unique lookup. Use random client keys to resist enumeration. A new attempt generates a 128-bit random job ID and independent 32-byte salt using Go crypto/rand. HKDF-SHA-256 derives a single-use 16-byte AES key from a 32-byte versioned master secret, salt and context. The UTF-8 context is `raftify-v1/<cluster>/<version>/<job-id>/<lowercase-hex-idempotency-digest>`. It is also authenticated as GCM additional data. [Go's random-nonce GCM](https://pkg.go.dev/crypto/cipher#NewGCMWithRandomNonce) generates a fresh 96-bit nonce and verifies the tag on Open. The payload stores salt, nonce, encrypted UTF-8 JSON containing both destination and body, then the 16-byte tag. No data key is persisted. The per-encryption derivation avoids relying on a process-local nonce counter across crashes. Security assumes a functioning OS random generator. See [RFC 5869](https://www.rfc-editor.org/rfc/rfc5869).

Provision a protected JSON map of version names to 64 hex digits through a secret manager or read-only 0600 file. Preserve every existing mapping. Add a new random key under a new version, distribute the expanded map to every Core, change KEY_VERSION and restart. Retain retired versions for all retained rows, idempotency checks and backup restores. Changing a version's bytes in place makes its records unreadable. There is no automated re-encryption or hardware key custody. Back up secrets separately from SQL. Restore tests are required before retiring keys.

Rotate leaf certificates with the same identity and CA by rolling restarts. Ensure clocks are accurate. Short-lived certificates limit exposure. There is no online revocation check. Recycle long-lived connections after trust changes. Compromised voter identities require taking affected services offline and re-establishing trust.

Core requires HTTPS, verified MySQL TLS and SMTP STARTTLS outside development. The development flag enables cleartext HTTP and allows local SQL. Plaintext mock SMTP requires both development and mock flags and forbids credentials. gRPC always uses mutual TLS. SMTP protects the configured hop only. Recipients and subsequent relays may handle plaintext. This design offers no end-to-end mail encryption or threshold cryptography.

## Historical exposure

Credentials are present in Git history, and legacy binaries and logs may retain sensitive information. Revoke them outside the repository, review access, restrict backups, and plan any history purge separately. Removing current source literals does not revoke credentials. Keep CoreBaseCPP and IDE artifacts out of releases.
