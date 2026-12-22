# Deployment

## Build and generation

The supported build targets Java 17 and Go 1.24.3. Maven 3.9 builds Spring Boot 3.5.0, gRPC Java 1.72.0 and protobuf Java 4.29.3. Use a patched compatible toolchain after dependency review. The Java plugin downloads platform-specific protoc and gRPC generators. Java output lives under Node/target. Go sources under core/wire are generated and tracked. To regenerate, install a protoc binary that prints `libprotoc 36.1` for this pinned workflow. Run from the repository root.

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
./scripts/generate.sh
mvn -B -f Node/pom.xml clean package
(cd core && go build -trimpath -o raftify ./cmd)
```

Use JDK 17 for Maven and the runtime. The Go Dockerfile builds an independent Core image with a CA bundle. Compose uses host-built Linux artifacts to avoid a second toolchain download. Never edit generated files. Dependency versions are pinned, but Docker tags and output timestamps are not a bit-for-bit build guarantee.

## Development

Follow the [quick start](../README.md). Run `RAFT_PORT=18080 docker compose up -d` to change the host port. Use the same Compose project name each time. Named volumes retain SQL and voter state. Keep .dev private, ignored by Git and paired with those volumes. Docker must have access to the checkout. The sink accepts development mail on the internal network. Run `docker compose exec core /core status` for term and position. Only Core binds a host port.

Development certificates last five days. The dev CA lasts seven days. For ephemeral setups create an independent checkout, Compose project and new keys before expiry. For persistent data renew certificates under the existing trust plan and keep the same application keys. Do not replace .dev while continuing to use old volumes. Stop with `docker compose down`. No volume pruning is part of setup or removal.

## Linux configuration

Use one environment file per service, sourced by systemd. The shared values below are an example. Every participant must use the same cluster name and ID set. Hosts may differ according to routing. Use plain DNS names or IPv4 addresses. Peer names must be unique lower-case DNS labels beginning with a letter. The name core is reserved.

```ini
CLUSTER_ID=raftprod
PEERS=n1=host1.example.org:7100,n2=host2.example.org:7100,n3=host3.example.org:7100
```

Add these voter values in `/etc/raftify/n1/service.env`, adjusting the identity directory for each host. The unit supplies NODE_ID, DATA_DIR and TLS_DIR. Each voter listens on its configured peer port. Give local processes distinct peer and metrics ports. Set BOOTSTRAP=true only for first initialization of a new cohort. Remove it after each state file exists.

```ini
BOOTSTRAP=false
METRICS_HOST=127.0.0.1
METRICS_PORT=7200
```

Add these Core values in `/etc/raftify/core/service.env`. Provision actual readable files at these paths. Leave both SMTP authentication variables unset for a relay that permits authenticated-network submission without credentials.

```ini
HTTP_ADDR=:8443
HTTP_CERT=/etc/raftify/core/http.crt
HTTP_KEY=/etc/raftify/core/http.key
DSN_FILE=/etc/raftify/core/mysql.dsn
TOKEN_FILE=/etc/raftify/core/token
KEY_FILE=/etc/raftify/core/keys.json
KEY_VERSION=v1
SMTP_ADDR=relay.example.org:587
SMTP_FROM=raftify@example.org
SMTP_USER=raftify
SMTP_PASSWORD_FILE=/etc/raftify/core/smtp-password
```

- Place each service's ca.pem, cert.pem and PKCS#8 key.pem under its own `/etc/raftify/ID/tls`. Follow [identity and rotation guidance](security-model.md). Use protected directories and 0600 secrets readable by only the service account. Do not distribute the CA signing key.
- The token file should contain at least 32 random bytes encoded as hex. The key file maps v1 to an independent 32-byte random hex value. Keep DEVELOPMENT and MOCK_SMTP unset.
- Create a fresh MySQL 8 InnoDB database and a dedicated principal with CREATE, SELECT, INSERT and UPDATE only on this schema. Use DSN form `user:password@tcp(sql.example.org:3306)/raftify?tls=true` in a protected file with a trusted CA installed in the operating system. Use durable transaction commits, restricted network access and tested backups. No historical table is read or migrated.
- Core creates its own table. A new installation requires an empty database, unique cohort identity, empty private voter directories and newly issued secrets. Archive the prototype before cutover. Review unfinished historical mail manually. Never import CBC records as authenticated envelopes.

## Service installation and retirement

Create a dedicated unprivileged Linux user for each local instance, for example `useradd --system --no-create-home raftify-n1` and `useradd --system --no-create-home raftify-core`. Supply the configuration above. Build for the target OS and architecture before using the installer. On the appropriate hosts run

```bash
sudo ./setup.sh v1
sudo systemctl enable --now raftify-node@n1
sudo systemctl enable --now raftify-core
```

Repeat the voter command for each local voter. The installer creates a version under /opt/raftify and installs unit files. It rejects existing release names and differing unit files. Inspect units and back up before changes. It leaves data and service activation under operator control. Voter state lives under /var/lib/raftify-ID with mode 0700. Units restart failed processes and allow graceful SIGTERM. Storage failures require operator repair even if the process remains live.

For an upgrade install a new release, check protocol and disk compatibility, and atomically replace the current symlink on Linux with `ln -s v2 /opt/raftify/next && mv -Tf /opt/raftify/next /opt/raftify/current` as root. Restart one voter at a time while checking quorum and progress. Restart Core after voter compatibility is established. To roll back, repeat with the prior compatible version. See [backup requirements](failure-recovery.md). Disable units with systemctl disable --now before decommissioning. Only an inactive release may be removed with `sudo ./delete.sh v1 --confirm`. The script retains units, identities, state, keys and SQL. There is no automated data purge.

## Observability

Core exposes GET /live and bearer-protected /ready and /metrics. Voters expose /live, /ready, /metrics and /status on the management port. Core's status subcommand needs CLUSTER_ID, PEERS and TLS_DIR and the Core client identity. It reports unreachable members with a nonzero exit. Voter metrics cover identity, role, leader, term, log positions, elections, leadership acquisitions, rejected replication, lag, checkpoint count, pending jobs and aggregate RPC time/count. Core counts accepted SMTP transactions and failed attempts. Counters reset on restart. A ready response is a point-in-time observation.
