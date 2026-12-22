# Verification evidence

Runs took place on macOS arm64 on 2026-12-22. The baseline is in [audit.md](audit.md). Go 1.24.3, Maven 3.9.15, JDK 17.0.17 for the final Maven check, the local java launcher 25.0.1 for native JVM process tests, Temurin 17 in Compose, protoc 36.1 and OpenSSL 4.0.3 were available. The local MySQL CLI reported 26.7.0. Compose uses MySQL 8.0.46. Test times are observations from individual runs, not performance measurements.

## Commands and observed results

Run from the checkout root unless the command changes directory. Set JAVA_HOME to a JDK 17 installation for Maven. On this Mac the setting was `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`.

```bash
scripts/generate.sh
git status --short core/wire
mvn -q -B -f Node/pom.xml clean package -Dspotbugs.onlyAnalyze='raftify.*' com.github.spotbugs:spotbugs-maven-plugin:4.9.3.0:check
(cd core && go test -race ./... && go vet ./...)
(cd core && go vet -tags integration ./...)
(cd core && go test -race -tags integration -run 'TestIdentity|TestClusters' -timeout 6m -v ./cmd)
scripts/test-system.sh
(cd core && go build -o raftify ./cmd)
scripts/test-install.sh
for script in *.sh scripts/*.sh; do bash -n "$script" || exit 1; done
docker compose config -q
```

| Check | Observed result |
|---|---|
| Bindings | Generation succeeded. No tracked Go binding changes. Java generated from a clean target. |
| Maven package and SpotBugs | 12 Java tests, zero failures or errors. SpotBugs passed for raftify.* on JDK 17. An earlier scan under a newer Maven JVM failed on class version 70. The first JDK 17 scan flagged exception handling and construction. Both were fixed. |
| Go | Race-enabled unit tests passed. Both vet commands passed. Generated wire package has no tests. |
| Auth and clusters | PASS in 51.286 s on the final run. TestIdentity passed. TestClusters passed with 1, 3, 4 and 5 separate JVMs. |
| End to end | TestWorkflow passed in 55.67 s on the final run. The script ran a temporary Unix-socket-only MySQL instance, Core executable, three JVMs and a mock SMTP server. It removed only its own temporary fixture. The harness uses the race detector. The separately built service binary is a normal Go build. |
| Installer | Passed in a temporary DESTDIR. Tests duplicate install, active release protection, explicit removal, old data preservation and executable path. Bash syntax and Compose configuration passed. No systemd daemon was exercised. |

### What the tests assert

- ElectionTest checks timeout, split retries, duplicated and delayed votes, higher terms, persistent votes and the single voter. FailureTest checks all quorum sizes, configuration rejection, write failure during a vote, crash after claim and exhaustion.
- LogTest checks ordered application, stale candidates, previous-term mismatch, conflicting uncommitted suffixes, committed overwrite rejection, current-term commitment, retries and replay. StoreTest checks identity, missing state, checksum and directory locking. SnapshotTest interrupts publication after file force, verifies fail-closed behavior and replays a suffix after snapshot installation.
- SimulationTest replays 360 steps for each of seeds 7, 31, 412, 2026 and 99173 with a deterministic clock, simulated message queue, duplication, drops, reordering and partitions. It checks observed leader uniqueness, retained leader entries, overlapping log prefixes, leader completeness for recorded prior commitments, applied hashes, commit bounds and monotonic progress. Errors include seed and step. Run `mvn -q -f Node/pom.xml -Dtest=SimulationTest test` for replay. This finite simulation is not an exhaustive proof.
- TestClusters uses TCP proxies to sever an elected leader's peer links while keeping its client endpoint reachable. It checks an uncommitted minority append, a successful majority write, healing and removal of the losing suffix. It kills leaders, restarts with the same directories, compares applied-state digests and stops a follower for 36 submissions in the three-voter cluster. The simulated snapshot test directly asserts InstallSnapshot. Sampled process status cannot observe every instantaneous transition.
- TestIdentity verifies a wrong configuration, unauthorized voter submitting a command and an expired Core certificate. Cluster tests also deny voting by Core and malformed job IDs. Go tests include the zero-key AES-128-GCM vector, modified tags, envelope substitution, 100 concurrent round trips, a denied fence, SMTP 451, 550, a dropped final reply, acceptance and mandatory TLS.
- TestWorkflow submits duplicate keys concurrently, checks conflict rejection and exact recipient/body pairs, exercises temporary and terminal SMTP failures, simulates SQL unavailability by renaming the isolated jobs table, and kills every voter before an ambiguous HTTP response. It restarts Core and voters, injects a committed abandoned claim, kills the leader, checks stale fencing, waits for reclamation and verifies delivery and graceful Core SIGTERM. Time limits bound condition polling. No live mail was sent.

## Compose and security checks

```bash
scripts/dev.sh
RAFT_PORT=25880 docker compose -p raftifyverify up -d --pull never
docker compose -p raftifyverify exec -T core /core status
docker compose -p raftifyverify logs smtp
docker compose -p raftifyverify down
```

The smoke test used the README curl requests against port 25880, synthetic input and a fresh key. It observed READY_FOR_DELIVERY, a matching Message-ID at the sink and DELIVERED. The project was stopped without deleting volumes. The development sink uses Python's standard library because a Mailpit image pull returned HTTP 403.

```bash
GOBIN=/tmp/raftify-check go install golang.org/x/vuln/cmd/govulncheck@v1.1.4
(cd core && /tmp/raftify-check/govulncheck ./...)
(cd Node && mvn -q -B -DossindexAnalyzerEnabled=false -DassemblyAnalyzerEnabled=false -DskipTests org.owasp:dependency-check-maven:12.1.3:check)
GOBIN=/tmp/raftify-check go install github.com/zricethezav/gitleaks/v8@v8.24.2
```

The Go feed rejected the modules index with HTTP 403. The Java check was stopped after 100 seconds without a verdict. An OSV query also returned 403. The first Gitleaks directory scan flagged two example strings in the obsolete README. The current-tree scan is recorded in the [report](report.md). Source scans cannot clear historical credentials. No full history rewrite, dependency certification, formal verification or production load testing was performed.
