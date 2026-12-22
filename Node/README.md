# Raftify voter

Run `mvn clean package` here with JDK 17. Maven generates Java bindings from the shared [schema](../proto/raft.proto) and packages `target/service-node.jar`. Each process needs a permanent voter identity, its own key pair, and exclusive storage. See [deployment](../docs/deployment.md) and the [protocol](../docs/raft-protocol.md).
