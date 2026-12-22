package raftify;

import static java.util.concurrent.TimeUnit.*;

import com.sun.net.httpserver.HttpServer;
import io.grpc.*;
import io.grpc.stub.MetadataUtils;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import raftify.wire.*;

@SpringBootApplication
public class Node {
  public static void main(String[] args) {
    SpringApplication.run(Node.class, args);
  }

  static String required(String key) {
    String v = System.getenv(key);
    if (v == null || v.isBlank()) throw new IllegalArgumentException(key);
    return v;
  }

  @Bean(destroyMethod = "close")
  RuntimeNode start() throws Exception {
    return new RuntimeNode();
  }

  static Map<String, InetSocketAddress> parse(String peers) {
    var result = new TreeMap<String, InetSocketAddress>();
    for (String pair : peers.split(",", -1)) {
      String[] fields = pair.split("[=:]", -1);
      if (fields.length != 3
          || !Raft.validId(fields[0])
          || fields[1].isBlank()
          || !fields[2].matches("[1-9][0-9]{0,4}"))
        throw new IllegalArgumentException("invalid peers");
      var endpoint = InetSocketAddress.createUnresolved(fields[1], Integer.parseInt(fields[2]));
      if (result.containsValue(endpoint) || result.put(fields[0], endpoint) != null)
        throw new IllegalArgumentException("duplicate voter");
    }
    return result;
  }

  static final class RuntimeNode implements AutoCloseable {
    final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor();
    final ExecutorService incoming =
        new ThreadPoolExecutor(
            6,
            6,
            0,
            SECONDS,
            new ArrayBlockingQueue<>(256),
            new ThreadPoolExecutor.CallerRunsPolicy());
    final Map<String, ManagedChannel> channels = new TreeMap<>();
    final ExecutorService outbound;
    final Set<String> busy = ConcurrentHashMap.newKeySet();
    final Store store;
    final Raft raft;
    final Server server;
    final HttpServer diagnostics;
    final Rpc rpc;
    Raft.Role lastRole;

    RuntimeNode() throws Exception {
      String id = required("NODE_ID");
      var peers = parse(required("PEERS"));
      var tls = Path.of(required("TLS_DIR"));
      var cert = tls.resolve("cert.pem").toFile();
      var key = tls.resolve("key.pem").toFile();
      var ca = tls.resolve("ca.pem").toFile();
      store = new Store(Path.of(required("DATA_DIR")));
      raft =
          new Raft(
              id,
              required("CLUSTER_ID"),
              peers.keySet(),
              store,
              Boolean.parseBoolean(System.getenv("BOOTSTRAP")),
              () -> NANOSECONDS.toMillis(System.nanoTime()),
              new Random());
      outbound = Executors.newFixedThreadPool(peers.size());
      rpc = new Rpc(raft);
      var credentials =
          TlsServerCredentials.newBuilder()
              .keyManager(cert, key)
              .trustManager(ca)
              .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
              .build();
      server =
          Grpc.newServerBuilderForPort(peers.get(id).getPort(), credentials)
              .executor(incoming)
              .maxInboundMessageSize(16 << 20)
              .addService(ServerInterceptors.intercept(rpc, rpc))
              .build()
              .start();
      var client =
          TlsChannelCredentials.newBuilder().keyManager(cert, key).trustManager(ca).build();
      peers.forEach(
          (peer, addr) -> {
            if (!peer.equals(id))
              channels.put(
                  peer,
                  Grpc.newChannelBuilderForAddress(addr.getHostString(), addr.getPort(), client)
                      .overrideAuthority(peer)
                      .build());
          });
      diagnostics =
          HttpServer.create(
              new InetSocketAddress(
                  System.getenv().getOrDefault("METRICS_HOST", "127.0.0.1"),
                  Integer.parseInt(required("METRICS_PORT"))),
              32);
      diagnostics.createContext(
          "/",
          x -> {
            int code = 200;
            String body;
            try {
              var s = raft.status();
              body =
                  switch (x.getRequestURI().getPath()) {
                    case "/live" -> "ok";
                    case "/ready" -> {
                      if (!s.getReady()) code = 503;
                      yield Boolean.toString(s.getReady());
                    }
                    case "/status" -> s.toString();
                    case "/metrics" ->
                        raft.metrics()
                            + "raft_rpc_seconds_count "
                            + rpc.calls.sum()
                            + "\nraft_rpc_seconds_sum "
                            + rpc.nanos.sum() / 1e9
                            + "\n";
                    default -> {
                      code = 404;
                      yield "";
                    }
                  };
            } catch (IllegalStateException failed) {
              code = 503;
              body = "offline";
            }
            x.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            byte[] bytes = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            x.sendResponseHeaders(code, bytes.length);
            try (var out = x.getResponseBody()) {
              out.write(bytes);
            }
          });
      diagnostics.start();
      ticker.scheduleWithFixedDelay(this::tick, 0, 100, MILLISECONDS);
    }

    void tick() {
      try {
        Vote v = raft.tick();
        if (raft.role() != lastRole) {
          lastRole = raft.role();
          System.out.printf(
              "{\"node\":\"%s\",\"role\":\"%s\",\"term\":%d}%n", raft.id, lastRole, raft.term());
        }
        if (v == null && raft.role() != Raft.Role.LEADER) return;
        channels.forEach(
            (peer, channel) -> {
              if (busy.add(peer))
                outbound.execute(
                    () -> {
                      try {
                        send(peer, channel, v);
                      } catch (StatusRuntimeException unavailable) {
                        /* retry on next tick */
                      } finally {
                        busy.remove(peer);
                      }
                    });
            });
      } catch (IllegalStateException fatal) {
        System.err.println("{\"event\":\"voter_offline\"}");
        ticker.shutdown();
      }
    }

    void send(String peer, ManagedChannel channel, Vote v) {
      Metadata metadata = new Metadata();
      metadata.put(Rpc.CONFIG, raft.configuration);
      var stub =
          ConsensusGrpc.newBlockingStub(channel)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
              .withDeadlineAfter(650, MILLISECONDS);
      if (v != null) {
        raft.voted(peer, v, stub.requestVote(v));
        return;
      }
      var snapshot = raft.snapshotFor(peer);
      if (snapshot != null) {
        raft.replicated(
            peer,
            snapshot.getTerm(),
            0,
            snapshot.getSnapshot().getIndex(),
            stub.installSnapshot(snapshot));
        return;
      }
      var m = raft.replication(peer);
      if (m != null)
        raft.replicated(
            peer,
            m.getTerm(),
            m.getPrevLogIndex(),
            m.getPrevLogIndex() + m.getEntriesCount(),
            stub.appendEntries(m));
    }

    public void close() throws Exception {
      diagnostics.stop(0);
      ticker.shutdownNow();
      server.shutdown();
      if (!server.awaitTermination(3, SECONDS)) server.shutdownNow();
      channels.values().forEach(ManagedChannel::shutdownNow);
      for (var pool : List.of(ticker, outbound, rpc.clients, incoming)) {
        pool.shutdownNow();
        pool.awaitTermination(3, SECONDS);
      }
      store.close();
    }
  }
}
