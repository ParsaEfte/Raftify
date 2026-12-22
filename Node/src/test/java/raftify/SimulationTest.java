package raftify;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import raftify.wire.*;

class SimulationTest {
  @TempDir Path dir;
  long clock;

  static class Memory extends Store {
    Disk state;

    Memory(Path dir) throws Exception {
      super(dir);
    }

    @Override
    void save(Disk image) {
      state = image;
    }

    @Override
    Disk load(String id, String config, boolean bootstrap) {
      if (state == null) save(Disk.newBuilder().setId(id).setConfiguration(config).build());
      return state;
    }
  }

  @Test
  void seeds() throws Exception {
    for (int seed : new int[] {7, 31, 412, 2026, 99173}) run(seed);
  }

  void run(int seed) throws Exception {
    Random rng = new Random(seed);
    var peers = List.of("a", "b", "c", "d", "e");
    var nodes = new TreeMap<String, Raft>();
    var stores = new TreeMap<String, Memory>();
    var queue = new ArrayList<Runnable>();
    var elected = new HashMap<Long, String>();
    var committed = new TreeMap<Long, Entry>();
    var hashes = new HashMap<Long, com.google.protobuf.ByteString>();
    var previous = new HashMap<String, Disk>();
    String trace = "";
    try {
      for (String id : peers) {
        var store = new Memory(dir.resolve(id));
        stores.put(id, store);
        nodes.put(id, new Raft(id, "test", Set.copyOf(peers), store, true, () -> clock, rng));
      }
      for (int step = 0; step < 360; step++) {
        clock += 125;
        trace = "seed " + seed + " step " + step;
        for (var a : nodes.values()) {
          var vote = a.tick();
          if (a.role() == Raft.Role.LEADER && rng.nextInt(4) == 0)
            a.submit(
                LogTest.enqueue().toBuilder().setJobId(String.format("%032x", step)).build(),
                clock,
                0);
          for (var b : nodes.values()) {
            if (a == b
                || rng.nextInt(6) == 0
                || step % 120 < 30 && (a.id.compareTo("c") < 0) != (b.id.compareTo("c") < 0))
              continue;
            var m = a.replication(b.id);
            var snap = a.snapshotFor(b.id);
            if (vote != null) queue.add(() -> a.voted(b.id, vote, b.requestVote(vote)));
            if (m != null)
              queue.add(
                  () ->
                      a.replicated(
                          b.id,
                          m.getTerm(),
                          m.getPrevLogIndex(),
                          m.getPrevLogIndex() + m.getEntriesCount(),
                          b.append(m)));
            if (snap != null)
              queue.add(
                  () ->
                      a.replicated(
                          b.id, snap.getTerm(), 0, snap.getSnapshot().getIndex(), b.install(snap)));
          }
        }
        int count = rng.nextInt(queue.size() + 1);
        while (count-- > 0) {
          Runnable rpc = queue.remove(rng.nextInt(queue.size()));
          rpc.run();
          if (rng.nextInt(10) == 0) rpc.run();
        }
        for (var n : nodes.values()) {
          var s = n.status();
          var d = stores.get(n.id).state;
          var old = previous.put(n.id, d);
          if (old != null) {
            assertTrue(d.getTerm() >= old.getTerm() && d.getCommit() >= old.getCommit());
            if (n.role() == Raft.Role.LEADER && old.getTerm() == d.getTerm())
              for (var e : old.getLogList())
                if (e.getIndex() > s.getSnapshot()) assertTrue(d.getLogList().contains(e));
          }
          if (n.role() == Raft.Role.LEADER) {
            assertEquals(n.id, elected.computeIfAbsent(n.term(), t -> n.id));
            for (var e : committed.values())
              if (e.getTerm() < n.term() && e.getIndex() > s.getSnapshot())
                assertTrue(d.getLogList().contains(e));
          }
          assertEquals(s.getCommit(), s.getApplied());
          assertEquals(
              s.getStateHash(), hashes.computeIfAbsent(s.getCommit(), i -> s.getStateHash()));
          for (var e : d.getLogList())
            if (e.getIndex() <= s.getCommit())
              assertEquals(e, committed.computeIfAbsent(e.getIndex(), i -> e));
          for (var other : stores.values()) {
            var shared = new ArrayList<>(other.state.getLogList());
            shared.retainAll(d.getLogList());
            long common = Math.max(s.getSnapshot(), other.state.getSnapshot().getIndex());
            for (var e : d.getLogList()) {
              long pos = e.getIndex() - other.state.getSnapshot().getIndex() - 1;
              if (pos >= 0
                  && pos < other.state.getLogCount()
                  && other.state.getLog((int) pos).getTerm() == e.getTerm())
                assertEquals(
                    e.getIndex() - common,
                    shared.stream().filter(x -> x.getIndex() <= e.getIndex()).count());
            }
          }
        }
      }
      assertTrue(committed.size() > 10);
    } catch (Throwable e) {
      throw new AssertionError(trace, e);
    } finally {
      for (var s : stores.values()) s.close();
    }
  }
}
