package raftify;

import static org.junit.jupiter.api.Assertions.*;

import java.io.*;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import raftify.wire.*;

class FailureTest {
  @TempDir Path dir;
  long now;

  @Test
  void failedVoteMustNotEscape() throws Exception {
    try (var disk =
        new Store(dir) {
          @Override
          void save(Disk state) throws IOException {
            if (!state.getVotedFor().isEmpty()) throw new IOException("ENOSPC");
            super.save(state);
          }
        }) {
      var a = new Raft("a", "test", Set.of("a", "b"), disk, true, () -> now, new Random(9));
      var vote = Vote.newBuilder().setCandidateId("b").setTerm(12).build();
      assertThrows(IllegalStateException.class, () -> a.requestVote(vote));
      assertThrows(IllegalStateException.class, a::status);
    }
    try (var store = new Store(dir)) {
      var a = new Raft("a", "test", Set.of("a", "b"), store, false, () -> now, new Random(4));
      assertEquals(12, a.term());
    }
  }

  @Test
  void configuration() throws Exception {
    assertThrows(IllegalArgumentException.class, () -> Node.parse("a=host:4,a=host:6"));
    assertThrows(IllegalArgumentException.class, () -> Node.parse("a=host:4,b=host:4"));
    assertThrows(IllegalArgumentException.class, () -> Node.parse("a=x:0"));
    var peers = new TreeSet<String>();
    for (int count = 1; count <= 20; count++) {
      peers.add("node" + count);
      try (var store = new Store(dir.resolve("v" + count))) {
        var a = new Raft("node1", "test", peers, store, true, () -> now, new Random(1));
        assertEquals(count / 2 + 1, a.quorum);
      }
    }
    peers.add("node21");
    try (var store = new Store(dir)) {
      assertThrows(
          IllegalArgumentException.class,
          () -> new Raft("node1", "test", peers, store, true, () -> now, new Random(2)));
    }
  }

  @Test
  void abandonedClaimAndRetryExhaustion() throws Exception {
    var claim = Request.newBuilder().setAction(Action.CLAIM).build();
    Job abandoned;
    try (var store = new Store(dir)) {
      var a = new Raft("a", "test", Set.of("a"), store, true, () -> now, new Random(5));
      now = 2000;
      a.tick();
      a.submit(LogTest.enqueue(), now, 0);
      abandoned = a.submit(claim, now, 0).getJob();
    }
    try (var store = new Store(dir)) {
      var a = new Raft("a", "test", Set.of("a"), store, false, () -> now, new Random(5));
      now += 2000;
      a.tick();
      var fence =
          LogTest.enqueue().toBuilder().setAction(Action.FENCE).setToken(abandoned.getToken());
      assertEquals(Code.REJECTED, a.submit(fence.build(), now, 0).getCode());
      assertEquals(Code.EMPTY, a.submit(claim, now, 0).getCode());
      now = abandoned.getDueMs();
      for (int i = 2; i <= 6; i++) {
        var retry = a.submit(claim, now, 0).getJob();
        assertTrue(retry.getToken() > abandoned.getToken());
        var result =
            fence
                .setAction(Action.RESULT)
                .setToken(retry.getToken())
                .setResult(Stage.RETRY_PENDING);
        var job = a.submit(result.build(), now, 0).getJob();
        assertEquals(i == 6 ? Stage.FAILED : Stage.RETRY_PENDING, job.getStage());
        now = job.getDueMs();
      }
      assertEquals(Code.EMPTY, a.submit(claim, now + 999999, 0).getCode());
    }
  }
}
