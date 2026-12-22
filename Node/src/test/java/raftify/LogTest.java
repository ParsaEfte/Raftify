package raftify;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import raftify.wire.*;

class LogTest {
  @TempDir Path path;
  long clock;
  Set<String> voters = Set.of("a", "b", "c");
  static final String ID = "a".repeat(32);

  static Request enqueue() {
    return Request.newBuilder().setJobId(ID).setAction(Action.ENQUEUE).build();
  }

  Raft start(Store s, String id) throws Exception {
    return new Raft(id, "test", voters, s, true, () -> clock, new Random(11));
  }

  static Reply replicate(Raft a, Raft b) {
    var m = a.replication(b.id);
    var r = b.append(m);
    a.replicated(
        b.id, m.getTerm(), m.getPrevLogIndex(), m.getPrevLogIndex() + m.getEntriesCount(), r);
    return r;
  }

  @Test
  void majorityAndRecovery() throws Exception {
    try (var x = new Store(path.resolve("a"));
        var y = new Store(path.resolve("b"))) {
      var a = start(x, "a");
      var b = start(y, "b");
      clock = 2000;
      var v = a.tick();
      a.voted("b", v, b.requestVote(v));
      assertEquals(0, a.status().getCommit());
      replicate(a, b);
      assertEquals(1, a.status().getCommit());
      assertEquals(Code.UNAVAILABLE, a.submit(enqueue(), 0, 0).getCode());
      assertEquals(1, a.status().getCommit());
      var batch = a.replication("b");
      replicate(a, b);
      assertTrue(b.append(batch).getSuccess());
      assertEquals(1, b.status().getApplied());
      replicate(a, b);
      assertEquals(2, b.status().getApplied());
      assertFalse(b.requestVote(v.toBuilder().setTerm(2).build()).getSuccess());
      assertFalse(b.append(batch).getSuccess());
      var wrong =
          batch.toBuilder()
              .setTerm(2)
              .setEntries(0, batch.getEntries(0).toBuilder().setTerm(2))
              .build();
      assertFalse(b.append(wrong).getSuccess());
      assertFalse(
          b.append(wrong.toBuilder().clearEntries().setPrevLogTerm(2).build()).getSuccess());
      assertThrows(
          IllegalArgumentException.class,
          () -> b.append(wrong.toBuilder().setPrevLogIndex(5).build()));
    }
    try (var s = new Store(path.resolve("b"))) {
      assertEquals(2, start(s, "b").status().getApplied());
    }
  }

  @Test
  void conflictingSuffixAndCurrentTermCommit() throws Exception {
    try (var s = new Store(path)) {
      var a = start(s, "a");
      var first =
          Entry.newBuilder().setTerm(1).setIndex(1).setCommand(Command.getDefaultInstance());
      var m =
          Append.newBuilder()
              .setLeaderId("b")
              .setTerm(1)
              .addEntries(first)
              .addEntries(first.setIndex(2));
      a.append(m.build());
      assertTrue(
          a.append(m.setTerm(2).clearEntries().addEntries(first.setTerm(2).setIndex(1)).build())
              .getSuccess());
      assertEquals(1, a.status().getLast());
      clock += 2000;
      var vote = a.tick();
      var yes = Reply.newBuilder().setTerm(3).setSuccess(true).build();
      a.voted("b", vote, yes);
      a.replicated("b", 3, 0, 1, yes);
      assertEquals(0, a.status().getCommit());
      a.replicated("b", 3, 1, 2, yes);
      assertEquals(2, a.status().getCommit());
    }
  }

  @Test
  void dedupAndClaims() throws Exception {
    voters = Set.of("a");
    try (var s = new Store(path)) {
      var a = start(s, "a");
      clock = 2000;
      a.tick();
      var claim = Request.newBuilder().setAction(Action.CLAIM).build();
      a.submit(enqueue(), 1, 0);
      var job = a.submit(claim, 2, 0).getJob();
      assertEquals(job, a.submit(enqueue(), 3, 0).getJob());
      assertEquals(Code.EMPTY, a.submit(claim, 4, 0).getCode());
      var fence = enqueue().toBuilder().setAction(Action.FENCE).setToken(job.getToken());
      assertEquals(Code.COMMITTED, a.submit(fence.build(), 5, 0).getCode());
      var result = fence.setAction(Action.RESULT).setResult(Stage.RETRY_PENDING).build();
      assertEquals(Stage.RETRY_PENDING, a.submit(result, 6, 0).getJob().getStage());
      assertEquals(Code.EMPTY, a.submit(claim, 7, 0).getCode());
      var retry = a.submit(claim, 1007, 0).getJob();
      assertEquals(2, retry.getAttempts());
      assertEquals(Code.REJECTED, a.submit(result, 1008, 0).getCode());
      a.submit(
          result.toBuilder().setToken(retry.getToken()).setResult(Stage.DELIVERED).build(),
          1009,
          0);
      assertEquals(Stage.DELIVERED, a.submit(enqueue(), 1010, 0).getJob().getStage());
    }
  }
}
