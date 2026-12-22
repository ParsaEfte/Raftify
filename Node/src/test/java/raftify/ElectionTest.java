package raftify;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import raftify.wire.*;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ElectionTest {
    @TempDir Path path;
    long clock;
    final Set<String> voters = Set.of("a","b","c","d");
    Raft start(Store store, Set<String> ids) throws Exception {
        return new Raft("a","test",ids,store,true,()->clock,new Random(42));
    }
    @Test void splitAndDelayedVotes() throws Exception {
        try (Store store = new Store(path)) {
            var a = start(store,voters);
            assertEquals(3,a.quorum);
            assertNull(a.tick());
            clock+=2000;
            var v=a.tick();
            var yes=Reply.newBuilder().setTerm(1).setSuccess(true).build();
            a.voted("b",v,yes);
            a.voted("b",v,yes);
            a.voted("x",v,yes);
            assertEquals(Raft.Role.CANDIDATE,a.role());
            clock+=2000;
            var retry=a.tick();
            a.voted("c",v,yes);
            yes=yes.toBuilder().setTerm(2).build();
            a.voted("b",retry,yes);
            assertEquals(Raft.Role.CANDIDATE,a.role());
            a.voted("d",retry,yes);
            assertEquals(Raft.Role.LEADER,a.role());
            a.voted("b",v,yes.toBuilder().setTerm(4).build());
            assertEquals(Raft.Role.FOLLOWER,a.role());
            assertEquals(4,a.term());
        }
    }

    @Test void oneVoteAcrossCrash() throws Exception {
        var v=Vote.newBuilder().setCandidateId("b").setTerm(3).build();
        try(Store store=new Store(path)) {
            assertTrue(start(store,voters).requestVote(v).getSuccess());
        }
        try(Store store=new Store(path)) {
            var a=start(store,voters);
            assertFalse(a.requestVote(v.toBuilder().setCandidateId("c").build()).getSuccess());
            assertFalse(a.requestVote(v.toBuilder().setTerm(2).build()).getSuccess());
            assertTrue(a.requestVote(v).getSuccess());
        }
    }

    @Test void single() throws Exception {
        try(Store store=new Store(path)) {
            var a=start(store,Set.of("a"));
            clock=2000;
            assertEquals(1,a.tick().getTerm());
            assertEquals(Raft.Role.LEADER,a.role());
        }
    }
}
