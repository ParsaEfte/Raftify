package raftify;

import org.junit.jupiter.api.Test;
import raftify.wire.*;
import java.io.*;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

import static raftify.LogTest.*;
import org.junit.jupiter.api.io.TempDir;

class SnapshotTest {
    @TempDir Path path;
    long clock;
    Raft start(Store store,String id) throws IOException {
        return new Raft(id,"test",java.util.Set.of("a","b","c"),store,true,()->clock,new java.util.Random(42));
    }
    @Test void lagAndInterruptedInstall() throws Exception {
        try(var x=new Store(path.resolve("a")); var y=new Store(path.resolve("b"))) {
            var a=start(x,"a");var b=start(y,"b");
            clock=2000;
            var v=a.tick();
            a.voted("b",v,b.requestVote(v));
            replicate(a,b);
            for(int i=0;i<36;i++) {
                a.submit(enqueue(),i,0);
                replicate(a,b);
            }
            var msg=a.snapshotFor("c");
            assertEquals(32,msg.getSnapshot().getIndex());
            var dir=path.resolve("c");
            try(var z=new Store(dir) {
                @Override void publish(Path p) throws IOException {
                    if(Files.exists(dir.resolve("initialized")) && Disk.parseFrom(
                        java.util.Arrays.copyOfRange(Files.readAllBytes(p),32,(int)Files.size(p))).hasSnapshot())
                        throw new IOException("ENOSPC");
                    super.publish(p);
                }
            }) {
                var c=start(z,"c");
                assertThrows(IllegalArgumentException.class,()->c.install(msg.toBuilder().clearChecksum().build()));
                assertThrows(IllegalStateException.class,()->c.install(msg));
                assertThrows(IllegalStateException.class,c::tick);
            }
            try(var z=new Store(dir)) {
                var c=start(z,"c");
                assertEquals(0,c.status().getApplied());
                var response=c.install(msg);
                a.replicated("c",msg.getTerm(),0,msg.getSnapshot().getIndex(),response);
                replicate(a,c);
                c.install(msg);
                assertEquals(a.status().getStateHash(),c.status().getStateHash());
            }
            try(var z=new Store(dir)) {
                var c=start(z,"c");
                assertEquals(37,c.status().getApplied());
                assertEquals(a.status().getStateHash(),c.status().getStateHash());
            }
        }
    }
}
