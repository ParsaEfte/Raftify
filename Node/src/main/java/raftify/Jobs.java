package raftify;

import raftify.wire.*;
import java.util.*;
import static raftify.wire.Stage.*;

/** Replicated outbox. Time and claim identity come exclusively from the log. */
final class Jobs {
    final NavigableMap<String, Job> rows = new TreeMap<>();
    long applied;

    static boolean due(Job job, long now) {
        return job.getStage()!=DELIVERED && job.getStage()!=FAILED && job.getDueMs()<=now;
    }

    static boolean owns(Job job, Request r, long term) {
        return job!=null && job.getStage()==DELIVERY_CLAIMED && job.getToken()==r.getToken()
            && job.getEpoch()==term;
    }

    static boolean valid(Request r) {
        if (r.getCorrelationId().length()>64 || !r.getJobId().matches("[0-9a-f]{32}")) return false;
        return switch(r.getAction()) {
            case ENQUEUE, QUERY -> r.getToken()==0;
            case CLAIM -> r.getToken()>=0;
            case FENCE -> r.getToken()>0;
            case RESULT -> r.getToken()>0 && Set.of(DELIVERED,FAILED,RETRY_PENDING).contains(r.getResult());
            default -> false;
        };
    }

    void apply(Entry entry) {
        if (entry.getIndex()!=applied+1) throw new IllegalStateException("application gap");
        applied++;
        var cmd = entry.getCommand();
        var r = cmd.getRequest();
        String id = r.getJobId();
        Job job = rows.get(id);
        long now = cmd.getTimeMs();
        switch(r.getAction()) {
            case ENQUEUE -> rows.putIfAbsent(id,Job.newBuilder().setId(id).setStage(READY_FOR_DELIVERY).build());
            case CLAIM -> {
                if (job==null || !due(job,now) || job.getToken()!=r.getToken()) return;
                rows.put(id,job.toBuilder().setToken(applied).setEpoch(entry.getTerm())
                    .setAttempts(Math.min(1000,job.getAttempts()+1))
                    .setStage(DELIVERY_CLAIMED).setDueMs(now+45000).build());
            }
            case RESULT -> {
                if (!owns(job,r,entry.getTerm())) return;
                var stage = r.getResult();
                if (stage==RETRY_PENDING && job.getAttempts()>=6) stage=FAILED;
                long delay=stage==RETRY_PENDING ? 1000L << (job.getAttempts()-1) : 0;
                rows.put(id,job.toBuilder().setStage(stage).setDueMs(now+delay).build());
            }
            default -> { /* A read barrier or leader no-op leaves jobs unchanged. */ }
        }
    }
}
