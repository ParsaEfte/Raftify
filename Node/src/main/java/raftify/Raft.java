package raftify;

import raftify.wire.*;
import java.io.*;
import java.util.*;
import java.util.function.LongSupplier;

/** All transitions serialize on this monitor. Callers transport immutable messages after return. */
final class Raft {
    enum Role { FOLLOWER, CANDIDATE, LEADER }
    final String id, configuration;
    final Set<String> voters;
    final int quorum;
    private final Store store;
    private final LongSupplier ticks;
    private final Random random;
    private final Set<String> votes = new HashSet<>();
    private final Map<String,Long> next = new HashMap<>(), match = new HashMap<>();
    private long deadline;
    private boolean failed;
    private Disk.Builder disk;
    private Role role = Role.FOLLOWER;
    private String leader = "";
    private long elections, wins;

    Raft(String id, String cluster, Set<String> voters, Store store, boolean bootstrap,
         LongSupplier ticks, Random random) throws IOException {
        if (voters.size() > 20 || !voters.contains(id) || !validId(cluster)
                || !voters.stream().allMatch(Raft::validId)) throw new IllegalArgumentException("membership");
        this.id = id;
        this.voters = Set.copyOf(voters);
        this.quorum = voters.size()/2 + 1;
        configuration = cluster + "/" + String.join(",", new TreeSet<>(voters));
        this.store = store;
        this.ticks = ticks;
        this.random = random;
        disk = store.load(id, configuration, bootstrap).toBuilder();
        resetTimer();
    }

    static boolean validId(String s) { return s.matches("[a-z][a-z0-9-]{0,62}") && !s.equals("core"); }
    private void resetTimer() { deadline = ticks.getAsLong() + 850 + random.nextInt(850); }
    synchronized Role role() { return role; }
    synchronized long term() { return disk.getTerm(); }
    private long base() { return disk.getSnapshot().getIndex(); }
    private long last() { return base() + disk.getLogCount(); }
    private Entry entry(long index) { return disk.getLog(Math.toIntExact(index-base()-1)); }
    private long termAt(long index) {
        return index == base() ? disk.getSnapshot().getTerm() : entry(index).getTerm();
    }

    private void healthy() {
        if (failed) throw new IllegalStateException("storage offline");
    }

    private void persist() {
        healthy();
        try {
            store.save(disk.build());
        } catch (Exception e) {
            failed = true;
            role = Role.FOLLOWER;
            leader = "";
            notifyAll();
            throw new IllegalStateException("storage failure", e);
        }
    }

    private void follow(long term, String knownLeader) {
        role = Role.FOLLOWER;
        leader = knownLeader;
        if (term > term()) {
            disk.setTerm(term).clearVotedFor();
            persist();
        }
        notifyAll();
    }

    synchronized Vote tick() {
        healthy();
        if (role == Role.LEADER || ticks.getAsLong() < deadline) return null;
        resetTimer();
        elections++;
        role = Role.CANDIDATE;
        leader = "";
        votes.clear();
        votes.add(id);
        disk.setTerm(Math.incrementExact(term())).setVotedFor(id);
        persist();
        Vote vote = Vote.newBuilder().setTerm(term()).setCandidateId(id)
            .setLastLogIndex(last()).setLastLogTerm(termAt(last())).build();
        checkElection();
        return vote;
    }

    private void checkElection() {
        if (votes.size() < quorum) return;
        role = Role.LEADER;
        wins++;
        leader = id;
        next.clear();
        match.clear();
        for (String peer : voters) next.put(peer, last()+1);
    }

    private Reply reply(boolean success, long hint) {
        return Reply.newBuilder().setTerm(term()).setSuccess(success).setNext(hint).build();
    }

    private boolean peer(String name) { return !id.equals(name) && voters.contains(name); }

    synchronized Reply requestVote(Vote v) {
        healthy();
        if (!peer(v.getCandidateId()) || v.getTerm() <= 0 || v.getLastLogIndex() < 0
                || v.getLastLogTerm() < 0 || v.getLastLogTerm() > v.getTerm()
                || (v.getLastLogIndex()==0) != (v.getLastLogTerm()==0))
            throw new IllegalArgumentException("invalid vote");
        if (v.getTerm() > term()) follow(v.getTerm(), "");
        boolean fresh = v.getLastLogTerm() > termAt(last()) ||
            (v.getLastLogTerm() == termAt(last()) && v.getLastLogIndex() >= last());
        boolean grant = v.getTerm() == term() && fresh &&
            (disk.getVotedFor().isEmpty() || disk.getVotedFor().equals(v.getCandidateId()));
        if (grant) {
            disk.setVotedFor(v.getCandidateId());
            persist();
            resetTimer();
        }
        return reply(grant, 0);
    }

    synchronized void voted(String peer, Vote vote, Reply r) {
        healthy();
        if (!peer(peer)) return;
        if (r.getTerm() > term()) follow(r.getTerm(), "");
        if (role == Role.CANDIDATE && vote.getTerm() == term() && r.getTerm() == term()
                && r.getSuccess() && votes.add(peer)) checkElection();
    }
}
