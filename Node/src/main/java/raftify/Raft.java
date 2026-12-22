package raftify;

import java.io.*;
import java.util.*;
import java.util.function.LongSupplier;
import raftify.wire.*;

/** All transitions serialize on this monitor. Callers transport immutable messages after return. */
final class Raft {
  enum Role {
    FOLLOWER,
    CANDIDATE,
    LEADER
  }

  final String id, configuration;
  final Set<String> voters;
  final int quorum;
  private final Storage store;
  private final LongSupplier ticks;
  private final Random random;
  private final Set<String> votes = new HashSet<>();
  private final Map<String, Long> next = new HashMap<>(), match = new HashMap<>();
  private long deadline;
  private final Map<String, Long> contact = new HashMap<>();
  private boolean failed;
  private Disk.Builder disk;
  private Role role = Role.FOLLOWER;
  private String leader = "";
  private long elections, wins, appendFailures, snapshots;
  private final Jobs jobs = new Jobs();

  Raft(
      String id,
      String cluster,
      Set<String> voters,
      Storage store,
      boolean bootstrap,
      LongSupplier ticks,
      Random random)
      throws IOException {
    if (voters.size() > 20
        || !voters.contains(id)
        || !validId(cluster)
        || !voters.stream().allMatch(Raft::validId))
      throw new IllegalArgumentException("membership");
    this.id = id;
    this.voters = Set.copyOf(voters);
    this.quorum = voters.size() / 2 + 1;
    configuration = cluster + "/" + String.join(",", new TreeSet<>(voters));
    this.store = store;
    this.ticks = ticks;
    this.random = random;
    disk = store.load(id, configuration, bootstrap).toBuilder();
    if (disk.getCommit() < base()
        || disk.getCommit() > last()
        || termAt(last()) > term()
        || disk.hasSnapshot() && !validSnapshot(disk.getSnapshot(), term()))
      throw new IOException("invalid saved prefix");
    restore();
    resetTimer();
  }

  static boolean validId(String s) {
    return s.matches("[a-z][a-z0-9-]{0,62}") && !s.equals("core");
  }

  private void resetTimer() {
    deadline = ticks.getAsLong() + 850 + random.nextInt(850);
  }

  synchronized Role role() {
    return role;
  }

  synchronized long term() {
    return disk.getTerm();
  }

  private long base() {
    return disk.getSnapshot().getIndex();
  }

  private long last() {
    return base() + disk.getLogCount();
  }

  private Entry entry(long index) {
    return disk.getLog(Math.toIntExact(index - base() - 1));
  }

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
    Vote vote =
        Vote.newBuilder()
            .setTerm(term())
            .setCandidateId(id)
            .setLastLogIndex(last())
            .setLastLogTerm(termAt(last()))
            .build();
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
    contact.clear();
    for (String peer : voters) next.put(peer, last() + 1);
    propose(Command.getDefaultInstance());
  }

  private Reply reply(boolean success, long hint) {
    return Reply.newBuilder().setTerm(term()).setSuccess(success).setNext(hint).build();
  }

  private boolean peer(String name) {
    return !id.equals(name) && voters.contains(name);
  }

  synchronized Reply requestVote(Vote v) {
    healthy();
    if (!peer(v.getCandidateId())
        || v.getTerm() <= 0
        || v.getLastLogIndex() < 0
        || v.getLastLogTerm() < 0
        || v.getLastLogTerm() > v.getTerm()
        || (v.getLastLogIndex() == 0) != (v.getLastLogTerm() == 0))
      throw new IllegalArgumentException("invalid vote");
    if (v.getTerm() > term()) follow(v.getTerm(), "");
    boolean fresh =
        v.getLastLogTerm() > termAt(last())
            || (v.getLastLogTerm() == termAt(last()) && v.getLastLogIndex() >= last());
    boolean grant =
        v.getTerm() == term()
            && fresh
            && (disk.getVotedFor().isEmpty() || disk.getVotedFor().equals(v.getCandidateId()));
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
    if (role == Role.CANDIDATE
        && vote.getTerm() == term()
        && r.getTerm() == term()
        && r.getSuccess()
        && votes.add(peer)) checkElection();
  }

  private Snapshot image() {
    return Snapshot.newBuilder()
        .setIndex(jobs.applied)
        .setTerm(termAt(jobs.applied))
        .setConfiguration(configuration)
        .addAllJobs(jobs.rows.values())
        .build();
  }

  private void restore() {
    jobs.rows.clear();
    jobs.applied = base();
    for (Job job : disk.getSnapshot().getJobsList()) jobs.rows.put(job.getId(), job);
    applyCommitted();
  }

  private void checkpoint(Snapshot snapshot) {
    long n = snapshot.getIndex();
    List<Entry> suffix = List.of();
    if (n <= last() && termAt(n) == snapshot.getTerm())
      suffix =
          List.copyOf(disk.getLogList().subList(Math.toIntExact(n - base()), disk.getLogCount()));
    disk.setSnapshot(snapshot).clearLog().addAllLog(suffix).setCommit(n);
    // The old prefix stays durable until the entire replacement reaches disk.
    persist();
    snapshots++;
  }

  private boolean validSnapshot(Snapshot s, long epoch) {
    if (s.getIndex() <= 0
        || s.getTerm() <= 0
        || s.getTerm() > epoch
        || !configuration.equals(s.getConfiguration())) return false;
    String previous = "";
    for (Job j : s.getJobsList()) {
      if (!j.getId().matches("[0-9a-f]{32}")
          || previous.compareTo(j.getId()) >= 0
          || j.getStage() == Stage.UNKNOWN
          || j.getStage() == Stage.UNRECOGNIZED
          || j.getDueMs() < 0
          || j.getToken() < 0
          || j.getToken() > s.getIndex()
          || j.getEpoch() < 0
          || j.getEpoch() > s.getTerm()
          || j.getAttempts() < 0
          || j.getAttempts() > 1000
          || (j.getStage() == Stage.READY_FOR_DELIVERY
              ? j.getToken() != 0 || j.getEpoch() != 0 || j.getAttempts() != 0
              : j.getToken() == 0 || j.getEpoch() == 0 || j.getAttempts() == 0)) return false;
      previous = j.getId();
    }
    return true;
  }

  synchronized Install snapshotFor(String peer) {
    healthy();
    if (role != Role.LEADER || !peer(peer) || next.get(peer) > base()) return null;
    var snapshot = disk.getSnapshot();
    return Install.newBuilder()
        .setTerm(term())
        .setLeaderId(id)
        .setSnapshot(snapshot)
        .setChecksum(Store.digest(snapshot))
        .build();
  }

  synchronized Reply install(Install msg) {
    healthy();
    Snapshot s = msg.getSnapshot();
    if (!validSnapshot(s, msg.getTerm()) || !Store.digest(s).equals(msg.getChecksum()))
      throw new IllegalArgumentException("invalid snapshot");
    if (!acceptLeader(msg.getTerm(), msg.getLeaderId())) return reply(false, 0);
    if (s.getIndex() > disk.getCommit()) {
      checkpoint(s);
      restore();
    }
    return reply(true, s.getIndex() + 1);
  }

  private void applyCommitted() {
    while (jobs.applied < disk.getCommit()) jobs.apply(entry(jobs.applied + 1));
    if (Thread.holdsLock(this)) notifyAll();
  }

  private void commit(long index) {
    disk.setCommit(index);
    persist();
    applyCommitted();
    if (index - base() >= 32) checkpoint(image());
  }

  private void advance() {
    // Older terms become committed only through a current-term prefix.
    long n =
        voters.stream()
            .mapToLong(p -> match.getOrDefault(p, 0L))
            .sorted()
            .skip(voters.size() - quorum)
            .findFirst()
            .orElseThrow();
    if (n > disk.getCommit() && termAt(n) == term()) commit(n);
  }

  private long propose(Command command) {
    long index = last() + 1;
    disk.addLog(Entry.newBuilder().setIndex(index).setTerm(term()).setCommand(command));
    persist();
    match.put(id, index);
    advance();
    return index;
  }

  synchronized Append replication(String peer) {
    healthy();
    if (role != Role.LEADER || !peer(peer)) return null;
    long start = next.get(peer);
    if (start <= base()) return null;
    var msg =
        Append.newBuilder()
            .setLeaderId(id)
            .setTerm(term())
            .setLeaderCommit(disk.getCommit())
            .setPrevLogIndex(start - 1)
            .setPrevLogTerm(termAt(start - 1));
    for (long i = start; i <= Math.min(last(), start + 63); i++) msg.addEntries(entry(i));
    return msg.build();
  }

  synchronized void replicated(String peer, long sentTerm, long prev, long end, Reply r) {
    healthy();
    if (!peer(peer)) return;
    if (r.getTerm() > term()) follow(r.getTerm(), "");
    if (role != Role.LEADER || sentTerm != term() || r.getTerm() != term()) return;
    if (r.getSuccess()) {
      contact.put(peer, ticks.getAsLong());
      match.merge(peer, end, Math::max);
      next.merge(peer, end + 1, Math::max);
      advance();
    } else if (next.get(peer) == prev + 1) {
      appendFailures++;
      long hint = r.getNext() > 0 ? Math.min(prev, r.getNext()) : prev;
      next.put(peer, Math.max(match.getOrDefault(peer, 0L) + 1, hint));
    }
  }

  private boolean acceptLeader(long t, String name) {
    if (t <= 0 || !peer(name)) throw new IllegalArgumentException("leader");
    if (t < term()) return false;
    follow(t, name);
    resetTimer();
    return true;
  }

  synchronized Reply append(Append msg) {
    healthy();
    long prev = msg.getPrevLogIndex();
    if (prev < 0
        || msg.getPrevLogTerm() < 0
        || msg.getLeaderCommit() < 0
        || msg.getEntriesCount() > 64
        || msg.getPrevLogTerm() > msg.getTerm()
        || (prev == 0) != (msg.getPrevLogTerm() == 0)) throw new IllegalArgumentException("append");
    long end = prev, before = msg.getPrevLogTerm();
    for (Entry e : msg.getEntriesList()) {
      var c = e.getCommand();
      if (e.getIndex() != ++end
          || end <= 0
          || e.getTerm() < before
          || e.getTerm() <= 0
          || e.getTerm() > msg.getTerm()
          || !e.hasCommand()
          || (!c.equals(Command.getDefaultInstance())
              && (!Jobs.valid(c.getRequest())
                  || c.getTimeMs() < 0
                  || c.getTimeMs() > Long.MAX_VALUE - 60000)))
        throw new IllegalArgumentException("invalid entry");
      before = e.getTerm();
    }
    if (!acceptLeader(msg.getTerm(), msg.getLeaderId())) return reply(false, 0);
    if (prev < base() || prev > last()) return reply(false, last() + 1);
    if (termAt(prev) != msg.getPrevLogTerm()) {
      long first = prev;
      while (first > base() + 1 && termAt(first - 1) == termAt(prev)) first--;
      return reply(false, first);
    }
    boolean dirty = false;
    for (Entry e : msg.getEntriesList()) {
      long i = e.getIndex();
      if (i <= last()) {
        if (entry(i).equals(e)) continue;
        if (i <= disk.getCommit() || termAt(i) == e.getTerm()) return reply(false, 0);
        while (last() >= i) disk.removeLog(disk.getLogCount() - 1);
      }
      disk.addLog(e);
      dirty = true;
    }
    // A delayed shorter batch proves nothing about a longer local suffix.
    long n = Math.min(msg.getLeaderCommit(), end);
    if (n > disk.getCommit()) commit(n);
    else if (dirty) persist();
    return reply(true, end + 1);
  }

  private Outcome outcome(Code code, Job job) {
    var answer = Outcome.newBuilder().setCode(code).setLeader(leader).setTerm(term());
    if (job != null) answer.setJob(job);
    return answer.build();
  }

  synchronized Outcome submit(Request input, long now, long waitMs) throws InterruptedException {
    healthy();
    Request r = input;
    if (role != Role.LEADER) return outcome(Code.NOT_LEADER, null);
    if (input.getAction() == Action.ENQUEUE
        && jobs.rows.size() + last() - disk.getCommit() >= 100000
        && !jobs.rows.containsKey(input.getJobId())) return outcome(Code.UNAVAILABLE, null);
    if (last() - disk.getCommit() >= 128 || termAt(disk.getCommit()) != term())
      return outcome(Code.UNAVAILABLE, null);
    if (r.getAction() == Action.CLAIM) {
      if (!r.getJobId().isEmpty() || r.getToken() != 0) throw new IllegalArgumentException("claim");
      var due = jobs.rows.values().stream().filter(j -> Jobs.due(j, now)).findFirst();
      if (due.isEmpty()) return outcome(Code.EMPTY, null);
      r = r.toBuilder().setJobId(due.get().getId()).setToken(due.get().getToken()).build();
    }
    if (!Jobs.valid(r)) throw new IllegalArgumentException("command");
    long epoch = term();
    long index = propose(Command.newBuilder().setRequest(r).setTimeMs(now).build());
    long deadline = System.nanoTime() + waitMs * 1000000;
    while (role == Role.LEADER && term() == epoch && disk.getCommit() < index) {
      long left = deadline - System.nanoTime();
      if (left <= 0) return outcome(Code.UNAVAILABLE, null);
      java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this, left);
    }
    healthy();
    if (role != Role.LEADER || term() != epoch) return outcome(Code.NOT_LEADER, null);
    Job job = jobs.rows.get(r.getJobId());
    boolean success =
        job != null
            && switch (r.getAction()) {
              case CLAIM -> job.getToken() == index && job.getStage() == Stage.DELIVERY_CLAIMED;
              case FENCE -> Jobs.owns(job, r, epoch) && job.getDueMs() > now;
              case RESULT ->
                  job.getToken() == r.getToken()
                      && job.getEpoch() == epoch
                      && (job.getStage() == r.getResult()
                          || (job.getStage() == Stage.FAILED
                              && r.getResult() == Stage.RETRY_PENDING
                              && job.getAttempts() >= 6));
              default -> true;
            };
    return outcome(success ? Code.COMMITTED : Code.REJECTED, job);
  }

  // Diagnostic freshness only. Every authoritative read/write still requires a committed entry.
  private boolean recentLeader() {
    if (leader.isEmpty() || termAt(disk.getCommit()) != term()) return false;
    long now = ticks.getAsLong();
    if (role != Role.LEADER) return now < deadline;
    return 1 + contact.values().stream().filter(t -> now - t < 850).count() >= quorum;
  }

  synchronized Diagnostics status() {
    healthy();
    return Diagnostics.newBuilder()
        .setId(id)
        .setRole(role.name())
        .setTerm(term())
        .setLeader(leader)
        .setLast(last())
        .setCommit(disk.getCommit())
        .setApplied(jobs.applied)
        .setSnapshot(base())
        .setStateHash(Store.digest(image()))
        .setReady(recentLeader())
        .build();
  }

  synchronized String metrics() {
    var s = status();
    long pending =
        jobs.rows.values().stream()
            .filter(j -> j.getStage() != Stage.DELIVERED && j.getStage() != Stage.FAILED)
            .count();
    var out =
        new StringBuilder(
            "raft_identity{id=\"" + id + "\",role=\"" + role + "\",leader=\"" + leader + "\"} 1\n");
    out.append("raft_term ")
        .append(term())
        .append("\nraft_last_index ")
        .append(last())
        .append("\nraft_commit_index ")
        .append(s.getCommit())
        .append("\nraft_applied ")
        .append(jobs.applied)
        .append("\nraft_elections_total ")
        .append(elections)
        .append("\nraft_leadership_acquisitions_total ")
        .append(wins)
        .append("\nraft_append_failures_total ")
        .append(appendFailures)
        .append("\nraft_snapshots_total ")
        .append(snapshots)
        .append("\nraft_pending_jobs ")
        .append(pending)
        .append("\n");
    if (role == Role.LEADER)
      for (String peer : voters)
        out.append("raft_replication_lag{peer=\"")
            .append(peer)
            .append("\"} ")
            .append(last() - match.getOrDefault(peer, 0L))
            .append("\n");
    return out.toString();
  }
}
