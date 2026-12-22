package raftify;

import io.grpc.*;
import io.grpc.stub.StreamObserver;
import java.security.cert.X509Certificate;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import javax.net.ssl.SSLSession;
import raftify.wire.*;

final class Rpc extends ConsensusGrpc.ConsensusImplBase implements ServerInterceptor {
  static final Metadata.Key<String> CONFIG =
      Metadata.Key.of("raft-config", Metadata.ASCII_STRING_MARSHALLER);
  static final Context.Key<String> CALLER = Context.key("caller");
  final Raft raft;
  final ExecutorService clients =
      new ThreadPoolExecutor(8, 8, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(32));
  final LongAdder calls = new LongAdder(), nanos = new LongAdder();

  Rpc(Raft raft) {
    this.raft = raft;
  }

  @Override
  public <I, O> ServerCall.Listener<I> interceptCall(
      ServerCall<I, O> call, Metadata headers, ServerCallHandler<I, O> next) {
    try {
      SSLSession ssl = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
      var cert = (X509Certificate) ssl.getPeerCertificates()[0];
      cert.checkValidity();
      var names = cert.getSubjectAlternativeNames();
      var name = names.iterator().next();
      String id = (String) name.get(1);
      if (names.size() == 1
          && name.get(0).equals(2)
          && raft.configuration.equals(headers.get(CONFIG))
          && (raft.voters.contains(id) || "core".equals(id)))
        return Contexts.interceptCall(Context.current().withValue(CALLER, id), call, headers, next);
    } catch (Exception ignored) {
      /* fail closed */
    }
    call.close(Status.PERMISSION_DENIED, new Metadata());
    return new ServerCall.Listener<>() {};
  }

  private <T> void answer(String expected, StreamObserver<T> out, Callable<T> action) {
    long start = System.nanoTime();
    try {
      if (!expected.equals(CALLER.get())) {
        out.onError(Status.PERMISSION_DENIED.asRuntimeException());
        return;
      }
      if (Context.current().isCancelled()) {
        out.onError(Status.CANCELLED.asRuntimeException());
        return;
      }
      out.onNext(action.call());
      out.onCompleted();
    } catch (IllegalArgumentException bad) {
      out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
    } catch (Exception e) {
      if (e instanceof InterruptedException) Thread.currentThread().interrupt();
      out.onError(Status.UNAVAILABLE.asRuntimeException());
    } finally {
      calls.increment();
      nanos.add(System.nanoTime() - start);
    }
  }

  @Override
  public void requestVote(Vote v, StreamObserver<Reply> out) {
    answer(v.getCandidateId(), out, () -> raft.requestVote(v));
  }

  @Override
  public void appendEntries(Append m, StreamObserver<Reply> out) {
    answer(m.getLeaderId(), out, () -> raft.append(m));
  }

  @Override
  public void installSnapshot(Install m, StreamObserver<Reply> out) {
    answer(m.getLeaderId(), out, () -> raft.install(m));
  }

  @Override
  public void submit(Request r, StreamObserver<Outcome> out) {
    try {
      clients.execute(
          Context.current()
              .wrap(
                  () ->
                      answer("core", out, () -> raft.submit(r, System.currentTimeMillis(), 1200))));
    } catch (RejectedExecutionException full) {
      out.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
    }
  }

  @Override
  public void status(Empty e, StreamObserver<Diagnostics> out) {
    answer("core", out, raft::status);
  }
}
