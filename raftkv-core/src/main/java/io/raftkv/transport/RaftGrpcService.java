package io.raftkv.transport;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.raftkv.proto.AppendEntriesRequest;
import io.raftkv.proto.AppendEntriesResponse;
import io.raftkv.proto.InstallSnapshotRequest;
import io.raftkv.proto.InstallSnapshotResponse;
import io.raftkv.proto.RaftGrpc;
import io.raftkv.proto.RequestVoteRequest;
import io.raftkv.proto.RequestVoteResponse;
import io.raftkv.raft.NodeStoppedException;
import io.raftkv.raft.RaftRpcHandler;

import java.util.function.Supplier;

/** Server side of node-to-node RPCs: hands each call to the node. */
public final class RaftGrpcService extends RaftGrpc.RaftImplBase {

    private final RaftRpcHandler handler;

    public RaftGrpcService(RaftRpcHandler handler) {
        this.handler = handler;
    }

    @Override
    public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> observer) {
        reply(observer, () -> handler.handleRequestVote(request));
    }

    @Override
    public void appendEntries(AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> observer) {
        reply(observer, () -> handler.handleAppendEntries(request));
    }

    @Override
    public void installSnapshot(InstallSnapshotRequest request, StreamObserver<InstallSnapshotResponse> observer) {
        reply(observer, () -> handler.handleInstallSnapshot(request));
    }

    private static <T> void reply(StreamObserver<T> observer, Supplier<T> call) {
        T response;
        try {
            response = call.get();
        } catch (NodeStoppedException e) {
            observer.onError(Status.UNAVAILABLE.withDescription(e.getMessage()).asRuntimeException());
            return;
        }
        observer.onNext(response);
        observer.onCompleted();
    }
}
