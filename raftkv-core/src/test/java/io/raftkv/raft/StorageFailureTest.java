package io.raftkv.raft;

import com.google.protobuf.ByteString;
import io.raftkv.harness.EchoStateMachine;
import io.raftkv.proto.AppendEntriesRequest;
import io.raftkv.proto.AppendEntriesResponse;
import io.raftkv.proto.InstallSnapshotRequest;
import io.raftkv.proto.InstallSnapshotResponse;
import io.raftkv.proto.LogEntry;
import io.raftkv.proto.RequestVoteRequest;
import io.raftkv.proto.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What a node may still say after its disk failed, or after it was closed: nothing. */
class StorageFailureTest {

    private static final RaftConfig CONFIG = RaftConfig.defaults(1, List.of(2, 3));

    private static final RaftTransport UNREACHABLE = new RaftTransport() {
        @Override
        public RequestVoteResponse requestVote(int target, RequestVoteRequest request) throws RpcException {
            throw new RpcException("unreachable");
        }

        @Override
        public AppendEntriesResponse appendEntries(int target, AppendEntriesRequest request) throws RpcException {
            throw new RpcException("unreachable");
        }

        @Override
        public InstallSnapshotResponse installSnapshot(int target, InstallSnapshotRequest request)
                throws RpcException {
            throw new RpcException("unreachable");
        }
    };

    /**
     * A disk whose next sync fails once and then "works" again. That is how a failed fsync behaves on Linux: the
     * kernel may drop the dirty pages, and the next fsync reports success although the data never reached the disk.
     */
    private static final class FailsOnce implements RaftStorage {
        private final MemoryStorage disk = new MemoryStorage();
        private boolean failNext;

        @Override
        public PersistentState load() {
            return disk.load();
        }

        @Override
        public void saveHardState(HardState state) {
            disk.saveHardState(state);
        }

        @Override
        public void append(List<LogEntry> entries) {
            disk.append(entries);
        }

        @Override
        public void truncateFrom(long index) {
            disk.truncateFrom(index);
        }

        @Override
        public void sync() {
            if (failNext) {
                failNext = false;
                disk.close(); // the buffered writes are gone
                throw new UncheckedIOException(new IOException("fsync failed"));
            }
            disk.sync();
        }

        @Override
        public void saveSnapshot(Snapshot snapshot, List<LogEntry> entriesAfter) {
            disk.saveSnapshot(snapshot, entriesAfter);
        }

        @Override
        public void close() {
            disk.close();
        }
    }

    private static AppendEntriesRequest appendOne() {
        return AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId(2)
                .addEntries(LogEntry.newBuilder().setIndex(1).setTerm(1).setData(ByteString.copyFromUtf8("x")))
                .build();
    }

    @Test
    void nodeNeverAcknowledgesEntriesAfterAFailedSync() {
        FailsOnce storage = new FailsOnce();
        RaftNode node = new RaftNode(CONFIG, UNREACHABLE, storage, new EchoStateMachine());
        storage.failNext = true;

        assertThrows(UncheckedIOException.class, () -> node.handleAppendEntries(appendOne()));
        assertTrue(storage.load().entries().isEmpty(), "the entry never reached the disk");
        // the leader retries: acknowledging now would let it count an entry this node does not have
        assertThrows(NodeStoppedException.class, () -> node.handleAppendEntries(appendOne()));
        assertThrows(NodeStoppedException.class, () -> node.handleRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(9).setCandidateId(3).setLastLogIndex(9).setLastLogTerm(8).build()));
        assertThrows(NotLeaderException.class, () -> node.propose(new byte[] {1}));
        node.close();
    }

    @Test
    void closedNodeDoesNotConfirmASnapshotItDidNotStore() {
        MemoryStorage storage = new MemoryStorage();
        RaftNode node = new RaftNode(CONFIG, UNREACHABLE, storage, new EchoStateMachine());
        node.close();

        assertThrows(NodeStoppedException.class, () -> node.handleInstallSnapshot(InstallSnapshotRequest.newBuilder()
                .setTerm(0).setLeaderId(2).setLastIncludedIndex(5).setLastIncludedTerm(0).build()));
        assertTrue(storage.load().snapshot() == null);
    }
}
