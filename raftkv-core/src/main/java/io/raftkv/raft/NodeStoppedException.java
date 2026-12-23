package io.raftkv.raft;

/** The node was closed, or stopped itself because its storage failed. To a peer it is the same as a dead node. */
public final class NodeStoppedException extends RuntimeException {

    public NodeStoppedException(int id) {
        super("node " + id + " is stopped");
    }
}
