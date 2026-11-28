package au.id.tindall.distalg.raft.bench;

import au.id.tindall.distalg.raft.state.Snapshot;
import au.id.tindall.distalg.raft.statemachine.StateMachine;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight, deterministic state machine for benchmarking Raft throughput and latency.
 * Supports configurable synthetic apply work (busy-spin in microseconds) to measure
 * head-of-line blocking when apply shares a thread with replication/heartbeat loops.
 */
public class BenchmarkStateMachine implements StateMachine {

    private final long applyWorkNanos;
    private final AtomicLong appliedCount = new AtomicLong(0);

    public BenchmarkStateMachine(long applyWorkMicros) {
        this.applyWorkNanos = TimeUnit.MICROSECONDS.toNanos(applyWorkMicros);
    }

    @Override
    public byte[] apply(int index, byte[] command) {
        if (applyWorkNanos > 0) {
            long deadline = System.nanoTime() + applyWorkNanos;
            while (System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
        }
        long count = appliedCount.incrementAndGet();
        return ByteBuffer.allocate(Long.BYTES).putLong(count).array();
    }

    @Override
    public byte[] createSnapshot() {
        return ByteBuffer.allocate(Long.BYTES).putLong(appliedCount.get()).array();
    }

    @Override
    public void installSnapshot(Snapshot snapshot) {
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES);
        snapshot.readInto(buf, snapshot.getSnapshotOffset());
        buf.flip();
        appliedCount.set(buf.getLong());
    }

    public long getAppliedCount() {
        return appliedCount.get();
    }
}
