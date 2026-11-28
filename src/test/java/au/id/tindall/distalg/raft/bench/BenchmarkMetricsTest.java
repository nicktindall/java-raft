package au.id.tindall.distalg.raft.bench;

import au.id.tindall.distalg.raft.bench.BenchmarkConfig.Storage;
import au.id.tindall.distalg.raft.bench.BenchmarkConfig.Transport;
import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.state.InMemorySnapshot;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class BenchmarkMetricsTest {

    @Test
    void computesPercentilesAndThroughput() {
        BenchmarkConfig config = new BenchmarkConfig("test", Transport.SIMULATED, Storage.MEMORY, 3, 1, 32, 0, 0, 0, 0, 1, 2);
        long[] samples = new long[100];
        for (int i = 0; i < 100; i++) {
            samples[i] = (i + 1) * 1_000_000L; // 1ms..100ms
        }

        BenchmarkMetrics metrics = BenchmarkMetrics.compute(config, samples, 2.0, 1.5, 4, 0, 0);

        assertThat(metrics.opsCompleted()).isEqualTo(100);
        assertThat(metrics.throughputOpsPerSec()).isCloseTo(50.0, within(0.01));
        assertThat(metrics.p50Ms()).isCloseTo(50.0, within(0.01));
        assertThat(metrics.p95Ms()).isCloseTo(95.0, within(0.01));
        assertThat(metrics.p99Ms()).isCloseTo(99.0, within(0.01));
        assertThat(metrics.p999Ms()).isCloseTo(100.0, within(0.01));
        assertThat(metrics.maxMs()).isCloseTo(100.0, within(0.01));
        assertThat(metrics.toMarkdownRow()).contains("| test | simulated | memory | 3 | 1 | 100 |");
    }

    @Test
    void benchmarkStateMachineSnapshotsAndRestoresCount() {
        BenchmarkStateMachine sm = new BenchmarkStateMachine(0);
        sm.apply(1, new byte[]{1});
        sm.apply(2, new byte[]{2});
        assertThat(sm.getAppliedCount()).isEqualTo(2);

        byte[] snapshotBytes = sm.createSnapshot();
        InMemorySnapshot snapshot = new InMemorySnapshot(2, new Term(1), null);
        snapshot.writeBytes(0, snapshotBytes);
        snapshot.setSnapshotOffset(0);

        BenchmarkStateMachine restored = new BenchmarkStateMachine(0);
        restored.installSnapshot(snapshot);
        assertThat(restored.getAppliedCount()).isEqualTo(2);
    }
}
