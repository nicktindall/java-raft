package au.id.tindall.distalg.raft.bench;

import java.util.Arrays;
import java.util.Locale;

public record BenchmarkMetrics(
        BenchmarkConfig config,
        long opsCompleted,
        double elapsedSeconds,
        double throughputOpsPerSec,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        double p999Ms,
        double maxMs,
        double meanReplicationLag,
        int maxReplicationLag,
        int termChanges,
        long errors
) {

    public static BenchmarkMetrics compute(
            BenchmarkConfig config,
            long[] latencySamplesNanos,
            double elapsedSeconds,
            double meanReplicationLag,
            int maxReplicationLag,
            int termChanges,
            long errors
    ) {
        long ops = latencySamplesNanos.length;
        double throughput = elapsedSeconds > 0 ? ops / elapsedSeconds : 0.0;
        if (ops == 0) {
            return new BenchmarkMetrics(config, 0, elapsedSeconds, 0, 0, 0, 0, 0, 0,
                    meanReplicationLag, maxReplicationLag, termChanges, errors);
        }
        long[] sorted = Arrays.copyOf(latencySamplesNanos, latencySamplesNanos.length);
        Arrays.sort(sorted);
        return new BenchmarkMetrics(
                config,
                ops,
                elapsedSeconds,
                throughput,
                nanosToMs(percentile(sorted, 50.0)),
                nanosToMs(percentile(sorted, 95.0)),
                nanosToMs(percentile(sorted, 99.0)),
                nanosToMs(percentile(sorted, 99.9)),
                nanosToMs(sorted[sorted.length - 1]),
                meanReplicationLag,
                maxReplicationLag,
                termChanges,
                errors
        );
    }

    private static long percentile(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        int index = (int) Math.ceil((p / 100.0) * sorted.length) - 1;
        index = Math.max(0, Math.min(sorted.length - 1, index));
        return sorted[index];
    }

    private static double nanosToMs(long nanos) {
        return nanos / 1_000_000.0;
    }

    public static String markdownHeader() {
        return "| Scenario | Transport | Storage | Nodes | Clients | Ops | Ops/sec | p50 (ms) | p95 (ms) | p99 (ms) | p999 (ms) | Max (ms) | Lag (mean/max) | Term Δ | Errors |\n"
                + "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|";
    }

    public String toMarkdownRow() {
        return String.format(Locale.ROOT,
                "| %s | %s | %s | %d | %d | %d | %.1f | %.2f | %.2f | %.2f | %.2f | %.2f | %.1f / %d | %d | %d |",
                config.name(),
                config.transport().name().toLowerCase(Locale.ROOT),
                config.storage().name().toLowerCase(Locale.ROOT),
                config.clusterSize(),
                config.clientConcurrency(),
                opsCompleted,
                throughputOpsPerSec,
                p50Ms,
                p95Ms,
                p99Ms,
                p999Ms,
                maxMs,
                meanReplicationLag,
                maxReplicationLag,
                termChanges,
                errors
        );
    }
}
