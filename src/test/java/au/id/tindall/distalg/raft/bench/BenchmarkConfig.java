package au.id.tindall.distalg.raft.bench;

public record BenchmarkConfig(
        String name,
        Transport transport,
        Storage storage,
        int clusterSize,
        int clientConcurrency,
        int payloadBytes,
        long applyWorkMicros,
        long slowFollowerApplyMicros,
        long minNetworkDelayMicros,
        long maxNetworkDelayMicros,
        int warmupSeconds,
        int measureSeconds
) {
    public enum Transport {
        SIMULATED,
        NETTY
    }

    public enum Storage {
        MEMORY,
        MMAP,
        FFM,
        FFM_SYNC,
        FSYNC
    }
}
