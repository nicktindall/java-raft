package au.id.tindall.distalg.raft.bench;

import au.id.tindall.distalg.raft.NettyTestClusterFactory;
import au.id.tindall.distalg.raft.Server;
import au.id.tindall.distalg.raft.ServerFactory;
import au.id.tindall.distalg.raft.bench.BenchmarkConfig.Storage;
import au.id.tindall.distalg.raft.bench.BenchmarkConfig.Transport;
import au.id.tindall.distalg.raft.client.responses.PendingResponseRegistryFactory;
import au.id.tindall.distalg.raft.client.sessions.ClientSessionStoreFactory;
import au.id.tindall.distalg.raft.clusterclient.ClusterClient;
import au.id.tindall.distalg.raft.comms.TestInfrastructureFactory;
import au.id.tindall.distalg.raft.comms.simulated.NetworkSimulation;
import au.id.tindall.distalg.raft.elections.ElectionSchedulerFactory;
import au.id.tindall.distalg.raft.log.LogFactory;
import au.id.tindall.distalg.raft.log.storage.MemorySegmentLogStorage;
import au.id.tindall.distalg.raft.log.storage.PersistentLogStorage;
import au.id.tindall.distalg.raft.processors.ProcessorManagerFactoryImpl;
import au.id.tindall.distalg.raft.processors.SleepStrategies;
import au.id.tindall.distalg.raft.replication.HeartbeatReplicationSchedulerFactory;
import au.id.tindall.distalg.raft.serialisation.IntegerIDSerializer;
import au.id.tindall.distalg.raft.serverstates.ServerStateType;
import au.id.tindall.distalg.raft.snapshotting.SnapshotHeuristic;
import au.id.tindall.distalg.raft.snapshotting.Snapshotter;
import au.id.tindall.distalg.raft.state.FileBasedPersistentState;
import au.id.tindall.distalg.raft.state.InMemoryPersistentState;
import au.id.tindall.distalg.raft.state.PersistentState;
import au.id.tindall.distalg.raft.statemachine.CommandExecutorFactory;
import au.id.tindall.distalg.raft.threading.NamedThreadFactory;
import au.id.tindall.distalg.raft.util.Closeables;
import au.id.tindall.distalg.raft.util.ExecutorUtil;
import au.id.tindall.distalg.raft.util.FileUtil;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Repeatable Raft performance benchmark harness (Stage 0 baseline and per-stage comparison).
 * <p>
 * System properties:
 * <ul>
 *   <li>{@code raftBench.mode} — {@code all} (default), {@code simulated}, or {@code netty}</li>
 *   <li>{@code raftBench.warmupSeconds} — warmup duration per scenario (default 2)</li>
 *   <li>{@code raftBench.measureSeconds} — measured duration per scenario (default 5)</li>
 *   <li>{@code raftBench.scenarios} — optional comma-separated substring filter on scenario names</li>
 *   <li>{@code raftBench.output} — optional path to write the Markdown report</li>
 * </ul>
 */
public class RaftBenchmarkRunner {

    private static final int HEARTBEAT_DELAY_MS = 200;
    private static final int MIN_ELECTION_TIMEOUT_MS = 300;
    private static final int MAX_ELECTION_TIMEOUT_MS = 500;
    private static final int MAX_BATCH_SIZE = 20;
    private static final long LEADER_WAIT_TIMEOUT_MS = 15_000;
    private static final long LAG_SAMPLE_INTERVAL_MS = 50;

    public static void main(String[] args) throws Exception {
        String mode = System.getProperty("raftBench.mode", "all").toLowerCase(Locale.ROOT);
        int warmupSeconds = Integer.getInteger("raftBench.warmupSeconds", 2);
        int measureSeconds = Integer.getInteger("raftBench.measureSeconds", 5);
        String scenarioFilter = System.getProperty("raftBench.scenarios", "").trim();
        String outputPath = System.getProperty("raftBench.output", "").trim();

        List<BenchmarkConfig> scenarios = buildScenarios(mode, warmupSeconds, measureSeconds, scenarioFilter);
        if (scenarios.isEmpty()) {
            System.err.println("No benchmark scenarios matched mode=" + mode + " scenarios=" + scenarioFilter);
            System.exit(1);
        }

        StringBuilder report = new StringBuilder();
        report.append("# Raft Benchmark Report\n\n");
        report.append("- **Timestamp:** ").append(Instant.now()).append('\n');
        report.append("- **Java:** ").append(System.getProperty("java.version"))
                .append(" (").append(System.getProperty("java.vm.name")).append(")\n");
        report.append("- **OS / CPUs:** ").append(System.getProperty("os.name"))
                .append(" ").append(System.getProperty("os.arch"))
                .append(", ").append(Runtime.getRuntime().availableProcessors()).append(" cores\n");
        report.append("- **Window:** ").append(warmupSeconds).append("s warmup + ")
                .append(measureSeconds).append("s measured per scenario\n\n");
        report.append(BenchmarkMetrics.markdownHeader()).append('\n');

        System.out.println(report);

        List<BenchmarkMetrics> results = new ArrayList<>();
        for (BenchmarkConfig config : scenarios) {
            BenchmarkMetrics metrics = runScenario(config);
            results.add(metrics);
            String row = metrics.toMarkdownRow();
            report.append(row).append('\n');
            System.out.println(row);
        }

        if (!outputPath.isEmpty()) {
            Path path = Path.of(outputPath);
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            Files.writeString(path, report.toString());
            System.out.println("\nWrote benchmark report to " + path.toAbsolutePath());
        }
    }

    private static List<BenchmarkConfig> buildScenarios(String mode, int warmupSeconds, int measureSeconds, String filter) {
        List<BenchmarkConfig> all = new ArrayList<>();
        if (mode.equals("all") || mode.equals("simulated")) {
            all.add(new BenchmarkConfig("sim-mem-c1-instant", Transport.SIMULATED, Storage.MEMORY, 3, 1, 32, 0, 0, 0, 0, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-mem-c8-instant", Transport.SIMULATED, Storage.MEMORY, 3, 8, 32, 0, 0, 0, 0, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-mem-c8-delay", Transport.SIMULATED, Storage.MEMORY, 3, 8, 32, 0, 0, 350, 1500, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-mmap-c8-delay", Transport.SIMULATED, Storage.MMAP, 3, 8, 32, 0, 0, 350, 1500, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-ffm-c8-delay", Transport.SIMULATED, Storage.FFM, 3, 8, 32, 0, 0, 350, 1500, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-ffm-sync-c8-delay", Transport.SIMULATED, Storage.FFM_SYNC, 3, 8, 32, 0, 0, 350, 1500, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-fsync-c8-delay", Transport.SIMULATED, Storage.FSYNC, 3, 8, 32, 0, 0, 350, 1500, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-mem-c8-heavy-apply", Transport.SIMULATED, Storage.MEMORY, 3, 8, 4096, 500, 0, 350, 1500, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("sim-mem-5node-lagging", Transport.SIMULATED, Storage.MEMORY, 5, 8, 32, 0, 5000, 350, 1500, warmupSeconds, measureSeconds));
        }
        if (mode.equals("all") || mode.equals("netty")) {
            all.add(new BenchmarkConfig("netty-mmap-c1", Transport.NETTY, Storage.MMAP, 3, 1, 32, 0, 0, 0, 0, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("netty-mmap-c8", Transport.NETTY, Storage.MMAP, 3, 8, 32, 0, 0, 0, 0, warmupSeconds, measureSeconds));
            all.add(new BenchmarkConfig("netty-fsync-c8", Transport.NETTY, Storage.FSYNC, 3, 8, 32, 0, 0, 0, 0, warmupSeconds, measureSeconds));
        }
        if (filter.isEmpty()) {
            return all;
        }
        List<String> tokens = Arrays.stream(filter.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        return all.stream()
                .filter(c -> tokens.stream().anyMatch(t -> c.name().contains(t)))
                .toList();
    }

    public static BenchmarkMetrics runScenario(BenchmarkConfig config) throws Exception {
        Path tempDir = (config.storage() == Storage.MEMORY) ? null : Files.createTempDirectory("raft-bench-" + config.name() + "-");
        Map<Integer, Server<Integer>> servers = new ConcurrentHashMap<>();
        TestInfrastructureFactory<Integer> clusterFactory = createInfrastructureFactory(config, servers);
        List<ClusterClient<Integer>> rawClients = new ArrayList<>();
        List<BenchmarkClient> benchClients = new ArrayList<>();
        ExecutorService clientPool = Executors.newFixedThreadPool(config.clientConcurrency(),
                NamedThreadFactory.forThreadGroup("bench-client-" + config.name()));
        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor(
                NamedThreadFactory.forSingleThread("bench-sampler-" + config.name()));

        try {
            Set<Integer> serverIds = new LinkedHashSet<>();
            for (int i = 1; i <= config.clusterSize(); i++) {
                serverIds.add(i);
            }

            int maxClientSessions = Math.max(16, config.clientConcurrency() * 2);
            for (int serverId : serverIds) {
                long applyMicros = (config.slowFollowerApplyMicros() > 0 && serverId == config.clusterSize())
                        ? config.slowFollowerApplyMicros()
                        : config.applyWorkMicros();
                ServerFactory<Integer> serverFactory = new ServerFactory<>(
                        clusterFactory,
                        new LogFactory(),
                        new PendingResponseRegistryFactory(),
                        new ClientSessionStoreFactory(),
                        maxClientSessions,
                        new CommandExecutorFactory(),
                        () -> new BenchmarkStateMachine(applyMicros),
                        new ElectionSchedulerFactory<>(MIN_ELECTION_TIMEOUT_MS, MAX_ELECTION_TIMEOUT_MS),
                        MAX_BATCH_SIZE,
                        new HeartbeatReplicationSchedulerFactory<>(HEARTBEAT_DELAY_MS),
                        Duration.ofMillis(MIN_ELECTION_TIMEOUT_MS),
                        Snapshotter::new,
                        false,
                        new ProcessorManagerFactoryImpl(SleepStrategies::yielding)
                );
                PersistentState<Integer> persistentState = createPersistentState(config.storage(), tempDir, serverId);
                Server<Integer> server = serverFactory.create(persistentState, serverIds, SnapshotHeuristic.NEVER_SNAPSHOT);
                servers.put(serverId, server);
            }

            servers.values().forEach(Server::start);
            waitForLeader(servers, LEADER_WAIT_TIMEOUT_MS);

            // Netty SimpleMeshClusterClient is thread-safe (ConcurrentHashMap) and registers as a mesh node,
            // so sharing one ClusterClient avoids clients discovering other client node IDs as Raft servers.
            // Simulated TestClusterClient uses an unsynchronized HashMap, so each worker gets its own instance.
            ClusterClient<Integer> sharedNettyClient = (config.transport() == Transport.NETTY)
                    ? clusterFactory.createClusterClient()
                    : null;
            if (sharedNettyClient != null) {
                rawClients.add(sharedNettyClient);
            }
            for (int i = 0; i < config.clientConcurrency(); i++) {
                ClusterClient<Integer> rawClient;
                if (sharedNettyClient != null) {
                    rawClient = sharedNettyClient;
                } else {
                    rawClient = clusterFactory.createClusterClient();
                    rawClients.add(rawClient);
                }
                BenchmarkClient benchClient = new BenchmarkClient(rawClient);
                benchClient.register();
                benchClients.add(benchClient);
            }

            byte[] payload = new byte[config.payloadBytes()];
            Arrays.fill(payload, (byte) 0x5A);

            AtomicBoolean running = new AtomicBoolean(true);
            AtomicBoolean recording = new AtomicBoolean(false);
            AtomicLong errorCount = new AtomicLong(0);
            CountDownLatch workersReady = new CountDownLatch(config.clientConcurrency());

            List<Future<long[]>> workerFutures = new ArrayList<>();
            for (int i = 0; i < config.clientConcurrency(); i++) {
                BenchmarkClient client = benchClients.get(i);
                workerFutures.add(clientPool.submit(() -> {
                    LongArray latencies = new LongArray(4096);
                    workersReady.countDown();
                    while (running.get()) {
                        try {
                            long latencyNanos = client.submitCommand(payload);
                            if (recording.get()) {
                                latencies.add(latencyNanos);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        } catch (Exception e) {
                            if (running.get()) {
                                errorCount.incrementAndGet();
                            }
                        }
                    }
                    return latencies.toArray();
                }));
            }

            workersReady.await(5, SECONDS);

            // Warmup phase
            if (config.warmupSeconds() > 0) {
                Thread.sleep(SECONDS.toMillis(config.warmupSeconds()));
            }

            // Measured phase
            int startTerm = currentMaxTerm(servers);
            AtomicLong lagSum = new AtomicLong(0);
            AtomicLong lagSamples = new AtomicLong(0);
            AtomicInteger maxLag = new AtomicInteger(0);
            AtomicInteger observedMaxTerm = new AtomicInteger(startTerm);

            long measureStartNanos = System.nanoTime();
            recording.set(true);

            ScheduledFuture<?> lagSampler = sampler.scheduleAtFixedRate(() -> {
                int term = currentMaxTerm(servers);
                observedMaxTerm.accumulateAndGet(term, Math::max);
                sampleReplicationLag(servers).ifPresent(lag -> {
                    lagSum.addAndGet(lag);
                    lagSamples.incrementAndGet();
                    maxLag.accumulateAndGet(lag, Math::max);
                });
            }, LAG_SAMPLE_INTERVAL_MS, LAG_SAMPLE_INTERVAL_MS, MILLISECONDS);

            Thread.sleep(SECONDS.toMillis(config.measureSeconds()));

            recording.set(false);
            long measureEndNanos = System.nanoTime();
            lagSampler.cancel(false);
            running.set(false);

            List<long[]> perWorker = new ArrayList<>();
            int totalSamples = 0;
            for (Future<long[]> future : workerFutures) {
                long[] samples = future.get(15, SECONDS);
                perWorker.add(samples);
                totalSamples += samples.length;
            }

            long[] merged = new long[totalSamples];
            int offset = 0;
            for (long[] samples : perWorker) {
                System.arraycopy(samples, 0, merged, offset, samples.length);
                offset += samples.length;
            }

            double elapsedSeconds = (measureEndNanos - measureStartNanos) / 1_000_000_000.0;
            double meanLag = lagSamples.get() > 0 ? (double) lagSum.get() / lagSamples.get() : 0.0;
            int termChanges = Math.max(0, observedMaxTerm.get() - startTerm);

            return BenchmarkMetrics.compute(
                    config,
                    merged,
                    elapsedSeconds,
                    meanLag,
                    maxLag.get(),
                    termChanges,
                    errorCount.get()
            );
        } finally {
            benchClients.forEach(Closeables::closeQuietly);
            rawClients.forEach(Closeables::closeQuietly);
            servers.values().forEach(Closeables::closeQuietly);
            Closeables.closeQuietly(clusterFactory);
            ExecutorUtil.shutdownAndAwaitTermination(clientPool, 5, SECONDS);
            ExecutorUtil.shutdownAndAwaitTermination(sampler, 2, SECONDS);
            if (tempDir != null) {
                FileUtil.deleteRecursively(tempDir);
            }
        }
    }

    private static TestInfrastructureFactory<Integer> createInfrastructureFactory(
            BenchmarkConfig config,
            Map<Integer, Server<Integer>> servers
    ) {
        return switch (config.transport()) {
            case SIMULATED -> NetworkSimulation.createDelayingReordering(
                    servers,
                    0.0f,
                    config.minNetworkDelayMicros(),
                    config.maxNetworkDelayMicros(),
                    MICROSECONDS
            );
            case NETTY -> new NettyTestClusterFactory(SleepStrategies::yielding);
        };
    }

    private static PersistentState<Integer> createPersistentState(Storage storage, Path tempDir, int serverId) {
        if (storage == Storage.MEMORY) {
            return new InMemoryPersistentState<>(serverId);
        }
        try {
            Path serverDir = tempDir.resolve(String.valueOf(serverId));
            Files.createDirectories(serverDir);
            if (storage == Storage.MMAP) {
                return FileBasedPersistentState.create(IntegerIDSerializer.INSTANCE, serverDir, serverId);
            }
            if (storage == Storage.FFM || storage == Storage.FFM_SYNC) {
                MemorySegmentLogStorage ffmLogStorage = new MemorySegmentLogStorage(
                        IntegerIDSerializer.INSTANCE,
                        serverDir.resolve("log"),
                        20,
                        storage == Storage.FFM_SYNC
                );
                return new FileBasedPersistentState<>(
                        ffmLogStorage,
                        serverDir.resolve("state"),
                        seq -> serverDir.resolve("snapshot." + seq),
                        serverDir.resolve("currentSnapshot"),
                        IntegerIDSerializer.INSTANCE,
                        serverId
                );
            }
            // FSYNC: FileBasedPersistentState backed by PersistentLogStorage (FileChannel with SYNC)
            PersistentLogStorage syncLogStorage = new PersistentLogStorage(IntegerIDSerializer.INSTANCE, serverDir.resolve("log"));
            return new FileBasedPersistentState<>(
                    syncLogStorage,
                    serverDir.resolve("state"),
                    seq -> serverDir.resolve("snapshot." + seq),
                    serverDir.resolve("currentSnapshot"),
                    IntegerIDSerializer.INSTANCE,
                    serverId
            );
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create persistent state for server " + serverId, e);
        }
    }

    private static void waitForLeader(Map<Integer, Server<Integer>> servers, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            boolean hasLeader = servers.values().stream()
                    .anyMatch(s -> s.getState().filter(st -> st == ServerStateType.LEADER).isPresent());
            if (hasLeader) {
                return;
            }
            Thread.sleep(20);
        }
        throw new IllegalStateException("No leader elected within " + timeoutMs + "ms");
    }

    private static int currentMaxTerm(Map<Integer, Server<Integer>> servers) {
        return servers.values().stream()
                .mapToInt(s -> s.getTerm().getNumber())
                .max()
                .orElse(0);
    }

    private static Optional<Integer> sampleReplicationLag(Map<Integer, Server<Integer>> servers) {
        Server<Integer> leader = null;
        for (Server<Integer> server : servers.values()) {
            if (server.getState().filter(st -> st == ServerStateType.LEADER).isPresent()) {
                leader = server;
                break;
            }
        }
        if (leader == null) {
            return Optional.empty();
        }
        int leaderLastIndex = leader.getLog().getLastLogIndex();
        int minFollowerIndex = leaderLastIndex;
        for (Server<Integer> server : servers.values()) {
            if (!server.getId().equals(leader.getId())) {
                minFollowerIndex = Math.min(minFollowerIndex, server.getLog().getLastLogIndex());
            }
        }
        return Optional.of(Math.max(0, leaderLastIndex - minFollowerIndex));
    }

    private static final class LongArray {
        private long[] data;
        private int size;

        LongArray(int initialCapacity) {
            this.data = new long[initialCapacity];
        }

        void add(long value) {
            if (size == data.length) {
                data = Arrays.copyOf(data, data.length * 2);
            }
            data[size++] = value;
        }

        long[] toArray() {
            return Arrays.copyOf(data, size);
        }
    }
}
