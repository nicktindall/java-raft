package au.id.tindall.distalg.raft.cluster;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.ConfigurationEntry;
import au.id.tindall.distalg.raft.state.InMemorySnapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitBarrier;
import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitLatch;
import static org.assertj.core.api.Assertions.assertThat;

class ConfigurationTest {

    public static final int SERVER_ID = 123;
    public static final Duration ELECTION_TIMEOUT = Duration.ofMillis(5_000);
    private Configuration<Integer> configuration;

    @BeforeEach
    void setUp() {
        configuration = new Configuration<>(SERVER_ID, Set.of(SERVER_ID, 45, 67, 89), ELECTION_TIMEOUT);
    }

    @Test
    void willUpdateClusterMembersWhenConfigEntryAppended() {
        configuration.entryAppended(5, new ConfigurationEntry(Term.ZERO, Set.of(10, 11)));
        assertThat(configuration.getServers()).isEqualTo(Set.of(10, 11));

        configuration.entryAppended(6, new ConfigurationEntry(Term.ZERO, Set.of(12, 13)));
        assertThat(configuration.getServers()).isEqualTo(Set.of(12, 13));
    }

    @Test
    void willReturnAllOtherServerIds() {
        assertThat(configuration.getOtherServerIds()).isEqualTo(Set.of(45, 67, 89));
    }

    @Test
    void willReturnLocalId() {
        assertThat(configuration.getLocalId()).isEqualTo(SERVER_ID);
    }

    @Test
    void willReturnElectionTimeout() {
        assertThat(configuration.getElectionTimeout()).isEqualTo(ELECTION_TIMEOUT);
    }

    @Nested
    class IsQuorum {

        @Test
        void willReturnTrueWhenGreaterThanHalfOfServersIsIncluded() {
            assertThat(configuration.isQuorum(Set.of(SERVER_ID, 45, 67))).isTrue();
        }

        @Test
        void willReturnFalseWhenFewerThanHalfOfServersIsIncluded() {
            assertThat(configuration.isQuorum(Set.of(SERVER_ID))).isFalse();
        }

        @Test
        void willReturnFalseWhenExactlyHalfOfServersIsIncluded() {
            assertThat(configuration.isQuorum(Set.of(SERVER_ID, 45))).isFalse();
        }
    }

    @Nested
    class OnSnapshotInstalled {

        @Test
        void willUpdateClusterMembersWhenSnapshotConfigIsMoreUpToDate_SameTermHigherIndex() {
            configuration.onSnapshotInstalled(new InMemorySnapshot(300, Term.ZERO, new ConfigurationEntry(Term.ZERO, Set.of(10, 11))));
            assertThat(configuration.getServers()).isEqualTo(Set.of(10, 11));


            configuration.onSnapshotInstalled(new InMemorySnapshot(320, Term.ZERO, new ConfigurationEntry(Term.ZERO, Set.of(12, 13))));
            assertThat(configuration.getServers()).isEqualTo(Set.of(12, 13));
        }

        @Test
        void willUpdateClusterMembersWhenSnapshotConfigIsMoreUpToDate_HigherTermLowerIndex() {
            configuration.onSnapshotInstalled(new InMemorySnapshot(300, Term.ZERO, new ConfigurationEntry(Term.ZERO, Set.of(10, 11))));
            assertThat(configuration.getServers()).isEqualTo(Set.of(10, 11));


            configuration.onSnapshotInstalled(new InMemorySnapshot(290, new Term(1), new ConfigurationEntry(Term.ZERO, Set.of(12, 13))));
            assertThat(configuration.getServers()).isEqualTo(Set.of(12, 13));
        }

        @Test
        void willNotUpdateClusterMembersWhenSnapshotConfigIsLessUpToDate_SameTermLowerIndex() {
            configuration.onSnapshotInstalled(new InMemorySnapshot(300, Term.ZERO, new ConfigurationEntry(Term.ZERO, Set.of(10, 11))));
            assertThat(configuration.getServers()).isEqualTo(Set.of(10, 11));


            configuration.onSnapshotInstalled(new InMemorySnapshot(290, Term.ZERO, new ConfigurationEntry(Term.ZERO, Set.of(12, 13))));
            assertThat(configuration.getServers()).isEqualTo(Set.of(10, 11));
        }
    }

    @Nested
    class Concurrency {

        @Test
        void concurrentReadsNeverObservePartialOrCorruptedServerSetDuringUpdates() throws Exception {
            Set<Integer> initialServers = Set.of(SERVER_ID, 45, 67, 89);
            Set<Integer> configA = Set.of(SERVER_ID, 1, 2);
            Set<Integer> configB = Set.of(SERVER_ID, 3, 4);
            Set<Set<Integer>> validConfigs = Set.of(initialServers, configA, configB);
            Set<Set<Integer>> validOtherConfigs = Set.of(Set.of(45, 67, 89), Set.of(1, 2), Set.of(3, 4));

            int writerIterations = 5_000;
            int readerCount = 4;
            CountDownLatch start = new CountDownLatch(1);
            AtomicBoolean writerDone = new AtomicBoolean(false);

            Runnable writer = () -> {
                awaitLatch(start);
                try {
                    for (int i = 1; i <= writerIterations; i++) {
                        Set<Integer> next = (i % 2 == 0) ? configA : configB;
                        ConfigurationEntry entry = new ConfigurationEntry(new Term(1), next);
                        if (i % 4 == 0) {
                            configuration.onSnapshotInstalled(new InMemorySnapshot(i, new Term(1), entry));
                        } else {
                            configuration.entryAppended(i, entry);
                        }
                    }
                } finally {
                    writerDone.set(true);
                }
            };

            Runnable reader = () -> {
                awaitLatch(start);
                while (!writerDone.get()) {
                    Set<Integer> observed = Set.copyOf(configuration.getServers());
                    assertThat(validConfigs).contains(observed);
                    assertThat(validOtherConfigs).contains(configuration.getOtherServerIds());
                    assertThat(configuration.isQuorum(Set.of(SERVER_ID))).isFalse();
                }
            };

            try (ExecutorService executor = Executors.newFixedThreadPool(readerCount + 1)) {
                List<Future<?>> futures = new ArrayList<>();
                futures.add(executor.submit(writer));
                for (int r = 0; r < readerCount; r++) {
                    futures.add(executor.submit(reader));
                }
                start.countDown();
                for (Future<?> future : futures) {
                    future.get();
                }
            }
        }

        @Test
        void concurrentEntryAppendedAndStaleSnapshotInstalledKeepLatestConfiguration() throws Exception {
            int rounds = 2_000;
            CyclicBarrier barrier = new CyclicBarrier(2);

            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                for (int r = 0; r < rounds; r++) {
                    int round = r;
                    Term staleTerm = new Term(2 * round + 1);
                    Term newerTerm = new Term(2 * round + 2);
                    Set<Integer> staleServers = Set.of(SERVER_ID, 1, 2);
                    Set<Integer> newerServers = Set.of(SERVER_ID, 1_000 + round, 10_000 + round);
                    ConfigurationEntry newerEntry = new ConfigurationEntry(newerTerm, newerServers);
                    InMemorySnapshot staleSnapshot = new InMemorySnapshot(round + 1, staleTerm,
                            new ConfigurationEntry(staleTerm, staleServers));

                    Runnable appender = () -> {
                        awaitBarrier(barrier);
                        configuration.entryAppended(round + 1, newerEntry);
                    };

                    Runnable staleSnapshotInstaller = () -> {
                        awaitBarrier(barrier);
                        configuration.onSnapshotInstalled(staleSnapshot);
                    };

                    Future<?> appenderFuture = executor.submit(appender);
                    Future<?> snapshotFuture = executor.submit(staleSnapshotInstaller);
                    appenderFuture.get(10, TimeUnit.SECONDS);
                    snapshotFuture.get(10, TimeUnit.SECONDS);

                    assertThat(configuration.getServers()).isEqualTo(newerServers);
                }
            }
        }
    }
}