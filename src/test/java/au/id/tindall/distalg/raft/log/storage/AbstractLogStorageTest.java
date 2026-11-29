package au.id.tindall.distalg.raft.log.storage;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.ClientRegistrationEntry;
import au.id.tindall.distalg.raft.log.entries.ConfigurationEntry;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.state.InMemorySnapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static au.id.tindall.distalg.raft.log.EntryStatus.AFTER_END;
import static au.id.tindall.distalg.raft.log.EntryStatus.BEFORE_START;
import static au.id.tindall.distalg.raft.log.EntryStatus.PRESENT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

abstract class AbstractLogStorageTest<L extends LogStorage> {

    public static final Term TERM = new Term(0);
    private final AtomicInteger entryIndex = new AtomicInteger(1);

    protected L storage;

    @BeforeEach
    void setUp() throws IOException {
        entryIndex.set(1);
        storage = createLogStorage();
    }

    protected abstract L createLogStorage() throws IOException;

    protected abstract L createLogStorageWithTruncationBuffer(int truncationBuffer) throws IOException;

    protected int nextEntryIndex() {
        return entryIndex.getAndIncrement();
    }

    @Nested
    class Add {

        @Test
        void willAddWhenIndexMatches() {
            List<LogEntry> entries = List.of(
                    new ClientRegistrationEntry(TERM, 123),
                    new ClientRegistrationEntry(TERM, 456),
                    new ClientRegistrationEntry(TERM, 789)
            );
            entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
            assertThat(storage.getEntries()).usingFieldByFieldElementComparator()
                    .isEqualTo(entries);
        }

        @Test
        void willThrowWhenIndexDoesNotMatch() {
            final ClientRegistrationEntry logEntry = new ClientRegistrationEntry(TERM, 123);
            assertThatThrownBy(() -> storage.add(2, logEntry))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void willTruncate() {
        List<LogEntry> entries = List.of(
                new ClientRegistrationEntry(TERM, 123),
                new ClientRegistrationEntry(TERM, 456),
                new ClientRegistrationEntry(TERM, 789)
        );
        entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
        storage.truncate(2);
        ClientRegistrationEntry next = new ClientRegistrationEntry(TERM, 111);
        storage.add(2, next);
        assertThat(storage.getEntries()).usingFieldByFieldElementComparator()
                .isEqualTo(List.of(entries.get(0), next));
    }

    @Test
    void willTruncateToZero() {
        List<LogEntry> entries = List.of(
                new ClientRegistrationEntry(TERM, 123),
                new ClientRegistrationEntry(TERM, 456),
                new ClientRegistrationEntry(TERM, 789)
        );
        entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
        storage.truncate(1);
        ClientRegistrationEntry next = new ClientRegistrationEntry(TERM, 111);
        storage.add(1, next);
        assertThat(storage.getEntries()).usingFieldByFieldElementComparator()
                .isEqualTo(List.of(next));
    }

    @Test
    void willGetEntry() {
        List<LogEntry> entries = List.of(
                new ClientRegistrationEntry(TERM, 123),
                new ClientRegistrationEntry(TERM, 456)
        );
        entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
        for (int i = 0; i < 2; i++) {
            assertThat(storage.getEntry(i + 1)).usingRecursiveComparison().isEqualTo(entries.get(i));
        }
    }

    @Test
    void willGetAllEntries() {
        List<LogEntry> entries = List.of(
                new ClientRegistrationEntry(TERM, 123),
                new ClientRegistrationEntry(TERM, 456),
                new ClientRegistrationEntry(TERM, 789)
        );
        entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
        assertThat(storage.getEntries()).usingFieldByFieldElementComparator()
                .isEqualTo(entries);
    }

    @Test
    void willGetEntries() {
        List<LogEntry> entries = List.of(
                new ClientRegistrationEntry(TERM, 123),
                new ClientRegistrationEntry(TERM, 456),
                new ClientRegistrationEntry(TERM, 789)

        );
        entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
        assertThat(storage.getEntries(1, 3)).usingFieldByFieldElementComparator()
                .isEqualTo(entries.subList(0, 2));
    }

    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    @Nested
    class InstallSnapshot {

        List<LogEntry> entries = List.of(
                new ClientRegistrationEntry(TERM, 123),
                new ClientRegistrationEntry(TERM, 456),
                new ClientRegistrationEntry(TERM, 789),
                new ClientRegistrationEntry(TERM, 987),
                new ClientRegistrationEntry(TERM, 876)
        );

        Stream<Arguments> params() {
            return IntStream.range(1, 6)
                    .mapToObj(i -> Arguments.of(Named.of("Truncated up to " + i, i)));
        }

        void populateThenSnapshot(int lastIndex) {
            entries.forEach(entry -> storage.add(nextEntryIndex(), entry));
            storage.installSnapshot(new InMemorySnapshot(lastIndex, TERM, new ConfigurationEntry(TERM, Set.of(1, 2, 3))));
        }

        @Test
        void willReturnCorrectEntriesAfterWholeLogIsSnapshotted() {
            populateThenSnapshot(10);
            final ClientRegistrationEntry entry = new ClientRegistrationEntry(TERM, 99999);
            storage.add(11, entry);
            assertThat(storage.getEntries()).usingFieldByFieldElementComparator().isEqualTo(List.of(entry));
        }

        @ParameterizedTest
        @MethodSource("params")
        void willReturnCorrectEntriesIndividuallyAfterLogIsSnapshotted(int lastIndex) {
            populateThenSnapshot(lastIndex);
            IntStream.range(1, lastIndex + 5).forEach(i -> {
                if (i <= lastIndex) {
                    assertThatThrownBy(() -> storage.getEntry(i))
                            .isInstanceOf(IndexOutOfBoundsException.class)
                            .hasMessage(String.format("Index has been truncated by log compaction (%d <= %d)", i, lastIndex));
                } else if (i > 5) {
                    assertThatThrownBy(() -> storage.getEntry(i))
                            .isInstanceOf(IndexOutOfBoundsException.class)
                            .hasMessage(String.format("Index is after end of log (%d > 5)", i));
                } else {
                    assertThat(storage.getEntry(i)).usingRecursiveComparison().isEqualTo(entries.get(i - 1));
                }
            });
        }

        @Test
        void willReturnCorrectEntriesAfterWholeLogIsSnapshottedExact() {
            populateThenSnapshot(5);
            final ClientRegistrationEntry entry = new ClientRegistrationEntry(TERM, 99999);
            storage.add(6, entry);
            assertThat(storage.getEntries()).usingFieldByFieldElementComparator().isEqualTo(List.of(entry));
        }

        @ParameterizedTest
        @MethodSource("params")
        void willCorrectlyReportSize(int lastIndex) {
            populateThenSnapshot(lastIndex);
            assertThat(storage.size()).isEqualTo(5 - lastIndex);
        }

        @ParameterizedTest
        @MethodSource("params")
        void willCorrectlyReportFirstLogIndex(int lastIndex) {
            populateThenSnapshot(lastIndex);
            assertThat(storage.getFirstLogIndex()).isEqualTo(lastIndex + 1);
        }

        @ParameterizedTest
        @MethodSource("params")
        void willCorrectlyReportLastLogIndex(int lastIndex) {
            populateThenSnapshot(lastIndex);
            assertThat(storage.getLastLogIndex()).isEqualTo(5);
        }

        @ParameterizedTest
        @MethodSource("params")
        void willCorrectlyReportPrevIndex(int lastIndex) {
            populateThenSnapshot(lastIndex);
            assertThat(storage.getPrevIndex()).isEqualTo(lastIndex);
        }

        @ParameterizedTest
        @MethodSource("params")
        void willCorrectlyReturnAllEntries(int lastIndex) {
            populateThenSnapshot(lastIndex);
            assertThat(storage.getEntries()).usingFieldByFieldElementComparator()
                    .isEqualTo(entries.subList(lastIndex, entries.size()));
        }

        @ParameterizedTest
        @MethodSource("params")
        void willCorrectlyIdentifyIfAnIndexIsPresent(int lastIndex) {
            populateThenSnapshot(lastIndex);
            for (int i = 1; i < lastIndex + 5; i++) {
                assertThat(storage.hasEntry(i)).isEqualTo(i <= lastIndex ? BEFORE_START : i > 5 ? AFTER_END : PRESENT);
            }
        }

        @ParameterizedTest(name = "truncation with buffer, populated ({0})")
        @MethodSource("params")
        void willLeaveTruncationBufferEntriesWhenConfigured(int lastIndex) throws IOException {
            final int truncationBufferSize = 3;
            storage = createLogStorageWithTruncationBuffer(truncationBufferSize);
            populateThenSnapshot(lastIndex);
            assertThat(storage.getEntries()).usingFieldByFieldElementComparator()
                    .isEqualTo(entries.subList(Math.max(lastIndex - truncationBufferSize, 0), entries.size()));
            assertThat(storage.size())
                    .isEqualTo(Math.min(5, 5 - lastIndex + truncationBufferSize));
            assertThat(storage.getPrevIndex())
                    .isEqualTo(Math.max(lastIndex - truncationBufferSize, 0));
            assertThat(storage.getLastLogIndex())
                    .isEqualTo(5);
            assertThat(storage.getNextLogIndex())
                    .isEqualTo(6);
        }

        @ParameterizedTest(name = "truncation with buffer, empty state ({0})")
        @MethodSource("params")
        void willLeaveTruncationBufferEntriesWhenConfigured_EmptyInitialSize(int lastIndex) throws IOException {
            final int truncationBufferSize = 3;
            storage = createLogStorageWithTruncationBuffer(truncationBufferSize);
            storage.installSnapshot(new InMemorySnapshot(lastIndex, TERM, new ConfigurationEntry(TERM, Set.of(1, 2, 3))));
            assertThat(storage.getEntries()).isEmpty();
            assertThat(storage.size()).isZero();
            assertThat(storage.getPrevIndex()).isEqualTo(lastIndex);
            assertThat(storage.getLastLogIndex()).isEqualTo(lastIndex);
            assertThat(storage.getNextLogIndex()).isEqualTo(lastIndex + 1);
        }
    }

    protected int concurrencyTestIterations() {
        return 5_000;
    }

    @Nested
    class Concurrency {

        @Test
        void supportsConcurrentReadsDuringAppendsTruncationsAndCompaction() throws Exception {
            int totalCommitted = concurrencyTestIterations();
            int snapshotInterval = Math.max(10, totalCommitted / 20);
            AtomicBoolean writerDone = new AtomicBoolean(false);
            AtomicInteger committed = new AtomicInteger(0);
            CountDownLatch readersStarted = new CountDownLatch(8);

            Runnable reader = readerTask(writerDone, committed, readersStarted);
            Runnable writer = writerTask(totalCommitted, snapshotInterval, committed, writerDone);

            try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
                List<Future<?>> readers = new ArrayList<>();
                for (int r = 0; r < 8; r++) {
                    readers.add(pool.submit(reader));
                }

                assertThat(readersStarted.await(5, TimeUnit.SECONDS)).isTrue();
                writer.run();

                for (Future<?> future : readers) {
                    future.get(10, TimeUnit.SECONDS);
                }
            }

            assertThat(storage.getLastLogIndex()).isEqualTo(totalCommitted);
            for (int i = storage.getFirstLogIndex(); i <= totalCommitted; i++) {
                ClientRegistrationEntry entry = (ClientRegistrationEntry) storage.getEntry(i);
                assertThat(entry.getClientId()).isEqualTo(i);
            }
        }

        private Runnable readerTask(AtomicBoolean writerDone, AtomicInteger committed, CountDownLatch readersStarted) {
            return () -> {
                readersStarted.countDown();
                while (!writerDone.get()) {
                    int first = storage.getFirstLogIndex();
                    int last = storage.getLastLogIndex();
                    if (last >= first) {
                        try {
                            int committedSnapshot = committed.get();
                            for (int idx = first; idx <= last; idx++) {
                                ClientRegistrationEntry entry = (ClientRegistrationEntry) storage.getEntry(idx);
                                if (idx <= committedSnapshot) {
                                    assertThat(entry.getClientId()).isEqualTo(idx);
                                } else {
                                    assertThat(entry.getClientId()).isIn(idx, 10_000 + idx, 20_000 + idx);
                                }
                            }
                            storage.getEntries(first, last + 1);
                        } catch (IndexOutOfBoundsException expectedOnRacingCompactionOrTruncation) {
                            // Expected when writer compacts head or truncates uncommitted tail mid-sweep
                        }
                    }
                    Thread.onSpinWait();
                }
            };
        }

        private Runnable writerTask(int totalCommitted, int snapshotInterval, AtomicInteger committed, AtomicBoolean writerDone) {
            return () -> {
                for (int i = 1; i <= totalCommitted; i++) {
                    // Append speculative tail, truncate it, then append final committed entry
                    storage.add(i, new ClientRegistrationEntry(TERM, 10_000 + i));
                    storage.add(i + 1, new ClientRegistrationEntry(TERM, 20_000 + i + 1));
                    storage.truncate(i);
                    storage.add(i, new ClientRegistrationEntry(TERM, i));
                    committed.set(i);
                    if (i > snapshotInterval && i % snapshotInterval == 0) {
                        storage.installSnapshot(new InMemorySnapshot(i - 5, TERM, new ConfigurationEntry(TERM, Set.of(1, 2, 3))));
                    }
                }
                writerDone.set(true);
            };
        }
    }
}