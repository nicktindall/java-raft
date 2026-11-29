package au.id.tindall.distalg.raft.log;

import au.id.tindall.distalg.raft.log.entries.ClientRegistrationEntry;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.log.storage.InMemoryLogStorage;
import au.id.tindall.distalg.raft.log.storage.LogStorage;
import au.id.tindall.distalg.raft.log.storage.MemorySegmentLogStorage;
import au.id.tindall.distalg.raft.serialisation.IntegerIDSerializer;
import au.id.tindall.distalg.raft.state.InMemorySnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitFuture;
import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitFutures;
import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitLatch;
import static org.assertj.core.api.Assertions.assertThat;

class LogConcurrencyTest {

    private static final Term TERM_1 = new Term(1);
    private static final Term TERM_2 = new Term(2);

    @Test
    void truncationGenerationIncrementsOnTruncateAndSnapshotInstall() {
        Log log = new Log(new InMemoryLogStorage());
        assertThat(log.getTruncationGeneration()).isZero();

        log.appendEntries(0, List.of(entry(TERM_1, 1), entry(TERM_1, 2), entry(TERM_1, 3)));
        assertThat(log.getTruncationGeneration()).isZero();

        // Overwrite conflicting tail triggers truncation
        log.appendEntries(1, List.of(entry(TERM_2, 20)));
        assertThat(log.getTruncationGeneration()).isEqualTo(1L);

        // Snapshot install bumps truncationGeneration and advances commitIndex
        log.onSnapshotInstalled(new InMemorySnapshot(2, TERM_2, null));
        assertThat(log.getTruncationGeneration()).isEqualTo(2L);
        assertThat(log.getCommitIndex()).isEqualTo(2);
    }

    @Test
    void awaitWatermarkChangeWakesWhenCommitIndexAdvances() throws Exception {
        Log log = new Log(new InMemoryLogStorage());
        log.appendEntries(0, List.of(entry(TERM_1, 1), entry(TERM_1, 2)));

        CountDownLatch waiting = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Log.Watermarks> future = pool.submit(() -> {
                waiting.countDown();
                return log.awaitWatermarkChange(w -> w.commitIndex() > 0, TimeUnit.SECONDS.toNanos(5));
            });

            awaitLatch(waiting, 2, TimeUnit.SECONDS);
            Thread.sleep(20);
            log.advanceCommitIndex(2);

            assertThat(awaitFuture(future, 2, TimeUnit.SECONDS).commitIndex()).isEqualTo(2);
        }
    }

    @Test
    void awaitWatermarkChangeWakesOnAppend() throws Exception {
        Log log = new Log(new InMemoryLogStorage());
        CountDownLatch waiting = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Log.Watermarks> future = pool.submit(() -> {
                waiting.countDown();
                return log.awaitWatermarkChange(w -> w.lastLogIndex() > 0, TimeUnit.SECONDS.toNanos(5));
            });

            awaitLatch(waiting, 2, TimeUnit.SECONDS);
            Thread.sleep(20);
            log.appendEntries(0, List.of(entry(TERM_1, 1)));

            assertThat(awaitFuture(future, 2, TimeUnit.SECONDS).lastLogIndex()).isEqualTo(1);
        }
    }

    @Test
    void concurrentReadersAndSingleWriterWithTailTruncations_InMemory() throws Exception {
        runConcurrentReaderWriterStress(new InMemoryLogStorage());
    }

    @Test
    void concurrentReadersAndSingleWriterWithTailTruncations_Ffm(@TempDir Path tempDir) throws Exception {
        try (MemorySegmentLogStorage storage = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 250, tempDir, 0, false)) {
            runConcurrentReaderWriterStress(storage);
        }
    }

    private void runConcurrentReaderWriterStress(LogStorage storage) throws Exception {
        Log log = new Log(storage);
        AtomicBoolean writerDone = new AtomicBoolean(false);
        int committedTarget = 5_000;

        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < 8; r++) {
                readers.add(pool.submit(() -> {
                    while (!writerDone.get()) {
                        int committed = log.getCommitIndex();
                        if (committed > 0) {
                            ClientRegistrationEntry committedEntry = (ClientRegistrationEntry) log.getEntry(committed);
                            assertThat(committedEntry.getClientId()).isEqualTo(committed);
                        }
                        int last = log.getLastLogIndex();
                        if (last > 0) {
                            try {
                                LogEntry tailEntry = log.getEntry(last);
                                assertThat(tailEntry).isNotNull();
                                log.getEntries(Math.max(1, last - 5), 6);
                            } catch (IndexOutOfBoundsException expectedOnRacingTruncation) {
                                // Allowed when writer truncates uncommitted tail mid-read
                            }
                        }
                        Thread.onSpinWait();
                    }
                }));
            }

            // Single writer: append committed entries with periodic uncommitted tail truncations
            try {
                for (int i = 1; i <= committedTarget; i++) {
                    // Append speculative uncommitted tail entries from TERM_1
                    log.appendEntries(i - 1, List.of(entry(TERM_1, 10_000 + i), entry(TERM_1, 20_000 + i)));
                    // Overwrite/truncate with TERM_2 entry and commit it
                    log.appendEntries(i - 1, List.of(entry(TERM_2, i)));
                    log.advanceCommitIndex(i);
                }
            } finally {
                writerDone.set(true);
            }
            awaitFutures(readers);
            assertThat(log.getCommitIndex()).isEqualTo(committedTarget);
            assertThat(log.getTruncationGeneration()).isEqualTo(committedTarget);
        }
    }

    private static ClientRegistrationEntry entry(Term term, int clientId) {
        return new ClientRegistrationEntry(term, clientId);
    }
}
