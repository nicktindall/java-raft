package au.id.tindall.distalg.raft.log.storage;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.ClientRegistrationEntry;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.log.entries.StateMachineCommandEntry;
import au.id.tindall.distalg.raft.serialisation.IntegerIDSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitFutures;
import static au.id.tindall.distalg.raft.util.RandomTestUtil.randomByteArray;
import static au.id.tindall.distalg.raft.util.RandomTestUtil.randomIntValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MemorySegmentLogBlockTest {

    private Path logBlockPath;
    private MemorySegmentLogBlock logBlock;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws IOException {
        this.logBlockPath = tempDir.resolve("test.block");
        this.logBlock = new MemorySegmentLogBlock(IntegerIDSerializer.INSTANCE, 100, logBlockPath, 0, false);
    }

    @AfterEach
    void tearDown() {
        if (logBlock != null) {
            logBlock.close();
        }
    }

    @Test
    void canWriteAndReadEntry() {
        final StateMachineCommandEntry entry = randomEntry();
        logBlock.writeEntry(1, entry);
        assertThat(logBlock.readEntry(1)).usingRecursiveComparison().isEqualTo(entry);
    }

    @Test
    void canWriteAndReadWithSyncOnWrite(@TempDir Path tempDir) throws IOException {
        Path syncPath = tempDir.resolve("sync.block");
        try (MemorySegmentLogBlock syncBlock = new MemorySegmentLogBlock(IntegerIDSerializer.INSTANCE, 20, syncPath, 0, true)) {
            for (int i = 1; i <= 20; i++) {
                syncBlock.writeEntry(i, deterministicEntryForIndex(i));
            }
            for (int i = 1; i <= 20; i++) {
                assertThat(syncBlock.readEntry(i)).usingRecursiveComparison().isEqualTo(deterministicEntryForIndex(i));
            }
        }
        try (MemorySegmentLogBlock reopened = new MemorySegmentLogBlock(IntegerIDSerializer.INSTANCE, syncPath, true)) {
            for (int i = 1; i <= 20; i++) {
                assertThat(reopened.readEntry(i)).usingRecursiveComparison().isEqualTo(deterministicEntryForIndex(i));
            }
        }
    }

    @Test
    void canReadAndWriteOneHundredEntries() {
        for (int i = 1; i <= 100; i++) {
            final StateMachineCommandEntry entry = randomEntry();
            logBlock.writeEntry(i, entry);
            assertThat(logBlock.readEntry(i)).usingRecursiveComparison().isEqualTo(entry);
        }
    }

    @Test
    void willThrowWhenWriteEntryCalledWithNotNextIndex() {
        assertThatThrownBy(() -> logBlock.writeEntry(2, randomEntry()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Attempted to write 2, next expected index is 1");
    }

    @Test
    void willThrowWhenReadEntryCalledWithNonExistentIndex() {
        assertThatThrownBy(() -> logBlock.readEntry(1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Attempted to read index 1, file is empty");
    }

    @Test
    void canTruncateThenWriteMore() {
        for (int i = 1; i <= 50; i++) {
            logBlock.writeEntry(i, deterministicEntryForIndex(i));
        }
        logBlock.truncate(34);
        for (int i = 1; i < 34; i++) {
            assertThat(logBlock.readEntry(i)).usingRecursiveComparison().isEqualTo(deterministicEntryForIndex(i));
        }
        assertThatThrownBy(() -> logBlock.readEntry(34))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Attempted to read index 34, file contains indices 1 to 33");
        for (int i = 34; i <= 50; i++) {
            logBlock.writeEntry(i, deterministicEntryForIndex(i));
        }
        for (int i = 1; i <= 50; i++) {
            assertThat(logBlock.readEntry(i)).usingRecursiveComparison().isEqualTo(deterministicEntryForIndex(i));
        }
    }

    @Test
    void canTruncateAllEntries(@TempDir Path tempDir) throws IOException {
        try (MemorySegmentLogBlock blockStartingAt100 = new MemorySegmentLogBlock(
                IntegerIDSerializer.INSTANCE, 100, tempDir.resolve("100prev"), 100, false)) {
            for (int i = 101; i <= 111; i++) {
                blockStartingAt100.writeEntry(i, randomEntry());
            }
            blockStartingAt100.truncate(85);
            blockStartingAt100.writeEntry(101, randomEntry());
        }
    }

    @Test
    void canReadAndWriteAfterRestore() throws IOException {
        for (int i = 1; i <= 30; i++) {
            logBlock.writeEntry(i, deterministicEntryForIndex(i));
        }
        logBlock.close();
        logBlock = new MemorySegmentLogBlock(IntegerIDSerializer.INSTANCE, logBlockPath, false);
        for (int i = 31; i <= 35; i++) {
            logBlock.writeEntry(i, deterministicEntryForIndex(i));
        }
        for (int i = 1; i <= 35; i++) {
            assertThat(logBlock.readEntry(i)).usingRecursiveComparison().isEqualTo(deterministicEntryForIndex(i));
        }
    }

    @Test
    void canReadAndWriteAfterRestore_empty() throws IOException {
        logBlock.close();
        logBlock = new MemorySegmentLogBlock(IntegerIDSerializer.INSTANCE, logBlockPath, false);
        for (int i = 1; i <= 30; i++) {
            logBlock.writeEntry(i, deterministicEntryForIndex(i));
        }
        for (int i = 1; i <= 30; i++) {
            assertThat(logBlock.readEntry(i)).usingRecursiveComparison().isEqualTo(deterministicEntryForIndex(i));
        }
    }

    @Test
    void supportsConcurrentStatelessReadsWithoutCorruption() throws Exception {
        for (int i = 1; i <= 100; i++) {
            logBlock.writeEntry(i, deterministicEntryForIndex(i));
        }
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < 16; t++) {
                tasks.add(() -> {
                    for (int round = 0; round < 50; round++) {
                        for (int i = 1; i <= 100; i++) {
                            ClientRegistrationEntry entry = (ClientRegistrationEntry) logBlock.readEntry(i);
                            assertThat(entry.getTerm().getNumber()).isEqualTo(i);
                            assertThat(entry.getClientId()).isEqualTo(i);
                        }
                    }
                    return null;
                });
            }
            List<Future<Void>> futures = pool.invokeAll(tasks);
            awaitFutures(futures);
        }
    }

    @Test
    void readingAfterCloseThrowsIllegalStateExceptionInsteadOfCrashing() {
        logBlock.writeEntry(1, deterministicEntryForIndex(1));
        logBlock.closeWithoutForce();
        assertThatThrownBy(() -> logBlock.readEntry(1))
                .isInstanceOf(IllegalStateException.class);
    }

    private static LogEntry deterministicEntryForIndex(int index) {
        return new ClientRegistrationEntry(new Term(index), index);
    }

    private static StateMachineCommandEntry randomEntry() {
        return new StateMachineCommandEntry(new Term(randomIntValue()), randomIntValue(), randomIntValue(), randomIntValue(), randomByteArray());
    }
}
