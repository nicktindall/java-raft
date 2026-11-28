package au.id.tindall.distalg.raft.log.storage;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.ClientRegistrationEntry;
import au.id.tindall.distalg.raft.log.entries.ConfigurationEntry;
import au.id.tindall.distalg.raft.serialisation.IntegerIDSerializer;
import au.id.tindall.distalg.raft.state.InMemorySnapshot;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Collections;

import static org.apache.logging.log4j.LogManager.getLogger;
import static org.assertj.core.api.Assertions.assertThat;

class MemorySegmentLogStorageTest extends AbstractLogStorageTest<MemorySegmentLogStorage> {

    private static final Logger LOGGER = getLogger();

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path tempDir;

    @Override
    protected MemorySegmentLogStorage createLogStorage() {
        return new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 1, tempDir, 0, false);
    }

    @Override
    protected MemorySegmentLogStorage createLogStorageWithTruncationBuffer(int truncationBuffer) {
        return new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 1, tempDir, truncationBuffer, false);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3, 10, 100, 10_000})
    void worksAsExpectedForDifferentBlockSizes(int blockSize, @TempDir Path blockTempDir) {
        try (MemorySegmentLogStorage logStorage = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, blockSize, blockTempDir, 0, false)) {
            for (int i = 1; i <= 1000; i++) {
                logStorage.add(i, new ClientRegistrationEntry(new Term(i), i));
            }
            verifyAllEntriesArePresent(logStorage, 1, 1000);
            for (int i = 1000; i >= 500; i--) {
                logStorage.truncate(i);
                verifyAllEntriesArePresent(logStorage, 1, i - 1);
            }
            for (int i = 500; i <= 1000; i++) {
                logStorage.add(i, new ClientRegistrationEntry(new Term(i), i));
            }
            verifyAllEntriesArePresent(logStorage, 1, 1000);
            for (int i = 1; i <= 500; i++) {
                logStorage.installSnapshot(new InMemorySnapshot(i, Term.ZERO, new ConfigurationEntry(Term.ZERO, Collections.emptySet())));
                verifyAllEntriesArePresent(logStorage, i + 1, 600);
            }
            for (int i = 501; i <= 800; i += 10) {
                logStorage.installSnapshot(new InMemorySnapshot(i, Term.ZERO, new ConfigurationEntry(Term.ZERO, Collections.emptySet())));
                verifyAllEntriesArePresent(logStorage, i + 1, 1_000);
            }
        }
    }

    @Test
    void willRestoreFromDisk() {
        for (int i = 1; i <= 100; i++) {
            storage.add(i, new ClientRegistrationEntry(new Term(i), i));
        }
        assertThat(storage.getPrevIndex()).isZero();
        assertThat(storage.getLastLogIndex()).isEqualTo(100);

        storage.close();
        storage = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 1, tempDir, 1, false);
        assertThat(storage.getPrevIndex()).isZero();
        assertThat(storage.getLastLogIndex()).isEqualTo(100);

        for (int i = 101; i <= 110; i++) {
            storage.add(i, new ClientRegistrationEntry(new Term(i), i));
        }
        assertThat(storage.getPrevIndex()).isZero();
        assertThat(storage.getLastLogIndex()).isEqualTo(110);

        verifyAllEntriesArePresent(storage, 1, 110);
    }

    @Test
    void willRestoreFromDiskAfterTruncate() {
        for (int i = 1; i <= 100; i++) {
            storage.add(i, new ClientRegistrationEntry(new Term(i), i));
        }
        storage.truncate(76);
        assertThat(storage.getPrevIndex()).isEqualTo(0);
        assertThat(storage.getLastLogIndex()).isEqualTo(75);

        storage.close();
        storage = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 1, tempDir, 1, false);
        assertThat(storage.getPrevIndex()).isEqualTo(0);
        assertThat(storage.getLastLogIndex()).isEqualTo(75);

        verifyAllEntriesArePresent(storage, 1, 75);
    }

    @Test
    void willRestoreFromDiskAfterSnapshot() {
        for (int i = 1; i <= 100; i++) {
            storage.add(i, new ClientRegistrationEntry(new Term(i), i));
        }
        storage.installSnapshot(new InMemorySnapshot(35, Term.ZERO, null));
        assertThat(storage.getPrevIndex()).isEqualTo(35);
        assertThat(storage.getLastLogIndex()).isEqualTo(100);

        storage.close();
        storage = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 1, tempDir, 1, false);
        assertThat(storage.getPrevIndex()).isEqualTo(35);
        assertThat(storage.getLastLogIndex()).isEqualTo(100);

        for (int i = 101; i <= 110; i++) {
            storage.add(i, new ClientRegistrationEntry(new Term(i), i));
        }
        assertThat(storage.getPrevIndex()).isEqualTo(35);
        assertThat(storage.getLastLogIndex()).isEqualTo(110);

        verifyAllEntriesArePresent(storage, 36, 110);
    }

    @Test
    void worksWithSyncOnWrite(@TempDir Path syncDir) {
        try (MemorySegmentLogStorage syncStorage = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 10, syncDir, 0, true)) {
            for (int i = 1; i <= 25; i++) {
                syncStorage.add(i, new ClientRegistrationEntry(new Term(i), i));
            }
            verifyAllEntriesArePresent(syncStorage, 1, 25);
        }
        try (MemorySegmentLogStorage reopened = new MemorySegmentLogStorage(IntegerIDSerializer.INSTANCE, 10, syncDir, 0, true)) {
            assertThat(reopened.getLastLogIndex()).isEqualTo(25);
            verifyAllEntriesArePresent(reopened, 1, 25);
        }
    }

    private void verifyAllEntriesArePresent(MemorySegmentLogStorage logStorage, int firstIndexInclusive, int lastIndexInclusive) {
        for (int i = firstIndexInclusive; i <= lastIndexInclusive; i++) {
            try {
                final ClientRegistrationEntry entry = (ClientRegistrationEntry) logStorage.getEntry(i);
                assertThat(entry.getTerm().getNumber()).isEqualTo(i);
                assertThat(entry.getClientId()).isEqualTo(i);
            } catch (Exception e) {
                LOGGER.error("Failed to read entry {}", i);
                throw e;
            }
        }
    }
}
