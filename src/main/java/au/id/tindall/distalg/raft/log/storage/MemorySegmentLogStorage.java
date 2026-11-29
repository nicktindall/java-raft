package au.id.tindall.distalg.raft.log.storage;

import au.id.tindall.distalg.raft.log.EntryStatus;
import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.serialisation.IDSerializer;
import au.id.tindall.distalg.raft.state.Snapshot;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static au.id.tindall.distalg.raft.log.storage.BufferedTruncationCalculator.calculateTruncation;
import static au.id.tindall.distalg.raft.util.Closeables.closeQuietly;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableList;
import static org.apache.logging.log4j.LogManager.getLogger;

/**
 * {@link LogStorage} implementation backed by FFM {@link MemorySegmentLogBlock}s.
 * Supports deterministic, safe unmapping via {@link java.lang.foreign.Arena#ofShared()},
 * stateless concurrent reads, and optional per-append range {@code force()}.
 */
public class MemorySegmentLogStorage implements LogStorage, Closeable {

    private static final Logger LOGGER = getLogger();
    private static final int DEFAULT_TRUNCATION_BUFFER = 20;
    private static final Pattern ENTRY_BLOCK_PATTERN = Pattern.compile("[0-9A-Fa-f]{10}\\.log");
    private static final int DEFAULT_ENTRIES_PER_BLOCK = 10_000;

    private final IDSerializer idSerializer;
    private final Path logDirectoryPath;
    private final AtomicInteger nextIndex = new AtomicInteger(1);
    private final int truncationBuffer;
    private final int entriesPerBlock;
    private final boolean syncOnWrite;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final NavigableMap<Integer, LogBlockHolder> logBlocks = new ConcurrentSkipListMap<>();
    private volatile Term prevTerm = Term.ZERO;
    private volatile int prevIndex;

    public MemorySegmentLogStorage(IDSerializer idSerializer, Path logDirectoryPath) {
        this(idSerializer, logDirectoryPath, DEFAULT_TRUNCATION_BUFFER, false);
    }

    public MemorySegmentLogStorage(IDSerializer idSerializer, Path logDirectoryPath, int truncationBuffer, boolean syncOnWrite) {
        this(idSerializer, DEFAULT_ENTRIES_PER_BLOCK, logDirectoryPath, truncationBuffer, syncOnWrite);
    }

    public MemorySegmentLogStorage(IDSerializer idSerializer, int entriesPerBlock, Path logDirectoryPath, int truncationBuffer, boolean syncOnWrite) {
        this.idSerializer = idSerializer;
        this.entriesPerBlock = entriesPerBlock;
        this.logDirectoryPath = logDirectoryPath;
        this.truncationBuffer = truncationBuffer;
        this.syncOnWrite = syncOnWrite;
        loadExistingState();
    }

    @Override
    public void add(int appendIndex, LogEntry entry) {
        rwLock.writeLock().lock();
        try {
            if (appendIndex != nextIndex.get()) {
                throw new IllegalArgumentException(format("Attempted to append to index %,d when next index is %,d", appendIndex, nextIndex.get()));
            }
            writeEntry(appendIndex, entry);
            nextIndex.incrementAndGet();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public void truncate(int fromIndex) {
        rwLock.writeLock().lock();
        try {
            final EntryStatus entryStatus = hasEntry(fromIndex);
            switch (entryStatus) {
                case PRESENT:
                    int blockId = blockIdForIndex(fromIndex);
                    logBlocks.get(blockId).getLogBlock().truncate(fromIndex);
                    logBlocks.tailMap(blockId, false).values()
                            .forEach(holder -> holder.getLogBlock().truncate(fromIndex));
                    nextIndex.set(fromIndex);
                    break;
                case BEFORE_START:
                    throw new IndexOutOfBoundsException("Can't truncate from before prevIndex (fromIndex=" + fromIndex + ")");
                case AFTER_END:
                    throw new IndexOutOfBoundsException("Can't truncate from after last index (fromIndex=" + fromIndex + ")");
                default:
                    throw new IllegalStateException("Unexpected EntryStatus " + entryStatus);
            }
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public LogEntry getEntry(int index) {
        rwLock.readLock().lock();
        try {
            return readEntry(index);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public List<LogEntry> getEntries() {
        rwLock.readLock().lock();
        try {
            List<LogEntry> entries = new ArrayList<>();
            for (int i = getFirstLogIndex(); i <= getLastLogIndex(); i++) {
                entries.add(readEntry(i));
            }
            return unmodifiableList(entries);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public List<LogEntry> getEntries(int fromIndexInclusive, int toIndexExclusive) {
        rwLock.readLock().lock();
        try {
            validateIndex(fromIndexInclusive);
            validateIndex(toIndexExclusive - 1);
            List<LogEntry> entries = new ArrayList<>();
            for (int i = fromIndexInclusive; i < toIndexExclusive; i++) {
                entries.add(readEntry(i));
            }
            return unmodifiableList(entries);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public void installSnapshot(Snapshot snapshot) {
        long startTime = System.nanoTime();
        rwLock.writeLock().lock();
        try {
            BufferedTruncationCalculator.TruncationDetails td = calculateTruncation(snapshot, this, truncationBuffer);
            final List<Integer> blocksToDelete = logBlocks.entrySet().stream()
                    .filter(val -> lastIndexInBlockId(val.getValue().blockId) <= td.getNewPrevIndex())
                    .map(Map.Entry::getKey)
                    .toList();
            if (!blocksToDelete.isEmpty()) {
                final Optional<Integer> firstBlockToRetain = logBlocks.entrySet().stream()
                        .filter(entry -> firstIndexInBlockId(entry.getValue().blockId) > td.getNewPrevIndex())
                        .map(Map.Entry::getKey)
                        .findFirst();
                if (firstBlockToRetain.isPresent()) {
                    final LogBlockHolder firstBlockToRetainHolder = logBlocks.get(firstBlockToRetain.get());
                    Term newPrevTerm = readEntry(firstBlockToRetainHolder.getLogBlock().getPrevIndex()).getTerm();
                    firstBlockToRetainHolder.getLogBlock().setPrevTerm(newPrevTerm);
                }
                for (Integer btd : blocksToDelete) {
                    LogBlockHolder removed = logBlocks.remove(btd);
                    if (removed != null) {
                        removed.delete();
                    }
                }
                if (logBlocks.isEmpty()) {
                    final int blockIdForNewIndex = blockIdForIndex(td.getNewPrevIndex());
                    final LogBlockHolder newFirstLogBlock = new LogBlockHolder(
                            idSerializer,
                            logDirectoryPath.resolve(filenameForPrevIndex(blockIdForNewIndex)),
                            blockIdForNewIndex,
                            td.getNewPrevIndex(),
                            entriesPerBlock - (td.getNewPrevIndex() % entriesPerBlock),
                            syncOnWrite
                    );
                    logBlocks.put(blockIdForNewIndex, newFirstLogBlock);
                    newFirstLogBlock.getLogBlock().setPrevTerm(td.getNewPrevTerm());
                    nextIndex.set(snapshot.getLastIndex() + 1);
                }
                MemorySegmentLogBlock firstBlock = logBlocks.firstEntry().getValue().getLogBlock();
                prevIndex = firstBlock.getPrevIndex();
                prevTerm = firstBlock.getPrevTerm();
            }
        } finally {
            rwLock.writeLock().unlock();
        }

        final long truncateDurationMicros = (System.nanoTime() - startTime) / 1_000;
        if (truncateDurationMicros > 500) {
            LOGGER.debug("Took {}us to truncate head of FFM log", truncateDurationMicros);
        }
    }

    private int firstIndexInBlockId(int blockId) {
        if (blockId == 0) {
            return 1;
        }
        return lastIndexInBlockId(blockId - 1) + 1;
    }

    private int lastIndexInBlockId(int blockId) {
        return (blockId + 1) * entriesPerBlock;
    }

    private LogEntry readEntry(int index) {
        final EntryStatus entryStatus = hasEntry(index);
        switch (entryStatus) {
            case PRESENT:
                int blockId = blockIdForIndex(index);
                final LogBlockHolder logBlockHolder = logBlocks.get(blockId);
                if (logBlockHolder == null) {
                    throw new IndexOutOfBoundsException(format("Block %d for index %d has been compacted", blockId, index));
                }
                return logBlockHolder.getLogBlock().readEntry(index);
            case AFTER_END:
                throw new IndexOutOfBoundsException(format("Index is after end of log (%d > %d)", index, nextIndex.get() - 1));
            case BEFORE_START:
                throw new IndexOutOfBoundsException(format("Index has been truncated by log compaction (%d <= %d)", index, prevIndex));
            default:
                throw new IllegalStateException("Unexpected EntryStatus " + entryStatus);
        }
    }

    private void writeEntry(int index, LogEntry entry) {
        int blockId = blockIdForIndex(index);
        LogBlockHolder logBlockHolder = logBlocks.get(blockId);
        if (logBlockHolder == null) {
            logBlockHolder = new LogBlockHolder(
                    idSerializer,
                    logDirectoryPath.resolve(filenameForPrevIndex(blockId)),
                    blockId,
                    index - 1,
                    entriesPerBlock,
                    syncOnWrite
            );
            logBlocks.put(blockId, logBlockHolder);
        }
        logBlockHolder.getLogBlock().writeEntry(index, entry);
    }

    @Override
    public int getPrevIndex() {
        return prevIndex;
    }

    @Override
    public Term getPrevTerm() {
        return prevTerm;
    }

    @Override
    public int size() {
        return nextIndex.get() - prevIndex - 1;
    }

    private void loadExistingState() {
        try {
            Predicate<String> matchPredicate = ENTRY_BLOCK_PATTERN.asMatchPredicate();
            Files.createDirectories(logDirectoryPath);
            try (final Stream<Path> directoryListing = Files.list(logDirectoryPath)) {
                directoryListing.filter(path -> matchPredicate.test(path.getFileName().toString()))
                        .sorted()
                        .map(p -> new LogBlockHolder(idSerializer, p, syncOnWrite))
                        .forEach(lbh -> logBlocks.put(lbh.blockId, lbh));
            }
            final List<LogBlockHolder> allBlocks = new ArrayList<>(logBlocks.values());
            if (!allBlocks.isEmpty()) {
                final MemorySegmentLogBlock firstBlock = allBlocks.getFirst().getLogBlock();
                prevTerm = firstBlock.getPrevTerm();
                prevIndex = firstBlock.getPrevIndex();
                nextIndex.set(1);
                for (int i = allBlocks.size() - 1; i >= 0; i--) {
                    final MemorySegmentLogBlock lastBlock = allBlocks.get(i).getLogBlock();
                    final int entryCount = lastBlock.getEntryCount();
                    if (entryCount > 0) {
                        nextIndex.set(lastBlock.getPrevIndex() + entryCount + 1);
                        break;
                    }
                }
            } else {
                final LogBlockHolder firstLogBlock = new LogBlockHolder(
                        idSerializer,
                        logDirectoryPath.resolve(filenameForPrevIndex(0)),
                        0,
                        0,
                        entriesPerBlock,
                        syncOnWrite
                );
                firstLogBlock.getLogBlock().setPrevTerm(Term.ZERO);
                logBlocks.put(0, firstLogBlock);
                prevTerm = Term.ZERO;
                prevIndex = 0;
                nextIndex.set(1);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Couldn't load existing state", e);
        }
    }

    private int blockIdForIndex(int index) {
        int zeroBasedIndex = index - 1;
        return zeroBasedIndex / entriesPerBlock;
    }

    private String filenameForPrevIndex(int blockId) {
        return String.format("%010x.log", blockId);
    }

    @Override
    public void close() {
        closeQuietly(logBlocks);
    }

    private static class LogBlockHolder implements Closeable {

        private final IDSerializer idSerializer;
        private final int blockId;
        private final Path logBlockFile;
        private final boolean syncOnWrite;
        private volatile MemorySegmentLogBlock logBlock;

        public LogBlockHolder(IDSerializer idSerializer, Path logBlockFile, boolean syncOnWrite) {
            this.idSerializer = idSerializer;
            this.logBlockFile = logBlockFile;
            this.syncOnWrite = syncOnWrite;
            this.blockId = Integer.parseInt(logBlockFile.getFileName().toString().substring(0, 10), 16);
        }

        public LogBlockHolder(IDSerializer idSerializer, Path logBlockFile, int blockId, int prevIndex, int blockLength, boolean syncOnWrite) {
            this.idSerializer = idSerializer;
            this.logBlockFile = logBlockFile;
            this.blockId = blockId;
            this.syncOnWrite = syncOnWrite;
            try {
                this.logBlock = new MemorySegmentLogBlock(idSerializer, blockLength, logBlockFile, prevIndex, syncOnWrite);
            } catch (IOException e) {
                throw new IllegalStateException("Error creating FFM log block", e);
            }
        }

        public MemorySegmentLogBlock getLogBlock() {
            MemorySegmentLogBlock block = logBlock;
            if (block == null) {
                synchronized (this) {
                    block = logBlock;
                    if (block == null) {
                        try {
                            block = new MemorySegmentLogBlock(idSerializer, logBlockFile, syncOnWrite);
                            logBlock = block;
                        } catch (IOException e) {
                            throw new IllegalStateException("Couldn't load FFM log block " + logBlockFile.toAbsolutePath(), e);
                        }
                    }
                }
            }
            return block;
        }

        public void delete() {
            MemorySegmentLogBlock block = logBlock;
            if (block != null) {
                block.closeWithoutForce();
            }
            try {
                Files.deleteIfExists(logBlockFile);
            } catch (IOException e) {
                LOGGER.error("Error deleting log block file {}", logBlockFile.toAbsolutePath(), e);
            }
        }

        @Override
        public void close() {
            closeQuietly(logBlock);
        }
    }
}
