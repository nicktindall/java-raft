package au.id.tindall.distalg.raft.log.storage;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.serialisation.IDSerializer;
import au.id.tindall.distalg.raft.serialisation.MemorySegmentIO;
import au.id.tindall.distalg.raft.util.Closeables;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import static java.lang.String.format;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static org.apache.logging.log4j.LogManager.getLogger;

/**
 * Memory-mapped log block backed by Java's Foreign Function &amp; Memory (FFM) API
 * ({@link MemorySegment} + {@link Arena#ofShared()}).
 * <p>
 * Advantages over {@link LogBlock} ({@code MappedByteBuffer}):
 * <ul>
 *   <li>Deterministic, safe unmapping via {@link Arena#close()} — no {@code sun.misc.Unsafe.invokeCleaner}
 *       and no use-after-unmap SIGSEGV under concurrent readers.</li>
 *   <li>Stateless, offset-based reads — concurrent readers never clobber a shared buffer position.</li>
 *   <li>Release/acquire publication of {@code entryCount} after entry bytes are written.</li>
 *   <li>Optional per-write range {@link MemorySegment#force()} for durable appends.</li>
 * </ul>
 * <p>
 * On-disk layout (big-endian):
 * <pre>
 * 0:  maxEntries (int)
 * 4:  prevIndex  (int)
 * 8:  prevTerm   (int)
 * 12: entryCount (int)
 * 16 .. 16 + (maxEntries + 1) * 4: entry start offsets (int), terminated by EOF
 * data region: [int payloadLength][serialized Streamable bytes]...
 * </pre>
 */
public class MemorySegmentLogBlock implements Closeable {

    private static final Logger LOGGER = getLogger();

    private static final ValueLayout.OfInt INT_BE = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final VarHandle ENTRY_COUNT_HANDLE = ValueLayout.JAVA_INT.withOrder(ByteOrder.BIG_ENDIAN).varHandle();

    private static final long MAX_ENTRIES_OFFSET = 0;
    private static final long PREV_INDEX_OFFSET = MAX_ENTRIES_OFFSET + Integer.BYTES;
    private static final long PREV_TERM_OFFSET = PREV_INDEX_OFFSET + Integer.BYTES;
    private static final long ENTRY_COUNT_OFFSET = PREV_TERM_OFFSET + Integer.BYTES;
    private static final long START_OF_INDEX = ENTRY_COUNT_OFFSET + Integer.BYTES;
    private static final int EOF = Integer.MIN_VALUE;
    private static final long ESTIMATED_MAX_ENTRY_SIZE = 10_240L; // 10KB

    private final IDSerializer idSerializer;
    private final FileChannel fileChannel;
    private final Arena arena;
    private final MemorySegment segment;
    private final boolean syncOnWrite;

    private final int maxEntries;
    private final int prevIndex;
    private volatile Term prevTerm;
    private int nextIndexToWrite;
    private long nextIndexPosition;
    private long nextPositionToWrite;

    /**
     * Create a new log block file.
     */
    public MemorySegmentLogBlock(IDSerializer idSerializer, int maxEntries, Path blockPath, int prevIndex, boolean syncOnWrite) throws IOException {
        this.idSerializer = idSerializer;
        this.maxEntries = maxEntries;
        this.prevIndex = prevIndex;
        this.prevTerm = Term.ZERO;
        this.syncOnWrite = syncOnWrite;
        this.fileChannel = FileChannel.open(blockPath, READ, WRITE, CREATE);
        this.arena = Arena.ofShared();
        long totalSize = START_OF_INDEX + indexSize(maxEntries) + (maxEntries * ESTIMATED_MAX_ENTRY_SIZE);
        LOGGER.debug("Initialising FFM log block to {}MB (syncOnWrite={})", totalSize / (1024 * 1024), syncOnWrite);
        this.segment = fileChannel.map(FileChannel.MapMode.READ_WRITE, 0, totalSize, arena);
        this.segment.set(INT_BE, MAX_ENTRIES_OFFSET, maxEntries);
        this.segment.set(INT_BE, PREV_INDEX_OFFSET, prevIndex);
        this.segment.set(INT_BE, PREV_TERM_OFFSET, Term.ZERO.getNumber());
        setEntryCountRelease(0);
        this.nextIndexPosition = START_OF_INDEX;
        this.segment.set(INT_BE, this.nextIndexPosition, EOF);
        this.nextPositionToWrite = START_OF_INDEX + indexSize(maxEntries);
        this.nextIndexToWrite = prevIndex + 1;
        if (syncOnWrite) {
            segment.asSlice(0, START_OF_INDEX + Integer.BYTES).force();
        }
    }

    /**
     * Load an existing log block file.
     */
    public MemorySegmentLogBlock(IDSerializer idSerializer, Path blockPath, boolean syncOnWrite) throws IOException {
        this.idSerializer = idSerializer;
        this.syncOnWrite = syncOnWrite;
        this.fileChannel = FileChannel.open(blockPath, READ, WRITE);
        long fileSize = fileChannel.size();
        if (fileSize < START_OF_INDEX) {
            fileChannel.close();
            throw new IOException("Log block file too small to contain header: " + blockPath);
        }
        this.arena = Arena.ofShared();
        this.segment = fileChannel.map(FileChannel.MapMode.READ_WRITE, 0, fileSize, arena);
        this.maxEntries = segment.get(INT_BE, MAX_ENTRIES_OFFSET);
        if (this.maxEntries <= 0) {
            closeWithoutForce();
            throw new IllegalArgumentException(format("Invalid persisted maxEntries (%,d) in %s", this.maxEntries, blockPath));
        }
        this.prevIndex = segment.get(INT_BE, PREV_INDEX_OFFSET);
        this.prevTerm = new Term(segment.get(INT_BE, PREV_TERM_OFFSET));
        int entryCount = getEntryCount();
        this.nextIndexPosition = START_OF_INDEX + ((long) entryCount * Integer.BYTES);
        this.nextIndexToWrite = prevIndex + entryCount + 1;
        this.nextPositionToWrite = entryCount == 0
                ? START_OF_INDEX + indexSize(this.maxEntries)
                : endPositionOfEntry(indexInFile(nextIndexToWrite - 1));
    }

    private static long indexSize(int maxEntries) {
        return (long) (maxEntries + 1) * Integer.BYTES;
    }

    private long endPositionOfEntry(int indexInFile) {
        long startPosition = startPositionOfEntry(indexInFile);
        int payloadLength = segment.get(INT_BE, startPosition);
        return startPosition + Integer.BYTES + payloadLength;
    }

    public void setPrevTerm(Term term) {
        this.prevTerm = term;
        segment.set(INT_BE, PREV_TERM_OFFSET, term.getNumber());
        if (syncOnWrite) {
            segment.asSlice(PREV_TERM_OFFSET, Integer.BYTES).force();
        }
    }

    public void writeEntry(int index, LogEntry entry) {
        int currentCount = getEntryCount();
        if (currentCount == maxEntries) {
            throw new IllegalStateException("Entry block is full (already contains " + maxEntries + " entries)");
        }
        if (nextIndexToWrite != index) {
            throw new IllegalArgumentException(format("Attempted to write %,d, next expected index is %,d", index, nextIndexToWrite));
        }

        long entryStart = nextPositionToWrite;
        long payloadStart = entryStart + Integer.BYTES;
        MemorySegmentIO io = MemorySegmentIO.wrap(idSerializer, segment, payloadStart);
        io.writeStreamable(entry);
        int payloadLength = Math.toIntExact(io.getWritePosition() - payloadStart);

        // Write entry length, index slot, and EOF sentinel before publishing entryCount
        segment.set(INT_BE, entryStart, payloadLength);
        segment.set(INT_BE, nextIndexPosition, Math.toIntExact(entryStart));
        long newNextIndexPosition = nextIndexPosition + Integer.BYTES;
        segment.set(INT_BE, newNextIndexPosition, EOF);

        // Publish entryCount with release semantics so concurrent readers see fully written bytes
        setEntryCountRelease(currentCount + 1);

        long entryEnd = payloadStart + payloadLength;
        if (syncOnWrite) {
            segment.asSlice(entryStart, entryEnd - entryStart).force();
            segment.asSlice(ENTRY_COUNT_OFFSET, (newNextIndexPosition + Integer.BYTES) - ENTRY_COUNT_OFFSET).force();
        }

        nextIndexToWrite++;
        nextIndexPosition = newNextIndexPosition;
        nextPositionToWrite = entryEnd;
    }

    /**
     * Stateless, thread-safe read of the entry at {@code index}.
     * Throws {@link IllegalStateException} if this block's {@link Arena} has been closed concurrently.
     */
    public LogEntry readEntry(int index) {
        int indexInFile = indexInFile(index);
        int entryCount = getEntryCount();
        if (indexInFile >= 0 && indexInFile < entryCount) {
            return readEntry(index, indexInFile);
        }
        String containsString = entryCount == 0 ? "is empty" : format("contains indices %,d to %,d", prevIndex + 1, prevIndex + entryCount);
        throw new IllegalArgumentException(format("Attempted to read index %,d, file ", index) + containsString);
    }

    private int indexInFile(int index) {
        return index - prevIndex - 1;
    }

    private LogEntry readEntry(int index, int indexInFile) {
        long startPosition = startPositionOfEntry(indexInFile);
        int payloadLength = segment.get(INT_BE, startPosition);
        long payloadStart = startPosition + Integer.BYTES;
        if (payloadLength < 0 || payloadStart + payloadLength > segment.byteSize()) {
            throw new IllegalStateException(format("Can't read entry %,d, length is %,d, segment has %,d remaining capacity",
                    index, payloadLength, segment.byteSize() - payloadStart));
        }
        return MemorySegmentIO.wrap(idSerializer, segment, payloadStart).readStreamable();
    }

    public void truncate(int fromIndex) {
        if (getEntryCount() == 0) {
            return;
        }
        int localTruncateFrom = Math.max(prevIndex + 1, fromIndex);
        int indexInFile = indexInFile(localTruncateFrom);
        long truncatedIndexPos = START_OF_INDEX + ((long) indexInFile * Integer.BYTES);
        long truncatedDataPos = startPositionOfEntry(indexInFile);

        setEntryCountRelease(indexInFile);
        segment.set(INT_BE, truncatedIndexPos, EOF);
        if (syncOnWrite) {
            segment.asSlice(ENTRY_COUNT_OFFSET, (truncatedIndexPos + Integer.BYTES) - ENTRY_COUNT_OFFSET).force();
        }

        nextIndexToWrite = localTruncateFrom;
        nextIndexPosition = truncatedIndexPos;
        nextPositionToWrite = truncatedDataPos;
    }

    public int getPrevIndex() {
        return prevIndex;
    }

    public Term getPrevTerm() {
        return prevTerm;
    }

    public int getEntryCount() {
        return (int) ENTRY_COUNT_HANDLE.getAcquire(segment, ENTRY_COUNT_OFFSET);
    }

    private void setEntryCountRelease(int newValue) {
        ENTRY_COUNT_HANDLE.setRelease(segment, ENTRY_COUNT_OFFSET, newValue);
    }

    private long startPositionOfEntry(int indexInFile) {
        return Integer.toUnsignedLong(segment.get(INT_BE, START_OF_INDEX + ((long) indexInFile * Integer.BYTES)));
    }

    public void closeWithoutForce() {
        if (arena.scope().isAlive()) {
            arena.close();
        }
        Closeables.closeQuietly(fileChannel);
    }

    @Override
    public void close() {
        if (arena.scope().isAlive()) {
            segment.force();
            arena.close();
        }
        Closeables.closeQuietly(fileChannel);
    }
}
