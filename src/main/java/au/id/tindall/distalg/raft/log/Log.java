package au.id.tindall.distalg.raft.log;

import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.log.storage.InMemoryLogStorage;
import au.id.tindall.distalg.raft.log.storage.LogStorage;
import au.id.tindall.distalg.raft.state.Snapshot;
import au.id.tindall.distalg.raft.state.SnapshotInstalledListener;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.StampedLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;

import static java.lang.String.format;
import static java.util.stream.IntStream.range;
import static org.apache.logging.log4j.LogManager.getLogger;

public class Log implements SnapshotInstalledListener {

    private static final Logger LOGGER = getLogger();

    private final List<EntryCommittedEventHandler> entryCommittedEventHandlers;
    private final List<EntryAppendedEventHandler> entryAppendedEventHandlers;
    private final List<CommitIndexAdvancedHandler> commitIndexAdvancedHandlers;
    private final LogStorage storage;
    private final StampedLock lock = new StampedLock();
    private final ReentrantLock watermarkLock = new ReentrantLock();
    private final Condition watermarkChanged = watermarkLock.newCondition();
    private final AtomicInteger waiterCount = new AtomicInteger(0);
    private volatile int commitIndex;
    private volatile long truncationGeneration;

    public Log() {
        this(new InMemoryLogStorage());
        LOGGER.warn("You're using a log with in-memory storage, this better not be production!");
    }

    public Log(LogStorage logStorage) {
        storage = logStorage;
        commitIndex = 0;
        entryCommittedEventHandlers = new ArrayList<>();
        entryAppendedEventHandlers = new ArrayList<>();
        commitIndexAdvancedHandlers = new ArrayList<>();
    }

    public Optional<Integer> updateCommitIndex(List<Integer> matchIndices, Term currentTerm) {
        int clusterSize = matchIndices.size() + 1;
        List<Integer> matchIndicesFromTheCurrentTermHigherThanTheCommitIndexInAscendingOrder = matchIndices.stream()
                .filter(index -> index > commitIndex)
                .filter(index -> getEntry(index).getTerm().equals(currentTerm))
                .sorted()
                .toList();
        int majorityThreshold = clusterSize / 2;
        if (matchIndicesFromTheCurrentTermHigherThanTheCommitIndexInAscendingOrder.size() + 1 > majorityThreshold) {
            Integer newCommitIndex = matchIndicesFromTheCurrentTermHigherThanTheCommitIndexInAscendingOrder
                    .get(matchIndicesFromTheCurrentTermHigherThanTheCommitIndexInAscendingOrder.size() - majorityThreshold);
            advanceCommitIndex(newCommitIndex);
            return Optional.of(newCommitIndex);
        }
        return Optional.empty();
    }

    public void appendEntries(int prevLogIndex, List<LogEntry> newEntries) {
        if (prevLogIndex != 0 && hasEntry(prevLogIndex) == EntryStatus.AFTER_END) {
            throw new IllegalArgumentException(format("Attempted to append after index %s when length is %s", prevLogIndex, storage.size()));
        }
        boolean mutated = false;
        for (int offset = 0; offset < newEntries.size(); offset++) {
            int appendIndex = prevLogIndex + 1 + offset;
            if (appendEntry(appendIndex, newEntries.get(offset))) {
                mutated = true;
            }
        }
        if (mutated) {
            signalWaiters();
        }
    }

    private boolean appendEntry(int appendIndex, LogEntry entry) {
        boolean appended = false;
        long stamp = lock.writeLock();
        try {
            final EntryStatus entryStatus = hasEntryUnlocked(appendIndex);
            switch (entryStatus) {
                case BEFORE_START:
                    throw new AttemptToAppendBeforeCommitIndexException(appendIndex, null, entry);
                case PRESENT:
                    final LogEntry entryAtIndex = storage.getEntry(appendIndex);
                    if (entryAtIndex.getTerm().equals(entry.getTerm())) {
                        // We already have this entry
                        break;
                    } else {
                        // The entry we have at that index was from a different term
                        if (appendIndex <= this.commitIndex) {
                            throw new AttemptToAppendBeforeCommitIndexException(appendIndex, entryAtIndex, entry);
                        }
                        storage.truncate(appendIndex);
                        truncationGeneration++;
                    }
                    // fallthrough
                case AFTER_END:
                    storage.add(appendIndex, entry);
                    appended = true;
                    break;
                default:
                    throw new IllegalStateException("Unknown entry status: " + entryStatus);
            }
        } finally {
            lock.unlockWrite(stamp);
        }
        if (appended) {
            notifyAppendedListeners(appendIndex);
        }
        return appended;
    }

    private EntryStatus hasEntryUnlocked(int index) {
        validateIndex(index);
        return storage.hasEntry(index);
    }

    class AttemptToAppendBeforeCommitIndexException extends IllegalStateException {
        public AttemptToAppendBeforeCommitIndexException(int appendIndex, LogEntry entryAtIndex, LogEntry entry) {
            super(format("Attempt made to truncate prior to commit index, this is a bug. appendIndex=%,d, commitIndex=%,d, prevIndex=%,d, entryAtIndex=%s, entry=%s",
                    appendIndex, getCommitIndex(), storage.getPrevIndex(), entryAtIndex, entry));
        }
    }

    public boolean containsPreviousEntry(int prevLogIndex, Term prevLogTerm) {
        long stamp = lock.tryOptimisticRead();
        if (stamp != 0L) {
            try {
                boolean result = containsPreviousEntryUnlocked(prevLogIndex, prevLogTerm);
                if (lock.validate(stamp)) {
                    return result;
                }
            } catch (RuntimeException e) {
                if (lock.validate(stamp)) {
                    throw e;
                }
            }
        }
        stamp = lock.readLock();
        try {
            return containsPreviousEntryUnlocked(prevLogIndex, prevLogTerm);
        } finally {
            lock.unlockRead(stamp);
        }
    }

    private boolean containsPreviousEntryUnlocked(int prevLogIndex, Term prevLogTerm) {
        switch (hasEntryUnlocked(prevLogIndex)) {
            case PRESENT:
                return storage.getEntry(prevLogIndex).getTerm().equals(prevLogTerm);
            case BEFORE_START:
                return storage.getPrevIndex() == prevLogIndex && storage.getPrevTerm().equals(prevLogTerm);
            default:
                return false;
        }
    }

    public List<LogEntry> getEntries() {
        return readOptimistically(LogStorage::getEntries);
    }

    public int getLastLogIndex() {
        return readIntOptimistically(LogStorage::getLastLogIndex);
    }

    public int getNextLogIndex() {
        return readIntOptimistically(LogStorage::getNextLogIndex);
    }

    public int getPrevIndex() {
        return readIntOptimistically(LogStorage::getPrevIndex);
    }

    public Term getPrevTerm() {
        return readOptimistically(LogStorage::getPrevTerm);
    }

    public Optional<Term> getLastLogTerm() {
        return readOptimistically(LogStorage::getLastLogTerm);
    }

    public LogSummary getSummary() {
        return readOptimistically(s -> new LogSummary(s.getLastLogTerm(), s.getLastLogIndex()));
    }

    public EntryStatus hasEntry(int index) {
        validateIndex(index);
        return readOptimistically(index, LogStorage::hasEntry);
    }

    public LogEntry getEntry(int index) {
        validateIndex(index);
        return readOptimistically(index, LogStorage::getEntry);
    }

    public List<LogEntry> getEntries(int index, int limit) {
        validateIndex(index);
        long stamp = lock.tryOptimisticRead();
        if (stamp != 0L) {
            try {
                int toIndex = Math.min(storage.getNextLogIndex(), index + limit);
                List<LogEntry> result = storage.getEntries(index, toIndex);
                if (lock.validate(stamp)) {
                    return result;
                }
            } catch (RuntimeException e) {
                if (lock.validate(stamp)) {
                    throw e;
                }
            }
        }
        stamp = lock.readLock();
        try {
            int toIndex = Math.min(storage.getNextLogIndex(), index + limit);
            return storage.getEntries(index, toIndex);
        } finally {
            lock.unlockRead(stamp);
        }
    }

    public int getCommitIndex() {
        return commitIndex;
    }

    public long getTruncationGeneration() {
        return truncationGeneration;
    }

    public void advanceCommitIndex(int newCommitIndex) {
        if (newCommitIndex > this.commitIndex) {
            range(this.commitIndex, newCommitIndex)
                    .map(i -> i + 1)
                    .forEach(this::notifyCommittedListeners);
            this.commitIndex = newCommitIndex;
            signalWaiters();
            notifyCommitIndexAdvancedListener(newCommitIndex);
        }
    }

    public record Watermarks(int lastLogIndex, int commitIndex, long truncationGeneration) {
    }

    public Watermarks getWatermarks() {
        return new Watermarks(getLastLogIndex(), this.commitIndex, this.truncationGeneration);
    }

    /**
     * Blocks until {@code condition} is satisfied by the current {@link Watermarks}
     * or {@code timeoutNanos} elapses. Returns the latest observed {@link Watermarks}.
     */
    public Watermarks awaitWatermarkChange(Predicate<Watermarks> condition, long timeoutNanos) throws InterruptedException {
        Watermarks current = getWatermarks();
        if (condition.test(current) || timeoutNanos <= 0L) {
            return current;
        }
        watermarkLock.lock();
        waiterCount.incrementAndGet();
        try {
            long remaining = timeoutNanos;
            while (!condition.test(current = getWatermarks()) && remaining > 0L) {
                remaining = watermarkChanged.awaitNanos(remaining);
            }
            return current;
        } finally {
            waiterCount.decrementAndGet();
            watermarkLock.unlock();
        }
    }

    private void signalWaiters() {
        if (waiterCount.get() > 0) {
            watermarkLock.lock();
            try {
                watermarkChanged.signalAll();
            } finally {
                watermarkLock.unlock();
            }
        }
    }

    @FunctionalInterface
    private interface StorageIntReader<T> {
        T read(LogStorage storage, int index);
    }

    private int readIntOptimistically(ToIntFunction<LogStorage> reader) {
        long stamp = lock.tryOptimisticRead();
        if (stamp != 0L) {
            int result = reader.applyAsInt(storage);
            if (lock.validate(stamp)) {
                return result;
            }
        }
        stamp = lock.readLock();
        try {
            return reader.applyAsInt(storage);
        } finally {
            lock.unlockRead(stamp);
        }
    }

    private <T> T readOptimistically(Function<LogStorage, T> reader) {
        long stamp = lock.tryOptimisticRead();
        if (stamp != 0L) {
            try {
                T result = reader.apply(storage);
                if (lock.validate(stamp)) {
                    return result;
                }
            } catch (RuntimeException e) {
                if (lock.validate(stamp)) {
                    throw e;
                }
            }
        }
        stamp = lock.readLock();
        try {
            return reader.apply(storage);
        } finally {
            lock.unlockRead(stamp);
        }
    }

    private <T> T readOptimistically(int index, StorageIntReader<T> reader) {
        long stamp = lock.tryOptimisticRead();
        if (stamp != 0L) {
            try {
                T result = reader.read(storage, index);
                if (lock.validate(stamp)) {
                    return result;
                }
            } catch (RuntimeException e) {
                if (lock.validate(stamp)) {
                    throw e;
                }
            }
        }
        stamp = lock.readLock();
        try {
            return reader.read(storage, index);
        } finally {
            lock.unlockRead(stamp);
        }
    }

    public void addEntryCommittedEventHandler(EntryCommittedEventHandler eventHandler) {
        entryCommittedEventHandlers.add(eventHandler);
    }

    public void removeEntryCommittedEventHandler(EntryCommittedEventHandler eventHandler) {
        entryCommittedEventHandlers.remove(eventHandler);
    }

    public void addEntryAppendedEventHandler(EntryAppendedEventHandler eventHandler) {
        entryAppendedEventHandlers.add(eventHandler);
    }

    public void removeEntryAppendedEventHandler(EntryAppendedEventHandler eventHandler) {
        entryAppendedEventHandlers.remove(eventHandler);
    }

    public void addCommitIndexAdvancedEventHandler(CommitIndexAdvancedHandler eventHandler) {
        commitIndexAdvancedHandlers.add(eventHandler);
    }

    public void removeCommitIndexAdvancedEventHandler(CommitIndexAdvancedHandler eventHandler) {
        commitIndexAdvancedHandlers.remove(eventHandler);
    }

    private void notifyCommittedListeners(int committedIndex) {
        final LogEntry entry = getEntry(committedIndex);
        entryCommittedEventHandlers
                .forEach(handler -> handler.entryCommitted(committedIndex, entry));
    }

    private void notifyAppendedListeners(int appendedIndex) {
        entryAppendedEventHandlers
                .forEach(handler -> handler.entryAppended(appendedIndex, getEntry(appendedIndex)));
    }

    private void notifyCommitIndexAdvancedListener(int appendedIndex) {
        commitIndexAdvancedHandlers
                .forEach(handler -> handler.commitIndexAdvanced(appendedIndex));
    }

    private void validateIndex(int index) {
        if (index < 1) {
            throw new IllegalArgumentException("Log indices start at 1");
        }
    }

    @Override
    public void onSnapshotInstalled(Snapshot snapshot) {
        long stamp = lock.writeLock();
        try {
            truncationGeneration++;
            if (snapshot.getLastIndex() > commitIndex) {
                LOGGER.debug("Advancing commit index from {} to {} due to snapshot", commitIndex, snapshot.getLastIndex());
                this.commitIndex = snapshot.getLastIndex();
            }
        } finally {
            lock.unlockWrite(stamp);
        }
        signalWaiters();
    }
}
