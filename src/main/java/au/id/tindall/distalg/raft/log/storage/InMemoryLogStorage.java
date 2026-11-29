package au.id.tindall.distalg.raft.log.storage;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.state.Snapshot;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static au.id.tindall.distalg.raft.log.storage.BufferedTruncationCalculator.calculateTruncation;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableList;
import static java.util.List.copyOf;

public class InMemoryLogStorage implements LogStorage {

    private final int truncationBuffer;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private List<LogEntry> entries;

    private volatile int prevIndex = 0;
    private volatile Term prevTerm = Term.ZERO;

    public InMemoryLogStorage() {
        this(0);
    }

    public InMemoryLogStorage(int truncationBuffer) {
        this.truncationBuffer = truncationBuffer;
        this.entries = new ArrayList<>();
    }

    @Override
    public void add(int appendIndex, LogEntry logEntry) {
        rwLock.writeLock().lock();
        try {
            if (toListIndex(appendIndex) != entries.size()) {
                throw new IllegalArgumentException(format("Attempting to append at index %,d when next index is %,d", appendIndex, entries.size() + prevIndex));
            }
            this.entries.add(logEntry);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public void truncate(int fromIndex) {
        rwLock.writeLock().lock();
        try {
            validateIndex(fromIndex);
            entries = new ArrayList<>(entries.subList(0, toListIndex(fromIndex)));
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public LogEntry getEntry(int index) {
        rwLock.readLock().lock();
        try {
            validateIndex(index);
            return entries.get(toListIndex(index));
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
            return copyOf(entries.subList(toListIndex(fromIndexInclusive), toListIndex(toIndexExclusive)));
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public void installSnapshot(Snapshot snapshot) {
        rwLock.writeLock().lock();
        try {
            BufferedTruncationCalculator.TruncationDetails td = calculateTruncation(snapshot, this, truncationBuffer);
            if (td.getNewPrevIndex() != prevIndex) {
                if (td.getEntriesToTruncate() < entries.size()) {
                    entries = new ArrayList<>(entries.subList(td.getEntriesToTruncate(), entries.size()));
                } else {
                    entries = new ArrayList<>();
                }
                prevIndex = td.getNewPrevIndex();
                prevTerm = td.getNewPrevTerm();
            }
        } finally {
            rwLock.writeLock().unlock();
        }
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
    public List<LogEntry> getEntries() {
        rwLock.readLock().lock();
        try {
            return unmodifiableList(new ArrayList<>(entries));
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public int size() {
        rwLock.readLock().lock();
        try {
            return entries.size();
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private int toListIndex(int logIndex) {
        return logIndex - prevIndex - 1;
    }
}
