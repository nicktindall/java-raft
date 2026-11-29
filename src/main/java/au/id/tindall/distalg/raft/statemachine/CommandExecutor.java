package au.id.tindall.distalg.raft.statemachine;

import au.id.tindall.distalg.raft.client.sessions.ClientSessionStore;
import au.id.tindall.distalg.raft.log.Log;
import au.id.tindall.distalg.raft.log.entries.ClientRegistrationEntry;
import au.id.tindall.distalg.raft.log.entries.ConfigurationEntry;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.log.entries.StateMachineCommandEntry;
import au.id.tindall.distalg.raft.snapshotting.Snapshotter;
import au.id.tindall.distalg.raft.state.Snapshot;
import au.id.tindall.distalg.raft.state.SnapshotInstalledListener;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;


public class CommandExecutor implements SnapshotInstalledListener {

    private static final int MAX_ENTRIES_PER_APPLY_BATCH = 16;

    private final StateMachine stateMachine;
    private final List<CommandAppliedEventHandler> commandAppliedEventHandlers;
    private final ClientSessionStore clientSessionStore;
    private final Snapshotter snapshotter;
    private final ReentrantLock applyLock = new ReentrantLock();
    private final ScopedValue<Boolean> creatingSnapshot = ScopedValue.newInstance();
    private volatile int lastAppliedIndex = 0;

    public CommandExecutor(StateMachine stateMachine, ClientSessionStore clientSessionStore, Snapshotter snapshotter) {
        this.stateMachine = stateMachine;
        this.clientSessionStore = clientSessionStore;
        this.commandAppliedEventHandlers = new CopyOnWriteArrayList<>();
        this.clientSessionStore.startListeningForAppliedCommands(this);
        this.snapshotter = snapshotter;
    }

    /**
     * Applies up to {@value #MAX_ENTRIES_PER_APPLY_BATCH} committed log entries in
     * {@code (lastAppliedIndex .. log.getCommitIndex()]} in strict log-index order
     * (client registrations, state machine commands, and configuration entries for snapshotting).
     * Bounding the batch size keeps {@code ApplyProcessor} responsive to shutdown requests
     * even when a lagging follower has thousands of entries queued.
     *
     * @return {@code true} if at least one entry was applied
     */
    public boolean applyCommittedEntries(Log log) {
        int commitIndex = log.getCommitIndex();
        if (lastAppliedIndex >= commitIndex) {
            return false;
        }
        boolean appliedAny = false;
        int appliedInBatch = 0;
        int appliedIndex;
        applyLock.lock();
        try {
            while (appliedInBatch < MAX_ENTRIES_PER_APPLY_BATCH && lastAppliedIndex < (commitIndex = log.getCommitIndex())) {
                int nextIndex = lastAppliedIndex + 1;
                int prevIndex = log.getPrevIndex();
                if (nextIndex <= prevIndex) {
                    // Snapshot installation compacts the log before onSnapshotInstalled acquires applyLock;
                    // skip compacted entries and let onSnapshotInstalled catch the state machine up.
                    lastAppliedIndex = prevIndex;
                    continue;
                }
                LogEntry entry = log.getEntry(nextIndex);
                if (entry instanceof ClientRegistrationEntry registrationEntry) {
                    clientSessionStore.createSession(nextIndex, registrationEntry.getClientId());
                } else if (entry instanceof StateMachineCommandEntry commandEntry) {
                    handleStateMachineCommands(nextIndex, commandEntry);
                } else if (entry instanceof ConfigurationEntry configurationEntry) {
                    snapshotter.logConfigurationEntry(configurationEntry);
                }
                lastAppliedIndex = nextIndex;
                appliedAny = true;
                appliedInBatch++;
            }
            appliedIndex = lastAppliedIndex;
        } finally {
            applyLock.unlock();
        }
        if (appliedAny) {
            handleCommitIndexAdvanced(appliedIndex);
        }
        return appliedAny;
    }

    public int getLastAppliedIndex() {
        return lastAppliedIndex;
    }

    public void addCommandAppliedEventHandler(CommandAppliedEventHandler commandAppliedEventHandler) {
        this.commandAppliedEventHandlers.add(commandAppliedEventHandler);
    }

    public void removeCommandAppliedEventHandler(CommandAppliedEventHandler commandAppliedEventHandler) {
        this.commandAppliedEventHandlers.remove(commandAppliedEventHandler);
    }

    private void handleStateMachineCommands(int logIndex, StateMachineCommandEntry stateMachineCommandEntry) {
        byte[] result = clientSessionStore.getCommandResult(stateMachineCommandEntry.getClientId(), stateMachineCommandEntry.getClientSequenceNumber())
                .orElseGet(() -> this.stateMachine.apply(logIndex, stateMachineCommandEntry.getCommand()));
        notifyCommandAppliedListeners(logIndex, stateMachineCommandEntry.getClientId(), stateMachineCommandEntry.lastResponseReceived(), stateMachineCommandEntry.getClientSequenceNumber(), result);
    }

    private void handleCommitIndexAdvanced(int newCommitIndex) {
        ScopedValue.where(creatingSnapshot, Boolean.TRUE)
                .run(() -> snapshotter.createSnapshotIfReady(newCommitIndex));
    }

    private void notifyCommandAppliedListeners(int logIndex, int clientId, int lastResponseReceived, int sequenceNumber, byte[] result) {
        this.commandAppliedEventHandlers.forEach(handler -> handler.handleCommandApplied(logIndex, clientId, lastResponseReceived, sequenceNumber, result));
    }

    @Override
    public void onSnapshotInstalled(Snapshot snapshot) {
        applyLock.lock();
        try {
            if (!creatingSnapshot.orElse(false)) {
                stateMachine.installSnapshot(snapshot);
            }
            if (snapshot.getLastIndex() > lastAppliedIndex) {
                lastAppliedIndex = snapshot.getLastIndex();
            }
        } finally {
            applyLock.unlock();
        }
    }
}
