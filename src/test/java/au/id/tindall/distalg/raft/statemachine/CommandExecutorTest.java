package au.id.tindall.distalg.raft.statemachine;

import au.id.tindall.distalg.raft.client.sessions.ClientSessionStore;
import au.id.tindall.distalg.raft.log.Log;
import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.ClientRegistrationEntry;
import au.id.tindall.distalg.raft.log.entries.ConfigurationEntry;
import au.id.tindall.distalg.raft.log.entries.LogEntry;
import au.id.tindall.distalg.raft.log.entries.StateMachineCommandEntry;
import au.id.tindall.distalg.raft.log.storage.InMemoryLogStorage;
import au.id.tindall.distalg.raft.snapshotting.Snapshotter;
import au.id.tindall.distalg.raft.state.InMemorySnapshot;
import au.id.tindall.distalg.raft.state.Snapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitFuture;
import static au.id.tindall.distalg.raft.util.ConcurrencyTestUtil.awaitLatch;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CommandExecutorTest {

    private static final Term TERM_0 = new Term(0);
    private static final int CLIENT_ID = 123;
    private static final int CLIENT_SEQUENCE_NUMBER = 456;
    private static final byte[] COMMAND = "hello".getBytes();
    private static final byte[] RESULT = "goodbye".getBytes();

    @Mock
    private StateMachine stateMachine;
    @Mock
    private ClientSessionStore clientSessionStore;
    @Mock
    private Snapshotter snapshotter;

    private CommandExecutor commandExecutor;

    @BeforeEach
    void setUp() {
        commandExecutor = new CommandExecutor(stateMachine, clientSessionStore, snapshotter);
    }

    @Test
    void shouldStartNotifyingClientSessionStoreOfAppliedCommands() {
        verify(clientSessionStore).startListeningForAppliedCommands(commandExecutor);
    }

    @Nested
    class WhenStateMachineCommandEntryCommitted {

        @Mock
        private CommandAppliedEventHandler commandAppliedEventHandler;
        private Log log;

        @BeforeEach
        void setUp() {
            log = new Log();
            commandExecutor.addCommandAppliedEventHandler(commandAppliedEventHandler);
            log.appendEntries(0, singletonList(new StateMachineCommandEntry(TERM_0, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, COMMAND)));
            log.advanceCommitIndex(1);
        }

        @Nested
        class AndCommandIsDuplicate {

            @BeforeEach
            void setUp() {
                when(clientSessionStore.getCommandResult(CLIENT_ID, CLIENT_SEQUENCE_NUMBER)).thenReturn(Optional.of(RESULT));
            }

            @Test
            void shouldNotApplyCommandToStateMachine() {
                commandExecutor.applyCommittedEntries(log);
                verifyNoMoreInteractions(stateMachine);
            }

            @Test
            void shouldNotifyListenersOfCommandResult_WhenCommandIsDuplicate() {
                commandExecutor.applyCommittedEntries(log);
                verify(commandAppliedEventHandler).handleCommandApplied(1, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, RESULT);
            }
        }

        @Nested
        class AndCommandIsNotDuplicate {

            @Test
            void shouldApplyCommandToStateMachine() {
                commandExecutor.applyCommittedEntries(log);
                verify(stateMachine).apply(1, COMMAND);
            }

            @Test
            void shouldNotifyListenersOfCommandResult() {
                when(stateMachine.apply(1, COMMAND)).thenReturn(RESULT);
                commandExecutor.applyCommittedEntries(log);
                verify(commandAppliedEventHandler).handleCommandApplied(1, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, RESULT);
            }
        }

        @Test
        void shouldNotNotifyRemovedListenersOfCommandResult() {
            commandExecutor.removeCommandAppliedEventHandler(commandAppliedEventHandler);
            commandExecutor.applyCommittedEntries(log);
            verifyNoMoreInteractions(commandAppliedEventHandler);
        }
    }

    @Nested
    class ApplyCommittedEntries {

        private Log log;

        @BeforeEach
        void setUp() {
            log = new Log();
        }

        @Test
        void returnsFalseWhenNoNewCommittedEntries() {
            log.appendEntries(0, singletonList(new StateMachineCommandEntry(TERM_0, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, COMMAND)));

            assertThat(commandExecutor.applyCommittedEntries(log)).isFalse();
            assertThat(commandExecutor.getLastAppliedIndex()).isZero();
            verifyNoInteractions(stateMachine, snapshotter);
        }

        @Test
        void appliesClientRegistrationCommandAndConfigurationEntriesInOrder() {
            ConfigurationEntry configEntry = new ConfigurationEntry(TERM_0, Set.of(1, 2, 3));
            log.appendEntries(0, List.of(
                    new ClientRegistrationEntry(TERM_0, CLIENT_ID),
                    new StateMachineCommandEntry(TERM_0, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, COMMAND),
                    configEntry
            ));
            log.advanceCommitIndex(3);
            when(stateMachine.apply(2, COMMAND)).thenReturn(RESULT);

            assertThat(commandExecutor.applyCommittedEntries(log)).isTrue();
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(3);

            InOrder inOrder = inOrder(clientSessionStore, stateMachine, snapshotter);
            inOrder.verify(clientSessionStore).createSession(1, CLIENT_ID);
            inOrder.verify(stateMachine).apply(2, COMMAND);
            inOrder.verify(snapshotter).logConfigurationEntry(configEntry);
            inOrder.verify(snapshotter).createSnapshotIfReady(3);

            assertThat(commandExecutor.applyCommittedEntries(log)).isFalse();
        }

        @Test
        void boundsBatchSizeToSixteenEntriesPerCall() {
            List<LogEntry> entries = new ArrayList<>();
            for (int i = 1; i <= 25; i++) {
                entries.add(new StateMachineCommandEntry(TERM_0, CLIENT_ID, i - 2, i - 1, COMMAND));
            }
            log.appendEntries(0, entries);
            log.advanceCommitIndex(25);

            assertThat(commandExecutor.applyCommittedEntries(log)).isTrue();
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(16);
            verify(stateMachine, times(16)).apply(anyInt(), any());
            verify(snapshotter).createSnapshotIfReady(16);

            assertThat(commandExecutor.applyCommittedEntries(log)).isTrue();
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(25);
            verify(stateMachine, times(25)).apply(anyInt(), any());
            verify(snapshotter).createSnapshotIfReady(25);

            assertThat(commandExecutor.applyCommittedEntries(log)).isFalse();
        }

        @Test
        void skipsEntriesCompactedBySnapshotAndAppliesSubsequentEntries() {
            InMemoryLogStorage logStorage = new InMemoryLogStorage();
            Log compactedLog = new Log(logStorage);
            List<LogEntry> entries = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                entries.add(new StateMachineCommandEntry(TERM_0, CLIENT_ID, i - 2, i - 1, COMMAND));
            }
            compactedLog.appendEntries(0, entries);
            Snapshot snapshotAt3 = new InMemorySnapshot(3, TERM_0, null);
            logStorage.installSnapshot(snapshotAt3);
            compactedLog.onSnapshotInstalled(snapshotAt3);
            compactedLog.advanceCommitIndex(5);

            assertThat(commandExecutor.applyCommittedEntries(compactedLog)).isTrue();
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(5);
            verify(stateMachine, never()).apply(1, COMMAND);
            verify(stateMachine, never()).apply(2, COMMAND);
            verify(stateMachine, never()).apply(3, COMMAND);
            verify(stateMachine).apply(4, COMMAND);
            verify(stateMachine).apply(5, COMMAND);
        }
    }

    @Nested
    class OnSnapshotInstalled {

        @Test
        void installsRemoteSnapshotAndAdvancesLastAppliedIndexWithoutRegressing() {
            Snapshot snapshotAt10 = new InMemorySnapshot(10, TERM_0, null);
            Snapshot snapshotAt6 = new InMemorySnapshot(6, TERM_0, null);

            commandExecutor.onSnapshotInstalled(snapshotAt10);
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(10);
            verify(stateMachine).installSnapshot(snapshotAt10);

            commandExecutor.onSnapshotInstalled(snapshotAt6);
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(10);
            verify(stateMachine).installSnapshot(snapshotAt6);
        }

        @Test
        void doesNotReinstallSnapshotCreatedBySameThread() {
            Log log = new Log();
            log.appendEntries(0, singletonList(new StateMachineCommandEntry(TERM_0, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, COMMAND)));
            log.advanceCommitIndex(1);

            Snapshot localSnapshot = new InMemorySnapshot(1, TERM_0, null);
            doAnswer(invocation -> {
                commandExecutor.onSnapshotInstalled(localSnapshot);
                return null;
            }).when(snapshotter).createSnapshotIfReady(1);

            assertThat(commandExecutor.applyCommittedEntries(log)).isTrue();
            verify(stateMachine, never()).installSnapshot(localSnapshot);
        }

        @Test
        void installsRemoteSnapshotFromAnotherThreadWhileLocalSnapshotIsInProgress() {
            Log log = new Log();
            log.appendEntries(0, singletonList(new StateMachineCommandEntry(TERM_0, CLIENT_ID, -1, CLIENT_SEQUENCE_NUMBER, COMMAND)));
            log.advanceCommitIndex(1);

            CountDownLatch enteredCreateSnapshot = new CountDownLatch(1);
            CountDownLatch allowCreateSnapshotToFinish = new CountDownLatch(1);
            Snapshot remoteSnapshot = new InMemorySnapshot(10, TERM_0, null);

            doAnswer(invocation -> {
                enteredCreateSnapshot.countDown();
                awaitLatch(allowCreateSnapshotToFinish);
                return null;
            }).when(snapshotter).createSnapshotIfReady(1);

            try (ExecutorService pool = Executors.newFixedThreadPool(1)) {
                Future<?> applyFuture = pool.submit(() -> commandExecutor.applyCommittedEntries(log));
                awaitLatch(enteredCreateSnapshot);

                // Runs on test thread while apply thread is inside createSnapshotIfReady:
                // must neither deadlock on applyLock nor skip installSnapshot due to creatingSnapshot.
                commandExecutor.onSnapshotInstalled(remoteSnapshot);
                allowCreateSnapshotToFinish.countDown();
                awaitFuture(applyFuture);
            }

            verify(stateMachine).installSnapshot(remoteSnapshot);
            assertThat(commandExecutor.getLastAppliedIndex()).isEqualTo(10);
        }
    }
}