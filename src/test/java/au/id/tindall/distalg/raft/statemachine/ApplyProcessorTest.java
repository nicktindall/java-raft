package au.id.tindall.distalg.raft.statemachine;

import au.id.tindall.distalg.raft.log.Log;
import au.id.tindall.distalg.raft.processors.Processor.ProcessResult;
import au.id.tindall.distalg.raft.processors.RaftProcessorGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ApplyProcessorTest {

    @Mock
    private Log log;
    @Mock
    private CommandExecutor commandExecutor;

    private ApplyProcessor applyProcessor;

    @BeforeEach
    void setUp() {
        applyProcessor = new ApplyProcessor(log, commandExecutor);
    }

    @Test
    void returnsIdleWhenNoCommittedEntriesToApply() {
        when(commandExecutor.applyCommittedEntries(log)).thenReturn(false);

        assertThat(applyProcessor.process()).isEqualTo(ProcessResult.IDLE);
        verify(commandExecutor).applyCommittedEntries(log);
    }

    @Test
    void returnsBusyWhenCommittedEntriesWereApplied() {
        when(commandExecutor.applyCommittedEntries(log)).thenReturn(true);

        assertThat(applyProcessor.process()).isEqualTo(ProcessResult.BUSY);
        verify(commandExecutor).applyCommittedEntries(log);
    }

    @Test
    void belongsToLogProcessingGroup() {
        assertThat(applyProcessor.getGroup()).isEqualTo(RaftProcessorGroup.LOG_PROCESSING);
    }
}
