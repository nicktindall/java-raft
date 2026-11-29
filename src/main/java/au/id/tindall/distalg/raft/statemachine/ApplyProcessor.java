package au.id.tindall.distalg.raft.statemachine;

import au.id.tindall.distalg.raft.log.Log;
import au.id.tindall.distalg.raft.processors.Processor;
import au.id.tindall.distalg.raft.processors.RaftProcessorGroup;

/**
 * Applies committed log entries (client registrations and state machine commands)
 * asynchronously on the {@link RaftProcessorGroup#LOG_PROCESSING} thread.
 */
public class ApplyProcessor implements Processor<RaftProcessorGroup> {

    private final Log log;
    private final CommandExecutor commandExecutor;

    public ApplyProcessor(Log log, CommandExecutor commandExecutor) {
        this.log = log;
        this.commandExecutor = commandExecutor;
    }

    @Override
    public ProcessResult process() {
        return commandExecutor.applyCommittedEntries(log) ? ProcessResult.BUSY : ProcessResult.IDLE;
    }

    @Override
    public RaftProcessorGroup getGroup() {
        return RaftProcessorGroup.LOG_PROCESSING;
    }
}
