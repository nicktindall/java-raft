package au.id.tindall.distalg.raft.bench;

import au.id.tindall.distalg.raft.clusterclient.AbstractClusterClient;
import au.id.tindall.distalg.raft.clusterclient.ClusterClient;
import au.id.tindall.distalg.raft.rpc.client.ClientRequestRequest;
import au.id.tindall.distalg.raft.rpc.client.ClientRequestResponse;
import au.id.tindall.distalg.raft.rpc.client.ClientRequestStatus;
import au.id.tindall.distalg.raft.rpc.client.RegisterClientRequest;
import au.id.tindall.distalg.raft.rpc.client.RegisterClientResponse;
import au.id.tindall.distalg.raft.rpc.client.RegisterClientStatus;

import java.util.concurrent.ExecutionException;

/**
 * Single-session benchmark client that registers with the cluster and submits
 * sequential state-machine commands while measuring end-to-end request latency.
 */
public class BenchmarkClient extends AbstractClusterClient<Integer> {

    private static final long REQUEST_TIMEOUT_MS = 10_000;

    private Integer clientId;
    private int sequenceNumber = 0;

    public BenchmarkClient(ClusterClient<Integer> clusterClient) {
        super(clusterClient);
    }

    public void register() throws InterruptedException, ExecutionException {
        RegisterClientResponse<Integer> response = sendClientRequest(new RegisterClientRequest<>(), REQUEST_TIMEOUT_MS).get();
        if (response.getStatus() != RegisterClientStatus.OK || response.getClientId().isEmpty()) {
            throw new IllegalStateException("Failed to register benchmark client: status=" + response.getStatus());
        }
        this.clientId = response.getClientId().get();
    }

    /**
     * Submits one command and returns the round-trip latency (request -> applied response) in nanoseconds.
     */
    public long submitCommand(byte[] payload) throws InterruptedException, ExecutionException {
        long startNanos = System.nanoTime();
        ClientRequestResponse<Integer> response = sendClientRequest(
                new ClientRequestRequest<>(clientId, sequenceNumber, sequenceNumber - 1, payload),
                REQUEST_TIMEOUT_MS
        ).get();
        long elapsedNanos = System.nanoTime() - startNanos;
        if (response.getStatus() != ClientRequestStatus.OK) {
            throw new IllegalStateException("Client request failed with status=" + response.getStatus());
        }
        sequenceNumber++;
        return elapsedNanos;
    }
}
