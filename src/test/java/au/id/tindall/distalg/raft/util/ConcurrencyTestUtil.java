package au.id.tindall.distalg.raft.util;

import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

public enum ConcurrencyTestUtil {
    ;

    public static void awaitLatch(CountDownLatch latch) {
        awaitLatch(latch, 5, TimeUnit.SECONDS);
    }

    public static void awaitLatch(CountDownLatch latch, long timeout, TimeUnit unit) {
        try {
            assertThat(latch.await(timeout, unit)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("Interrupted while awaiting latch", e);
        }
    }

    public static void awaitBarrier(CyclicBarrier barrier) {
        awaitBarrier(barrier, 5, TimeUnit.SECONDS);
    }

    public static void awaitBarrier(CyclicBarrier barrier, long timeout, TimeUnit unit) {
        try {
            barrier.await(timeout, unit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("Interrupted while awaiting barrier", e);
        } catch (BrokenBarrierException | TimeoutException e) {
            fail("Failed while awaiting barrier", e);
        }
    }
}
