package au.id.tindall.distalg.raft.util;

import java.util.Collection;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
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

    public static <T> T awaitFuture(Future<T> future) {
        return awaitFuture(future, 10, TimeUnit.SECONDS);
    }

    public static <T> T awaitFuture(Future<T> future, long timeout, TimeUnit unit) {
        try {
            return future.get(timeout, unit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return fail("Interrupted while awaiting future", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof AssertionError assertionError) {
                throw assertionError;
            }
            return fail("Future failed", e.getCause());
        } catch (TimeoutException e) {
            return fail("Timed out awaiting future", e);
        }
    }

    public static void awaitFutures(Future<?>... futures) {
        for (Future<?> future : futures) {
            awaitFuture(future);
        }
    }

    public static void awaitFutures(Collection<? extends Future<?>> futures) {
        for (Future<?> future : futures) {
            awaitFuture(future);
        }
    }
}
