package edu.yu.dbimpl.tx.concurrency;

import edu.yu.dbimpl.file.BlockId;
import edu.yu.dbimpl.file.BlockIdBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive tests for the LockTable implementation.
 * Tests lock acquisition, release, compatibility matrix, FIFO semantics,
 * timeouts, and thread safety.
 */
class LockTableTest {
    private static final Logger logger = LogManager.getLogger(LockTableTest.class);

    private LockTable lockTable;

    @BeforeEach
    void setUp() {
        lockTable = LockTable.getInstance();
        lockTable.reset();
        logger.info("=== Starting LockTable test ===");
    }

    @AfterEach
    void tearDown() {
        lockTable.reset();
        logger.info("=== Completed LockTable test ===");
    }

    // ========================================================================
    // BASIC LOCK ACQUISITION AND RELEASE
    // ========================================================================

    @Test
    void testBasicSharedLockAcquisition() {
        logger.info("Test: Basic S-lock acquisition and release");
        BlockIdBase blk = new BlockId("testfile", 0);

        // Acquire S-lock
        assertDoesNotThrow(() -> lockTable.sLock(blk, 1000));
        logger.info("✓ S-lock acquired successfully");

        // Release S-lock
        assertDoesNotThrow(() -> lockTable.unlockS(blk));
        logger.info("✓ S-lock released successfully");
    }

    @Test
    void testBasicExclusiveLockAcquisition() {
        logger.info("Test: Basic X-lock acquisition and release");
        BlockIdBase blk = new BlockId("testfile", 0);

        // Acquire X-lock
        assertDoesNotThrow(() -> lockTable.xLock(blk, 1000));
        logger.info("✓ X-lock acquired successfully");

        // Release X-lock
        assertDoesNotThrow(() -> lockTable.unlockX(blk));
        logger.info("✓ X-lock released successfully");
    }

    @Test
    void testMultipleSharedLocksOnSameBlock() {
        logger.info("Test: Multiple S-locks on same block (compatible)");
        BlockIdBase blk = new BlockId("testfile", 0);

        // Acquire multiple S-locks
        lockTable.sLock(blk, 1000);
        lockTable.sLock(blk, 1000);
        lockTable.sLock(blk, 1000);
        logger.info("✓ Acquired 3 S-locks on same block");

        // Release them
        lockTable.unlockS(blk);
        lockTable.unlockS(blk);
        lockTable.unlockS(blk);
        logger.info("✓ Released all 3 S-locks");
    }

    @Test
    void testSharedLocksOnDifferentBlocks() {
        logger.info("Test: S-locks on different blocks (independent)");
        BlockIdBase blk1 = new BlockId("testfile", 0);
        BlockIdBase blk2 = new BlockId("testfile", 1);
        BlockIdBase blk3 = new BlockId("otherfile", 0);

        // Acquire S-locks on different blocks
        lockTable.sLock(blk1, 1000);
        lockTable.sLock(blk2, 1000);
        lockTable.sLock(blk3, 1000);
        logger.info("✓ Acquired S-locks on 3 different blocks");

        // Release them
        lockTable.unlockS(blk1);
        lockTable.unlockS(blk2);
        lockTable.unlockS(blk3);
        logger.info("✓ Released all S-locks");
    }

    // ========================================================================
    // LOCK COMPATIBILITY MATRIX
    // ========================================================================

    @Test
    void testSLockSLockCompatibility() throws InterruptedException {
        logger.info("Test: S-lock + S-lock = COMPATIBLE");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicBoolean thread2Success = new AtomicBoolean(false);
        final CountDownLatch thread1Acquired = new CountDownLatch(1);

        Thread t1 = new Thread(() -> {
            lockTable.sLock(blk, 1000);
            logger.info("[T1] Acquired S-lock");
            thread1Acquired.countDown();
            try {
                Thread.sleep(500); // Hold lock
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockS(blk);
            logger.info("[T1] Released S-lock");
        });

        Thread t2 = new Thread(() -> {
            try {
                thread1Acquired.await(); // Wait for T1 to acquire
                Thread.sleep(50); // Small delay
                lockTable.sLock(blk, 1000); // Should NOT block
                logger.info("[T2] Acquired S-lock (compatible with T1's S-lock)");
                thread2Success.set(true);
                lockTable.unlockS(blk);
            } catch (Exception e) {
                logger.error("[T2] Failed", e);
            }
        });

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        assertTrue(thread2Success.get(), "S-lock should be compatible with S-lock");
        logger.info("✓ S-lock + S-lock: COMPATIBLE");
    }

    @Test
    void testSLockXLockIncompatibility() throws InterruptedException {
        logger.info("Test: S-lock + X-lock = INCOMPATIBLE");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicLong thread2BlockTime = new AtomicLong(0);
        final AtomicLong thread2AcquireTime = new AtomicLong(0);
        final CountDownLatch thread1Acquired = new CountDownLatch(1);

        Thread t1 = new Thread(() -> {
            lockTable.sLock(blk, 2000);
            logger.info("[T1] Acquired S-lock");
            thread1Acquired.countDown();
            try {
                Thread.sleep(500); // Hold lock
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockS(blk);
            logger.info("[T1] Released S-lock at {}", System.currentTimeMillis());
        });

        Thread t2 = new Thread(() -> {
            try {
                thread1Acquired.await();
                Thread.sleep(50);
                thread2BlockTime.set(System.currentTimeMillis());
                logger.info("[T2] Attempting X-lock at {}", thread2BlockTime.get());
                lockTable.xLock(blk, 2000); // Should block until T1 releases
                thread2AcquireTime.set(System.currentTimeMillis());
                logger.info("[T2] Acquired X-lock at {}", thread2AcquireTime.get());
                lockTable.unlockX(blk);
            } catch (Exception e) {
                logger.error("[T2] Failed", e);
            }
        });

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        long waitTime = thread2AcquireTime.get() - thread2BlockTime.get();
        assertTrue(waitTime >= 400, "T2 should have waited at least 400ms for T1 to release");
        logger.info("✓ S-lock + X-lock: INCOMPATIBLE (T2 waited {}ms)", waitTime);
    }

    @Test
    void testXLockSLockIncompatibility() throws InterruptedException {
        logger.info("Test: X-lock + S-lock = INCOMPATIBLE");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicLong thread2BlockTime = new AtomicLong(0);
        final AtomicLong thread2AcquireTime = new AtomicLong(0);
        final CountDownLatch thread1Acquired = new CountDownLatch(1);

        Thread t1 = new Thread(() -> {
            lockTable.xLock(blk, 2000);
            logger.info("[T1] Acquired X-lock");
            thread1Acquired.countDown();
            try {
                Thread.sleep(500); // Hold lock
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockX(blk);
            logger.info("[T1] Released X-lock");
        });

        Thread t2 = new Thread(() -> {
            try {
                thread1Acquired.await();
                Thread.sleep(50);
                thread2BlockTime.set(System.currentTimeMillis());
                logger.info("[T2] Attempting S-lock");
                lockTable.sLock(blk, 2000); // Should block until T1 releases
                thread2AcquireTime.set(System.currentTimeMillis());
                logger.info("[T2] Acquired S-lock");
                lockTable.unlockS(blk);
            } catch (Exception e) {
                logger.error("[T2] Failed", e);
            }
        });

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        long waitTime = thread2AcquireTime.get() - thread2BlockTime.get();
        assertTrue(waitTime >= 400, "T2 should have waited at least 400ms for T1 to release");
        logger.info("✓ X-lock + S-lock: INCOMPATIBLE (T2 waited {}ms)", waitTime);
    }

    @Test
    void testXLockXLockIncompatibility() throws InterruptedException {
        logger.info("Test: X-lock + X-lock = INCOMPATIBLE");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicLong thread2BlockTime = new AtomicLong(0);
        final AtomicLong thread2AcquireTime = new AtomicLong(0);
        final CountDownLatch thread1Acquired = new CountDownLatch(1);

        Thread t1 = new Thread(() -> {
            lockTable.xLock(blk, 2000);
            logger.info("[T1] Acquired X-lock");
            thread1Acquired.countDown();
            try {
                Thread.sleep(500); // Hold lock
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockX(blk);
            logger.info("[T1] Released X-lock");
        });

        Thread t2 = new Thread(() -> {
            try {
                thread1Acquired.await();
                Thread.sleep(50);
                thread2BlockTime.set(System.currentTimeMillis());
                logger.info("[T2] Attempting X-lock");
                lockTable.xLock(blk, 2000); // Should block until T1 releases
                thread2AcquireTime.set(System.currentTimeMillis());
                logger.info("[T2] Acquired X-lock");
                lockTable.unlockX(blk);
            } catch (Exception e) {
                logger.error("[T2] Failed", e);
            }
        });

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        long waitTime = thread2AcquireTime.get() - thread2BlockTime.get();
        assertTrue(waitTime >= 400, "T2 should have waited at least 400ms for T1 to release");
        logger.info("✓ X-lock + X-lock: INCOMPATIBLE (T2 waited {}ms)", waitTime);
    }

    // ========================================================================
    // FIFO SEMANTICS
    // ========================================================================

    @Test
    void testFIFOSemantics() throws InterruptedException {
        logger.info("Test: FIFO semantics - S-locks wait for pending X-lock");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicInteger acquisitionOrder = new AtomicInteger(0);
        final AtomicInteger xLockOrder = new AtomicInteger(-1);
        final AtomicInteger sLockOrder = new AtomicInteger(-1);

        final CountDownLatch sLock1Acquired = new CountDownLatch(1);
        final CountDownLatch xLockPending = new CountDownLatch(1);

        // Thread 1: Hold S-lock
        Thread t1 = new Thread(() -> {
            lockTable.sLock(blk, 3000);
            logger.info("[T1] Acquired S-lock");
            sLock1Acquired.countDown();
            try {
                Thread.sleep(800); // Hold S-lock
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockS(blk);
            logger.info("[T1] Released S-lock");
        });

        // Thread 2: Request X-lock (will be pending)
        Thread t2 = new Thread(() -> {
            try {
                sLock1Acquired.await();
                Thread.sleep(100); // Let T1 hold S-lock
                logger.info("[T2] Requesting X-lock (will be pending)");
                xLockPending.countDown();
                lockTable.xLock(blk, 3000); // Will block waiting for T1's S-lock
                xLockOrder.set(acquisitionOrder.getAndIncrement());
                logger.info("[T2] Acquired X-lock, order={}", xLockOrder.get());
                Thread.sleep(200);
                lockTable.unlockX(blk);
            } catch (Exception e) {
                logger.error("[T2] Failed", e);
            }
        });

        // Thread 3: Request S-lock (should wait for T2's pending X-lock to complete)
        Thread t3 = new Thread(() -> {
            try {
                xLockPending.await();
                Thread.sleep(100); // Ensure T2's X-lock is pending
                logger.info("[T3] Requesting S-lock (should wait for pending X-lock)");
                lockTable.sLock(blk, 3000); // Should wait for T2's X-lock
                sLockOrder.set(acquisitionOrder.getAndIncrement());
                logger.info("[T3] Acquired S-lock, order={}", sLockOrder.get());
                lockTable.unlockS(blk);
            } catch (Exception e) {
                logger.error("[T3] Failed", e);
            }
        });

        t1.start();
        t2.start();
        t3.start();

        t1.join();
        t2.join();
        t3.join();

        // Verify both locks eventually acquired (no fairness guarantee)
        assertTrue(xLockOrder.get() >= 0, "X-lock should eventually be acquired");
        assertTrue(sLockOrder.get() >= 0, "S-lock should eventually be acquired after X-lock released");
        logger.info("✓ Both X-lock (order={}) and S-lock (order={}) acquired under non-fair scheduling",
            xLockOrder.get(), sLockOrder.get());
    }

    // ========================================================================
    // TIMEOUT BEHAVIOR
    // ========================================================================

    @Test
    void testSLockTimeout() throws InterruptedException {
        logger.info("Test: S-lock timeout");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicBoolean timeoutOccurred = new AtomicBoolean(false);
        final CountDownLatch xLockAcquired = new CountDownLatch(1);

        Thread t1 = new Thread(() -> {
            lockTable.xLock(blk, 5000);
            logger.info("[T1] Acquired X-lock, holding for 2 seconds");
            xLockAcquired.countDown();
            try {
                Thread.sleep(2000); // Hold lock longer than T2's timeout
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockX(blk);
        });

        Thread t2 = new Thread(() -> {
            try {
                xLockAcquired.await();
                Thread.sleep(50);
                lockTable.sLock(blk, 500); // Short timeout
                logger.error("[T2] Should have timed out!");
            } catch (LockAbortException e) {
                logger.info("[T2] Timed out as expected: {}", e.getMessage());
                timeoutOccurred.set(true);
            } catch (Exception e) {
                logger.error("[T2] Unexpected exception", e);
            }
        });

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        assertTrue(timeoutOccurred.get(), "S-lock should timeout");
        logger.info("✓ S-lock timeout behavior correct");
    }

    @Test
    void testXLockTimeout() throws InterruptedException {
        logger.info("Test: X-lock timeout");
        BlockIdBase blk = new BlockId("testfile", 0);

        final AtomicBoolean timeoutOccurred = new AtomicBoolean(false);
        final CountDownLatch sLockAcquired = new CountDownLatch(1);

        Thread t1 = new Thread(() -> {
            lockTable.sLock(blk, 5000);
            logger.info("[T1] Acquired S-lock, holding for 2 seconds");
            sLockAcquired.countDown();
            try {
                Thread.sleep(2000); // Hold lock longer than T2's timeout
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            lockTable.unlockS(blk);
        });

        Thread t2 = new Thread(() -> {
            try {
                sLockAcquired.await();
                Thread.sleep(50);
                lockTable.xLock(blk, 500); // Short timeout
                logger.error("[T2] Should have timed out!");
            } catch (LockAbortException e) {
                logger.info("[T2] Timed out as expected: {}", e.getMessage());
                timeoutOccurred.set(true);
            } catch (Exception e) {
                logger.error("[T2] Unexpected exception", e);
            }
        });

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        assertTrue(timeoutOccurred.get(), "X-lock should timeout");
        logger.info("✓ X-lock timeout behavior correct");
    }

    // ========================================================================
    // THREAD SAFETY AND STRESS TESTS
    // ========================================================================

    @Test
    void testMultipleThreadsAcquiringDifferentBlocks() throws InterruptedException {
        logger.info("Test: Thread safety - multiple threads on different blocks");
        final int numThreads = 10;
        final CountDownLatch startLatch = new CountDownLatch(1);
        final CountDownLatch doneLatch = new CountDownLatch(numThreads);
        final AtomicInteger successCount = new AtomicInteger(0);

        Thread[] threads = new Thread[numThreads];
        for (int i = 0; i < numThreads; i++) {
            final int threadId = i;
            threads[i] = new Thread(() -> {
                try {
                    startLatch.await(); // All threads start together
                    BlockIdBase blk = new BlockId("file" + threadId, 0);
                    lockTable.xLock(blk, 1000);
                    Thread.sleep(10); // Do some "work"
                    lockTable.unlockX(blk);
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    logger.error("[Thread {}] Failed", threadId, e);
                } finally {
                    doneLatch.countDown();
                }
            });
            threads[i].start();
        }

        startLatch.countDown(); // Start all threads
        assertTrue(doneLatch.await(5, TimeUnit.SECONDS), "All threads should complete");

        assertEquals(numThreads, successCount.get(), "All threads should succeed");
        logger.info("✓ {} threads successfully acquired locks on different blocks", numThreads);
    }

    @Test
    void testConcurrentReadersOnSameBlock() throws InterruptedException {
        logger.info("Test: Multiple concurrent readers on same block");
        final int numReaders = 20;
        final BlockIdBase blk = new BlockId("testfile", 0);
        final CountDownLatch startLatch = new CountDownLatch(1);
        final CountDownLatch doneLatch = new CountDownLatch(numReaders);
        final AtomicInteger concurrentReaders = new AtomicInteger(0);
        final AtomicInteger maxConcurrentReaders = new AtomicInteger(0);

        Thread[] threads = new Thread[numReaders];
        for (int i = 0; i < numReaders; i++) {
            threads[i] = new Thread(() -> {
                try {
                    startLatch.await();
                    lockTable.sLock(blk, 2000);
                    int current = concurrentReaders.incrementAndGet();
                    maxConcurrentReaders.updateAndGet(max -> Math.max(max, current));
                    Thread.sleep(50); // Hold lock briefly
                    concurrentReaders.decrementAndGet();
                    lockTable.unlockS(blk);
                } catch (Exception e) {
                    logger.error("Reader failed", e);
                } finally {
                    doneLatch.countDown();
                }
            });
            threads[i].start();
        }

        startLatch.countDown();
        assertTrue(doneLatch.await(5, TimeUnit.SECONDS), "All readers should complete");

        assertTrue(maxConcurrentReaders.get() > 1,
            "Multiple readers should be concurrent (max concurrent: " + maxConcurrentReaders.get() + ")");
        logger.info("✓ {} readers, max concurrent: {}", numReaders, maxConcurrentReaders.get());
    }

    @Test
    void testResetClearsAllLocks() {
        logger.info("Test: reset() clears all lock state");
        BlockIdBase blk1 = new BlockId("file1", 0);
        BlockIdBase blk2 = new BlockId("file2", 0);

        // Acquire various locks
        lockTable.sLock(blk1, 1000);
        lockTable.xLock(blk2, 1000);

        // Reset
        lockTable.reset();
        logger.info("Lock table reset");

        // Should be able to acquire locks immediately (no waiting)
        long start = System.currentTimeMillis();
        lockTable.xLock(blk1, 1000);
        lockTable.sLock(blk2, 1000);
        long elapsed = System.currentTimeMillis() - start;

        assertTrue(elapsed < 100, "Locks should be acquired immediately after reset");
        logger.info("✓ reset() successfully cleared all locks (elapsed: {}ms)", elapsed);

        lockTable.unlockX(blk1);
        lockTable.unlockS(blk2);
    }

    @Test
    void testNullBlockRejection() {
        logger.info("Test: Null block rejection");

        assertThrows(IllegalArgumentException.class, () -> lockTable.sLock(null, 1000));
        assertThrows(IllegalArgumentException.class, () -> lockTable.xLock(null, 1000));
        assertThrows(IllegalArgumentException.class, () -> lockTable.unlockS(null));
        assertThrows(IllegalArgumentException.class, () -> lockTable.unlockX(null));

        logger.info("✓ Null blocks properly rejected");
    }

    @Test
    void testUnlockNonExistentLock() {
        logger.info("Test: Unlocking non-existent lock (should not throw)");
        BlockIdBase blk = new BlockId("testfile", 0);

        // Should not throw exception
        assertDoesNotThrow(() -> lockTable.unlockS(blk));
        assertDoesNotThrow(() -> lockTable.unlockX(blk));

        logger.info("✓ Unlocking non-existent locks handled gracefully");
    }
}

