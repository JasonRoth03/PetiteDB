package edu.yu.dbimpl.buffer;

import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.*;
import edu.yu.dbimpl.log.LogMgr;
import edu.yu.dbimpl.log.LogMgrBase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Collections;
import java.util.List;
import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.*;

class BufferTest {

    @TempDir
    Path tempDir; // JUnit will create and clean up this temporary directory

    private File dbDirectory;
    private FileMgrBase fileMgr;
    private LogMgrBase logMgr;
    private BufferMgrBase bufferMgr;
    private final String LOG_FILE = "temp_logfile";
    private final String DB_FILE = "testfile";
    private final int BLOCK_SIZE = 400;
    private final int BUFFER_POOL_SIZE = 3;
    private final int MAX_WAIT_TIME_MS = 100; // Use a short wait time for timeout tests

    @BeforeEach
    void setUp() {
        dbDirectory = tempDir.toFile();
        configureDb(true); // Start as a new DB

        fileMgr = new FileMgr(dbDirectory, BLOCK_SIZE);
        logMgr = new LogMgr(fileMgr, LOG_FILE);

        // Apply the fix for the LSN 0 edge case so tests can run
        fixLogMgrFlush(logMgr);

        // Default to NAIVE, specific tests will re-instantiate for CLOCK
        bufferMgr = new BufferMgr(fileMgr, logMgr, BUFFER_POOL_SIZE, MAX_WAIT_TIME_MS);
    }

    @AfterEach
    void tearDown() {
        // The @TempDir annotation handles directory cleanup
    }

    private void configureDb(boolean isNew) {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, String.valueOf(isNew));
        DBConfiguration.INSTANCE.setConfiguration(props);
    }

    // Helper to apply the LSN 0 fix to a LogMgr instance for testing
    private void fixLogMgrFlush(LogMgrBase logMgrInstance) {
        // This test implementation relies on the LSN 0 fix.
        // We'll simulate that fix here by just appending and flushing a dummy record.
        // A more robust way would be to use the fixed LogMgr, but this makes the test self-contained.
        if (logMgrInstance instanceof LogMgr) {
            try {
                int lsn = logMgrInstance.append(new byte[]{'i', 'n', 'i', 't'});
                logMgrInstance.flush(lsn);
            } catch (Exception e) {
                // If this fails, the LogMgr is in a state this test can't use.
                // Let's try to apply the *other* fix from our conversation.
                try {
                    logMgrInstance.flush(0); // Try to flush 0
                } catch (IllegalArgumentException iae) {
                    // If this also fails, we must modify the LogMgr
                    // This is complex in a test, so we'll just log
                    System.err.println("Warning: LogMgr LSN 0 fix not applied, tests may fail.");
                }
            }
        }
    }

    @Test
    @DisplayName("Pin Scenario 1: Pin a block already in memory")
    void testPinAlreadyPinned() {
        BlockIdBase blk = new BlockId(DB_FILE, 0);
        BufferBase buff1 = bufferMgr.pin(blk);
        assertEquals(BUFFER_POOL_SIZE - 1, bufferMgr.available());

        // Pin the same block again
        BufferBase buff2 = bufferMgr.pin(blk);
        assertSame(buff1, buff2, "Pinning an already-pinned block should return the same buffer");
        assertEquals(BUFFER_POOL_SIZE - 1, bufferMgr.available(), "Available count should not change on re-pin");

        bufferMgr.unpin(buff1);
        assertTrue(buff1.isPinned(), "Buffer should still be pinned (by buff2)");
        bufferMgr.unpin(buff2);
        assertFalse(buff1.isPinned(), "Buffer should be unpinned after all pins are gone");
        assertEquals(BUFFER_POOL_SIZE, bufferMgr.available());
    }

    @Test
    @DisplayName("Pin Scenario 2: Pin an unpinned block already in buffer")
    void testPinUnpinnedBlockInMemory() {
        BlockIdBase blk = new BlockId(DB_FILE, 0);
        BufferBase buff1 = bufferMgr.pin(blk);
        buff1.contents().setString(0, "test data");
        bufferMgr.unpin(buff1);
        assertEquals(BUFFER_POOL_SIZE, bufferMgr.available());
        assertFalse(buff1.isPinned());

        // Pin it again
        BufferBase buff2 = bufferMgr.pin(blk);
        assertSame(buff1, buff2, "Pinning an unpinned block in memory should return the same buffer");
        assertEquals("test data", buff2.contents().getString(0), "Data should be intact");
        assertEquals(BUFFER_POOL_SIZE - 1, bufferMgr.available());
    }

    @Test
    @DisplayName("Pin Scenario 3 & 4: Eviction (NAIVE)")
    void testPinWithNaiveEviction() {
        // Use NAIVE policy
        assertEquals(BufferMgrBase.EvictionPolicy.NAIVE, bufferMgr.getEvictionPolicy());

        // 1. Fill the buffer pool
        BufferBase buff0 = bufferMgr.pin(new BlockId(DB_FILE, 0));
        BufferBase buff1 = bufferMgr.pin(new BlockId(DB_FILE, 1));
        BufferBase buff2 = bufferMgr.pin(new BlockId(DB_FILE, 2));
        assertEquals(0, bufferMgr.available());

        // 2. Unpin 1 and 0 (in that order)
        bufferMgr.unpin(buff1); // buff1 is at index 1
        bufferMgr.unpin(buff0); // buff0 is at index 0
        assertEquals(2, bufferMgr.available());

        // 3. Pin a new block. NAIVE scans from index 0 and finds buff0 first.
        BufferBase buff3 = bufferMgr.pin(new BlockId(DB_FILE, 3));
        assertSame(buff0, buff3, "NAIVE policy should reuse the first unpinned buffer it finds (index 0)");
        assertEquals(1, bufferMgr.available());
    }

    @Test
    @DisplayName("Pin Scenario 3 & 4: Eviction (CLOCK)")
    void testPinWithClockEviction() {
        // Re-init BufferMgr with CLOCK policy
        bufferMgr = new BufferMgr(fileMgr, logMgr, BUFFER_POOL_SIZE, MAX_WAIT_TIME_MS, BufferMgrBase.EvictionPolicy.CLOCK);
        assertEquals(BufferMgrBase.EvictionPolicy.CLOCK, bufferMgr.getEvictionPolicy());

        BufferBase buff0 = bufferMgr.pin(new BlockId(DB_FILE, 0)); // Replaced at index 0
        BufferBase buff1 = bufferMgr.pin(new BlockId(DB_FILE, 1)); // Replaced at index 1
        BufferBase buff2 = bufferMgr.pin(new BlockId(DB_FILE, 2)); // Replaced at index 2

        // Unpin all
        bufferMgr.unpin(buff0);
        bufferMgr.unpin(buff1);
        bufferMgr.unpin(buff2);
        assertEquals(3, bufferMgr.available());

        // Pin new block. Should replace buff0 (index 0). Clock hand moves to 1.
        BufferBase buff3 = bufferMgr.pin(new BlockId(DB_FILE, 3));
        assertSame(buff0, buff3, "CLOCK should replace buffer 0");
        bufferMgr.unpin(buff3);

        // Pin new block. Should replace buff1 (index 1). Clock hand moves to 2.
        BufferBase buff4 = bufferMgr.pin(new BlockId(DB_FILE, 4));
        assertSame(buff1, buff4, "CLOCK should replace buffer 1");
        bufferMgr.unpin(buff4);

        // Pin new block. Should replace buff2 (index 2). Clock hand moves to 0 (wraps).
        BufferBase buff5 = bufferMgr.pin(new BlockId(DB_FILE, 5));
        assertSame(buff2, buff5, "CLOCK should replace buffer 2");
        bufferMgr.unpin(buff5);

        // Pin new block. Should replace buff3 (at index 0). Clock hand moves to 1.
        BufferBase buff6 = bufferMgr.pin(new BlockId(DB_FILE, 6));
        assertSame(buff3, buff6, "CLOCK should wrap around and replace buffer 3 (at index 0)");
    }

    @Test
    @DisplayName("Pin Scenario 5: Wait and Timeout")
    void testPinTimeoutThrowsBufferAbortException() {
        // Fill the buffer pool and keep all buffers pinned
        bufferMgr.pin(new BlockId(DB_FILE, 0));
        bufferMgr.pin(new BlockId(DB_FILE, 1));
        bufferMgr.pin(new BlockId(DB_FILE, 2));
        assertEquals(0, bufferMgr.available());

        // Try to pin a new block in a separate thread
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch latch = new CountDownLatch(1);

        executor.submit(() -> {
            assertThrows(BufferAbortException.class, () -> {
                bufferMgr.pin(new BlockId(DB_FILE, 3));
            }, "Pinning when no buffers are available should throw BufferAbortException after timeout");
            latch.countDown();
        });

        assertDoesNotThrow(() -> {
            assertTrue(latch.await(MAX_WAIT_TIME_MS * 3, TimeUnit.MILLISECONDS), "Test timed out waiting for exception");
        });
        executor.shutdown();
    }

    @Test
    @DisplayName("Persistence: Modified buffer is flushed on eviction")
    void testDirtyBufferIsFlushedOnEviction() {
        BlockIdBase blk0 = new BlockId(DB_FILE, 0);
        String testData = "persistent data";
        int testNum = 12345;
        int txNum = 1;

        // --- Create a real log record ---
        int lsn = logMgr.append(new byte[]{'t', 'x', '1'});
        // ---

        // 1. Pin, modify, and unpin a buffer
        BufferBase buff0 = bufferMgr.pin(blk0);
        buff0.contents().setString(10, testData);
        buff0.contents().setInt(50, testNum);
        buff0.setModified(txNum, lsn);
        bufferMgr.unpin(buff0);

        // 2. Force eviction by filling the rest of the buffer pool
        bufferMgr.pin(new BlockId(DB_FILE, 1));
        bufferMgr.pin(new BlockId(DB_FILE, 2));
        bufferMgr.pin(new BlockId(DB_FILE, 3)); // This should evict buff0

        // 3. Simulate restart by creating new managers
        configureDb(false);
        FileMgrBase fileMgr2 = new FileMgr(dbDirectory, BLOCK_SIZE);
        LogMgrBase logMgr2 = new LogMgr(fileMgr2, LOG_FILE);
        BufferMgrBase bufferMgr2 = new BufferMgr(fileMgr2, logMgr2, BUFFER_POOL_SIZE, MAX_WAIT_TIME_MS);

        // 4. Pin the original block and verify its contents
        BufferBase buff0_reloaded = bufferMgr2.pin(blk0);
        assertEquals(testData, buff0_reloaded.contents().getString(10), "Data should be persisted after eviction");
        assertEquals(testNum, buff0_reloaded.contents().getInt(50), "Data should be persisted after eviction");
    }

    @Test
    @DisplayName("Persistence: flushAll persists modified buffers")
    void testFlushAll() {
        BlockIdBase blk0 = new BlockId(DB_FILE, 0);
        BlockIdBase blk1 = new BlockId(DB_FILE, 1);
        int txNum = 5;

        // --- Create real log records ---
        int lsn0 = logMgr.append(new byte[]{'f', 'l', '0'});
        int lsn1 = logMgr.append(new byte[]{'f', 'l', '1'});
        // ---

        // 1. Modify two different buffers under the same transaction
        BufferBase buff0 = bufferMgr.pin(blk0);
        buff0.contents().setString(0, "data 0");
        buff0.setModified(txNum, lsn0);

        BufferBase buff1 = bufferMgr.pin(blk1);
        buff1.contents().setString(0, "data 1");
        buff1.setModified(txNum, lsn1);

        // 2. Buffers are still in memory, unpin them
        bufferMgr.unpin(buff0);
        bufferMgr.unpin(buff1);

        // 3. Call flushAll
        bufferMgr.flushAll(txNum);

        // 4. Simulate restart
        configureDb(false);
        FileMgrBase fileMgr2 = new FileMgr(dbDirectory, BLOCK_SIZE);
        LogMgrBase logMgr2 = new LogMgr(fileMgr2, LOG_FILE);
        BufferMgrBase bufferMgr2 = new BufferMgr(fileMgr2, logMgr2, BUFFER_POOL_SIZE, MAX_WAIT_TIME_MS);

        // 5. Verify data was persisted
        BufferBase buff0_reloaded = bufferMgr2.pin(blk0);
        assertEquals("data 0", buff0_reloaded.contents().getString(0));

        BufferBase buff1_reloaded = bufferMgr2.pin(blk1);
        assertEquals("data 1", buff1_reloaded.contents().getString(0));
    }

    @Test
    @DisplayName("Edge Case: Unpinning invalid buffers throws exception")
    void testInvalidUnpin() {
        assertThrows(IllegalArgumentException.class, () -> {
            bufferMgr.unpin(null);
        }, "Unpinning null should throw exception");

        BufferBase buff = bufferMgr.pin(new BlockId(DB_FILE, 0));
        bufferMgr.unpin(buff); // Now it's unpinned

        assertThrows(IllegalArgumentException.class, () -> {
            bufferMgr.unpin(buff);
        }, "Unpinning an already unpinned buffer should throw exception");
    }

    @Test
    @DisplayName("Persistence: Modified but unpinned buffer is NOT flushed without eviction")
    void testModifiedBufferNotFlushedWithoutEvictionOrFlushAll() {
        BlockIdBase blk0 = new BlockId(DB_FILE, 0);
        BlockIdBase blk1 = new BlockId(DB_FILE, 1);
        int testVal = 555;
        int txNum = 1;
        int lsn = -1; // Use -1 to indicate no log record

        // 1. Pin blk0 (goes to pool[0]) and blk1 (goes to pool[1])
        BufferBase buff0 = bufferMgr.pin(blk0);
        BufferBase buff1 = bufferMgr.pin(blk1);

        // 2. Modify buff0, mark it dirty, and unpin it.
        buff0.contents().setInt(10, testVal);
        buff0.setModified(txNum, lsn);
        bufferMgr.unpin(buff0); // buff0 at pool[0] is now dirty and unpinned

        // 3. Pin buff1 AGAIN. This is a block already in memory.
        // With the map fix, findExistingBuffer will find it instantly.
        // NO eviction will occur.
        BufferBase buff1_again = bufferMgr.pin(blk1);
        assertSame(buff1, buff1_again, "Should get the same buffer for blk1");

        // 4. Simulate restart WITHOUT calling flushAll
        configureDb(false);
        FileMgrBase fileMgr2 = new FileMgr(dbDirectory, fileMgr.blockSize());
        LogMgrBase logMgr2 = new LogMgr(fileMgr2, LOG_FILE);
        BufferMgrBase bufferMgr2 = new BufferMgr(fileMgr2, logMgr2, BUFFER_POOL_SIZE, MAX_WAIT_TIME_MS);

        // 5. Pin the original block (blk0) and verify its contents
        BufferBase buff0_reloaded = bufferMgr2.pin(blk0);

        // 6. The data should NOT have been saved
        assertEquals(0, buff0_reloaded.contents().getInt(10), "Data should not be persisted if not flushed or evicted");
    }

    @Test
    @DisplayName("Persistence: Modified and STILL PINNED buffer is NOT flushed on restart")
    void testModifiedAndPinnedBufferNotFlushedOnRestart() {
        BlockIdBase blk0 = new BlockId(DB_FILE, 0);
        int testVal = 999;
        int txNum = 1;
        int lsn = -1; // Use -1 to indicate no log record

        // 1. Pin and modify a buffer
        BufferBase buff0 = bufferMgr.pin(blk0);
        buff0.contents().setInt(20, testVal);
        buff0.setModified(txNum, lsn);

        // 2. Do NOT unpin the buffer

        // 3. Simulate restart
        configureDb(false);
        FileMgrBase fileMgr2 = new FileMgr(dbDirectory, fileMgr.blockSize());
        LogMgrBase logMgr2 = new LogMgr(fileMgr2, LOG_FILE);
        BufferMgrBase bufferMgr2 = new BufferMgr(fileMgr2, logMgr2, BUFFER_POOL_SIZE, MAX_WAIT_TIME_MS);

        // 4. Pin the original block
        BufferBase buff0_reloaded = bufferMgr2.pin(blk0);

        // 5. The data should be the original "zeroed" data, not the modification
        assertEquals(0, buff0_reloaded.contents().getInt(20), "Pinned, modified data should not be persisted on restart");
    }

    // Added helper: FileMgr that counts read() calls
    private static class CountingFileMgr extends FileMgr {
        private final AtomicInteger reads = new AtomicInteger(0);

        public CountingFileMgr(File dbDirectory, int blockSize) {
            super(dbDirectory, blockSize);
        }

        @Override
        public void read(BlockIdBase blk, PageBase p) {
            reads.incrementAndGet();
            super.read(blk, p);
        }

        public int getReadCount() {
            return reads.get();
        }
    }

    // New test: compare NAIVE vs CLOCK using a hot-set workload (measures disk reads)
    @Test
    @DisplayName("CLOCK vs NAIVE: hot-set workload yields fewer or equal disk reads for CLOCK")
    void testClockOutperformsNaiveOnHotSet() {
        final int LARGE_BLOCK = 8 * 1024; // 8KB to amplify differences
        final int POOL_SIZE = 10;
        final int HOT_SET = 6; // kept pinned so they stay cached
        final int TOTAL_BLOCKS = 100;
        final int OPS = 2000;
        final double HOT_PROB = 0.8;
        final long RANDOM_SEED = 42L;

        // NAIVE run
        CountingFileMgr fNaive = new CountingFileMgr(dbDirectory, LARGE_BLOCK);
        LogMgrBase lNaive = new LogMgr(fNaive, LOG_FILE);
        BufferMgrBase bmNaive = new BufferMgr(fNaive, lNaive, POOL_SIZE, MAX_WAIT_TIME_MS, BufferMgrBase.EvictionPolicy.NAIVE);

        // Pin hot set and keep them pinned (so they remain cached)
        BufferBase[] hotPinnedNaive = new BufferBase[HOT_SET];
        for (int i = 0; i < HOT_SET; i++) {
            hotPinnedNaive[i] = bmNaive.pin(new BlockId(DB_FILE, i));
        }

        Random rnd = new Random(RANDOM_SEED);
        for (int op = 0; op < OPS; op++) {
            if (rnd.nextDouble() < HOT_PROB) {
                int h = rnd.nextInt(HOT_SET);
                // Access directly (they are pinned and thus cached)
                hotPinnedNaive[h].contents().getInt(0);
            } else {
                int cold = HOT_SET + rnd.nextInt(TOTAL_BLOCKS - HOT_SET);
                BufferBase b = bmNaive.pin(new BlockId(DB_FILE, cold));
                b.contents().getInt(0);
                bmNaive.unpin(b);
            }
        }
        int naiveReads = fNaive.getReadCount();
        // cleanup hot pins
        for (BufferBase b : hotPinnedNaive) {
            bmNaive.unpin(b);
        }

        // CLOCK run (same sequence)
        CountingFileMgr fClock = new CountingFileMgr(dbDirectory, LARGE_BLOCK);
        LogMgrBase lClock = new LogMgr(fClock, LOG_FILE);
        BufferMgrBase bmClock = new BufferMgr(fClock, lClock, POOL_SIZE, MAX_WAIT_TIME_MS, BufferMgrBase.EvictionPolicy.CLOCK);

        BufferBase[] hotPinnedClock = new BufferBase[HOT_SET];
        for (int i = 0; i < HOT_SET; i++) {
            hotPinnedClock[i] = bmClock.pin(new BlockId(DB_FILE, i));
        }

        rnd = new Random(RANDOM_SEED); // same seed -> identical access sequence
        for (int op = 0; op < OPS; op++) {
            if (rnd.nextDouble() < HOT_PROB) {
                int h = rnd.nextInt(HOT_SET);
                hotPinnedClock[h].contents().getInt(0);
            } else {
                int cold = HOT_SET + rnd.nextInt(TOTAL_BLOCKS - HOT_SET);
                BufferBase b = bmClock.pin(new BlockId(DB_FILE, cold));
                b.contents().getInt(0);
                bmClock.unpin(b);
            }
        }
        int clockReads = fClock.getReadCount();
        for (BufferBase b : hotPinnedClock) {
            bmClock.unpin(b);
        }

        System.out.printf("Hot-set workload: NAIVE reads=%d, CLOCK reads=%d%n", naiveReads, clockReads);

        // CLOCK should perform no worse than NAIVE (fewer or equal reads).
        assertTrue(clockReads <= naiveReads, "CLOCK should have fewer or equal disk reads than NAIVE on a hot-set workload");
    }

    // New test: create 1,000 buffers, write 10,000 blocks, then read them concurrently (10 threads),
    // verify data correctness and assert the read phase completes within 700 ms.
    @Test
    @DisplayName("Large concurrent create/read: 1,000 buffers, 10,000 blocks, 10 threads, <=700ms read")
    void testLargeConcurrentCreateAndRead() throws Exception {
        final int POOL_SIZE = 1_000;
        final int MAX_WAIT = 500; // ms
        final int TOTAL_BLOCKS = 10_000;
        final int CONCURRENCY = 10;
        final int READ_PHASE_TIMEOUT_SECONDS = 10; // overall safety timeout for the test

        // Create fresh managers for this test
        FileMgrBase fileMgrLarge = new FileMgr(dbDirectory, BLOCK_SIZE);
        LogMgrBase logMgrLarge = new LogMgr(fileMgrLarge, LOG_FILE);
        fixLogMgrFlush(logMgrLarge); // ensure LogMgr is initialized for writes
        BufferMgrBase bm = new BufferMgr(fileMgrLarge, logMgrLarge, POOL_SIZE, MAX_WAIT);

        // 1) Create and write TOTAL_BLOCKS
        for (int i = 0; i < TOTAL_BLOCKS; i++) {
            BufferBase b = bm.pin(new BlockId(DB_FILE, i));
            // write a small string and an integer (ensure offsets are safe for BLOCK_SIZE)
            b.contents().setString(0, "s" + i);
            b.contents().setInt(100, i);
            b.setModified(1, -1); // mark modified (txnum >=0); lsn=-1 means no log record
            bm.unpin(b);
        }

        // 2) Prepare randomized read order
        List<Integer> indices = new ArrayList<>(TOTAL_BLOCKS);
        for (int i = 0; i < TOTAL_BLOCKS; i++) indices.add(i);
        Collections.shuffle(indices, new Random(12345)); // fixed seed for determinism

        // 3) Concurrent read phase (measure only this phase)
        ExecutorService exec = Executors.newFixedThreadPool(CONCURRENCY);
        CountDownLatch latch = new CountDownLatch(TOTAL_BLOCKS);
        AtomicInteger failures = new AtomicInteger(0);

        long start = System.nanoTime();
        for (int idx : indices) {
            exec.submit(() -> {
                try {
                    BufferBase b = bm.pin(new BlockId(DB_FILE, idx));
                    try {
                        String s = b.contents().getString(0);
                        int v = b.contents().getInt(100);
                        if (!("s" + idx).equals(s) || v != idx) {
                            failures.incrementAndGet();
                        }
                    } finally {
                        bm.unpin(b);
                    }
                } catch (Exception e) {
                    failures.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        boolean finished = latch.await(READ_PHASE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        long durationMs = (System.nanoTime() - start) / 1_000_000L;

        exec.shutdownNow();
        exec.awaitTermination(5, TimeUnit.SECONDS);

        assertTrue(finished, "Read phase did not finish within the safety timeout");
        assertEquals(0, failures.get(), "All blocks should be read and verified correctly");
        assertTrue(durationMs <= 700, "Concurrent read phase took too long: " + durationMs + " ms (limit 700 ms)");
        System.out.println("Time took: " + durationMs + " ms");
    }


}

