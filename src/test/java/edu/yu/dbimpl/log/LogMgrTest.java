package edu.yu.dbimpl.log;

import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.file.FileMgr;
import edu.yu.dbimpl.file.Page;
import edu.yu.dbimpl.file.PageBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A comprehensive test suite for the LogMgr.
 * This class validates core functionality, persistence, concurrency, and edge cases.
 */
class LogMgrTest {

    @TempDir
    File dbDirectory; // JUnit manages this temporary directory.
    private FileMgr fileMgr;
    private LogMgr logMgr;
    private final int BLOCK_SIZE = 400;
    private final String LOG_FILE = "test_logfile";

    @BeforeEach
    void setUp() {
        // Configure for a fresh database start for each test.
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.setConfiguration(props);

        fileMgr = new FileMgr(dbDirectory, BLOCK_SIZE);
        logMgr = new LogMgr(fileMgr, LOG_FILE);
    }

    // A test double to track disk writes, avoiding a full mocking framework.
    private static class WriteTrackingFileMgr extends FileMgr {
        public final AtomicInteger writeCallCount = new AtomicInteger(0);
        public WriteTrackingFileMgr(File dbDirectory, int blocksize) { super(dbDirectory, blocksize); }
        @Override public void write(BlockIdBase blk, PageBase p) {
            writeCallCount.incrementAndGet();
            super.write(blk, p);
        }
    }

    // Helper to create a structured byte array payload.
    private byte[] buildRecord(String content, int value) {
        int requiredSize = PageBase.maxLength(content.length()) + Integer.BYTES;
        byte[] data = new byte[requiredSize];
        PageBase wrapper = new Page(data);
        wrapper.setString(0, content);
        wrapper.setInt(PageBase.maxLength(content.length()), value);
        return data;
    }

    // Helper to decode a structured byte array payload.
    private Map.Entry<String, Integer> readRecord(byte[] data) {
        PageBase wrapper = new Page(data);
        String content = wrapper.getString(0);
        int intPos = PageBase.maxLength(content.length());
        int value = wrapper.getInt(intPos);
        return Map.entry(content, value);
    }

    @Test
    @DisplayName("Core: Append records, assign LSNs, and iterate in reverse")
    void testCoreAppendAndIterateFunctionality() {
        // This single test validates the fundamental append/iterate contract.
        List<byte[]> writtenRecords = List.of(
                buildRecord("first_op", 100),
                buildRecord("second_op", 200),
                buildRecord("third_op", 300)
        );

        // Append records and check that LSNs are assigned sequentially from 0.
        for (int i = 0; i < writtenRecords.size(); i++) {
            assertEquals(i, logMgr.append(writtenRecords.get(i)), "LSN should be sequential.");
        }

        // Retrieve records using the iterator.
        List<byte[]> readRecords = new ArrayList<>();
        logMgr.iterator().forEachRemaining(readRecords::add);

        // Verify the iterator returns records in LIFO (Last-In, First-Out) order.
        assertEquals(writtenRecords.size(), readRecords.size());
        assertArrayEquals(writtenRecords.get(2), readRecords.get(0));
        assertArrayEquals(writtenRecords.get(1), readRecords.get(1));
        assertArrayEquals(writtenRecords.get(0), readRecords.get(2));
    }

    @Test
    @DisplayName("Persistence: Survive a restart and continue LSN sequence")
    void testFullCycleWithRestart() {
        final int recordCount = 500; // Force multiple page rollovers.
        List<String> expectedContent = new ArrayList<>();

        // --- First Session: Write many records ---
        for (int i = 0; i < recordCount; i++) {
            String content = "record_#" + i;
            expectedContent.add(content);
            logMgr.append(buildRecord(content, i * 10));
        }
        logMgr.flush(recordCount - 1); // Persist all records to disk.

        // --- Second Session: Simulate a restart ---
        Properties restartProps = new Properties();
        restartProps.setProperty(DBConfiguration.DB_STARTUP, "false");
        DBConfiguration.INSTANCE.setConfiguration(restartProps);
        LogMgr restartedLogMgr = new LogMgr(new FileMgr(dbDirectory, BLOCK_SIZE), LOG_FILE);

        // Verify the next LSN continues the sequence.
        assertEquals(recordCount, restartedLogMgr.append(buildRecord("new_record", -1)));

        // Verify all old and new records are present.
        List<String> actualContent = new ArrayList<>();
        restartedLogMgr.iterator().forEachRemaining(rec -> actualContent.add(readRecord(rec).getKey()));

        assertEquals(recordCount + 1, actualContent.size());
        assertEquals("new_record", actualContent.get(0)); // Newest is first.
        assertEquals(expectedContent.get(recordCount - 1), actualContent.get(1)); // Previous newest is second.
    }

    @Test
    @DisplayName("Concurrency: Handle multithreaded appends safely and performantly")
    void testConcurrencySafetyAndPerformance() throws InterruptedException {
        final int numThreads = 10;
        final int recordsPerThread = 1_000;
        final int totalRecords = numThreads * recordsPerThread;
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        Set<Integer> uniqueLsns = Collections.synchronizedSet(new HashSet<>());
        CountDownLatch doneLatch = new CountDownLatch(numThreads);

        assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
            for (int i = 0; i < numThreads; i++) {
                final int threadId = i;
                executor.submit(() -> {
                    try {
                        for (int j = 0; j < recordsPerThread; j++) {
                            int lsn = logMgr.append(buildRecord("T" + threadId + "-R" + j, j));
                            uniqueLsns.add(lsn);
                        }
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }
            assertTrue(doneLatch.await(2, TimeUnit.SECONDS), "Threads did not complete in time.");
            executor.shutdown();

            // 1. Verify all records were written by iterating and counting them.
            List<byte[]> records = new ArrayList<>();
            logMgr.iterator().forEachRemaining(records::add);
            assertEquals(totalRecords, records.size());
            // 2. Verify all LSNs were unique and contiguous.
            assertEquals(totalRecords, uniqueLsns.size());
            for (int i = 0; i < totalRecords; i++) {
                assertTrue(uniqueLsns.contains(i), "LSN sequence is not contiguous; missing " + i);
            }
        });
    }


    //~400ms
    @Test
    @DisplayName("Performance and Thread-Safety Test")
    void testConcurrencyAndPerformance() {
        final int NUM_THREADS = 10;
        final int RECORDS_PER_THREAD = 10_000;
        final int TOTAL_RECORDS = NUM_THREADS * RECORDS_PER_THREAD;

        // Use assertTimeoutPreemptively for a hard deadline on the entire test
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            ExecutorService executor = Executors.newFixedThreadPool(NUM_THREADS);
            CountDownLatch latch = new CountDownLatch(NUM_THREADS);

            // --- Start Timing ---
            long startTime = System.nanoTime();

            for (int i = 0; i < NUM_THREADS; i++) {
                final int threadId = i;
                executor.submit(() -> {
                    try {
                        for (int j = 0; j < RECORDS_PER_THREAD; j++) {
                            byte[] record = ("Thread-" + threadId + "-Record-" + j).getBytes();
                            logMgr.append(record);
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }

            latch.await(); // Wait for all threads to complete

            // --- Stop Timing ---
            long endTime = System.nanoTime();
            executor.shutdown();

            long durationMs = TimeUnit.NANOSECONDS.toMillis(endTime - startTime);
            System.out.printf("[TIMING] LogMgr concurrent appends (%d records) took: %,d ms%n", TOTAL_RECORDS, durationMs);
        });

        // Verification after timing to ensure correctness
        int recordCount = 0;
        Iterator<byte[]> it = logMgr.iterator();
        while (it.hasNext()) {
            recordCount++;
            it.next();
        }
        assertEquals(TOTAL_RECORDS, recordCount, "Total records in log should match number appended.");
    }

    @Test
    @DisplayName("Behavior: Flush is optimized to avoid redundant disk writes")
    void testFlushOptimization() {
        WriteTrackingFileMgr trackingFileMgr = new WriteTrackingFileMgr(dbDirectory, BLOCK_SIZE);
        LogMgr logMgrWithTracker = new LogMgr(trackingFileMgr, LOG_FILE);
        logMgrWithTracker.append(buildRecord("rec", 0));
        int lsnToFlush = logMgrWithTracker.append(buildRecord("rec", 1));

        // The first flush of an LSN should trigger a disk write.
        logMgrWithTracker.flush(lsnToFlush);
        int writesAfterFirstFlush = trackingFileMgr.writeCallCount.get();
        assertTrue(writesAfterFirstFlush > 0, "A write should occur for a new LSN.");

        // Flushing the same (or an older) LSN again should be a no-op.
        logMgrWithTracker.flush(lsnToFlush);
        logMgrWithTracker.flush(lsnToFlush - 1);
        assertEquals(writesAfterFirstFlush, trackingFileMgr.writeCallCount.get(), "No new writes should occur for an already persisted LSN.");
    }

    @Test
    @DisplayName("Behavior: Iterator implicitly flushes pending records before reading")
    void testIteratorForcesFlush() {
        logMgr.append(buildRecord("pending_A", 101));
        logMgr.append(buildRecord("pending_B", 202));

        // The iterator must see both records, even without an explicit flush.
        Iterator<byte[]> iterator = logMgr.iterator();

        assertEquals("pending_B", readRecord(iterator.next()).getKey());
        assertEquals("pending_A", readRecord(iterator.next()).getKey());
        assertFalse(iterator.hasNext());
    }

    @Test
    @DisplayName("Edge Case: Reject records that exceed the maximum block capacity")
    void testRecordTooLargeThrowsException() {
        // A record cannot be larger than the block's usable space.
        byte[] largeRecord = new byte[BLOCK_SIZE];
        assertThrows(IllegalArgumentException.class, () -> logMgr.append(largeRecord));
    }

    @Test
    @DisplayName("Edge Case: Handle empty strings and minimal payloads correctly")
    void testMinimalPayloads() {
        logMgr.append(buildRecord("", 999));       // Empty string
        logMgr.append(buildRecord("Z", 1)); // Single-character string

        Iterator<byte[]> iterator = logMgr.iterator();

        Map.Entry<String, Integer> newest = readRecord(iterator.next());
        assertEquals("Z", newest.getKey());
        assertEquals(1, newest.getValue());

        Map.Entry<String, Integer> oldest = readRecord(iterator.next());
        assertEquals("", oldest.getKey());
        assertEquals(999, oldest.getValue());
    }

    @Test
    @DisplayName("Edge Case: Restarting with a completely empty log file")
    void testRestartWithEmptyLog() {
        // Ensure the empty log file is created on disk.
        logMgr.flush(-1);

        // --- Simulate Restart ---
        Properties restartProps = new Properties();
        restartProps.setProperty(DBConfiguration.DB_STARTUP, "false");
        DBConfiguration.INSTANCE.setConfiguration(restartProps);
        LogMgr restartedLogMgr = new LogMgr(new FileMgr(dbDirectory, BLOCK_SIZE), LOG_FILE);

        // The first LSN should be 0.
        int firstLsn = restartedLogMgr.append(buildRecord("first_ever", 1));
        assertEquals(0, firstLsn);

        // Verify the single record is present.
        Iterator<byte[]> iterator = restartedLogMgr.iterator();
        assertTrue(iterator.hasNext());
        assertEquals("first_ever", readRecord(iterator.next()).getKey());
        assertFalse(iterator.hasNext());
    }

    //~650ms
    /**
     * This test mimics the professor's concurrency and performance benchmark based on the provided log output.
     * It uses the specific parameters from that test: 10 threads, 100,000 records, and a 4096-byte block size.
     * A timeout is included because the original log showed a performance-related failure.
     */
    @Test
    @DisplayName("Professor's Concurrency and Performance Test")
    void professorConcurrencyAndPerformanceTest() {
        // --- Parameters from the professor's test log ---
        final int N_THREADS = 10;
        final int N_RECORDS = 100_000;
        final int PROFESSOR_BLOCK_SIZE = 4096;
        // The original test failed at ~3.9s, which was 5x too slow. This implies
        // a required time of <800ms. We set a strict but reasonable timeout.
        final Duration TIMEOUT = Duration.ofSeconds(2);

        assertTimeoutPreemptively(TIMEOUT, () -> {
            // NOTE: We create a NEW FileMgr and LogMgr here because the professor's
            // test uses a different block size (4096) than your setUp() method (400).
            FileMgr customFileMgr = new FileMgr(dbDirectory, PROFESSOR_BLOCK_SIZE);
            LogMgrBase customLogMgr = new LogMgr(customFileMgr, LOG_FILE);

            ExecutorService executor = Executors.newFixedThreadPool(N_THREADS);
            List<Future<Integer>> futures = new ArrayList<>();

            // --- Write Phase ---
            // Submit all 100,000 append tasks to the thread pool.
            for (int i = 0; i < N_RECORDS; i++) {
                final int recordNum = i;
                Callable<Integer> writeTask = () -> {
                    byte[] logRecord = buildRecord("tx_123_op_456_data_", recordNum);
                    return customLogMgr.append(logRecord);
                };
                futures.add(executor.submit(writeTask));
            }

            // --- Evaluation Phase ---
            // Check every Future to ensure no exceptions were thrown during append.
            // We also collect the LSNs to verify they are all unique.
            Set<Integer> returnedLsns = new HashSet<>();
            for (Future<Integer> future : futures) {
                try {
                    returnedLsns.add(future.get());
                } catch (Exception e) {
                    // Fail the test immediately if any append operation failed.
                    fail("A concurrent append task threw an exception.", e);
                }
            }

            executor.shutdown();
            assertTrue(executor.awaitTermination(500, TimeUnit.MILLISECONDS), "Executor did not shut down in time.");

            // --- Verification Phase ---
            // 1. Verify that all LSNs were unique.
            assertEquals(N_RECORDS, returnedLsns.size(), "Each append should have returned a unique LSN.");

            // 2. Verify the correct total number of records by iterating through the log.
            int recordCount = 0;
            Iterator<byte[]> it = customLogMgr.iterator();
            while (it.hasNext()) {
                recordCount++;
                it.next();
            }
            assertEquals(N_RECORDS, recordCount, "The number of records in the log file should match the number appended.");

        }, "Test failed due to timeout. Your LogMgr implementation is not performant enough for this workload.");
    }
}