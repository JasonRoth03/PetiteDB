package edu.yu.dbimpl.file;

import edu.yu.dbimpl.config.DBConfiguration;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class FileMgrTest {
    private static final Logger logger = LogManager.getLogger(FileMgrTest.class);
    private File testDbDirectory;
    private final String testDirName = "filemgr_test_db";

    @BeforeEach
    void setUp() {
        // Create a temporary directory for each test to ensure isolation
        testDbDirectory = new File(testDirName);
        if (testDbDirectory.exists()) {
            // Clean up from previous failed runs if necessary
            deleteDirectory(testDbDirectory);
        }
        testDbDirectory.mkdirs();

        // Default configuration for most tests is a new DB
        configureDb(true);
    }

    @AfterEach
    void tearDown() {
        // Clean up the directory after each test
        deleteDirectory(testDbDirectory);
    }

    @Test
    void readFromNonExistentFile() {
        FileMgrBase fileMgr = new FileMgr(testDbDirectory, 400);
        BlockIdBase blk = new BlockId("nonexistent.dat", 0);
        PageBase p = new Page(fileMgr.blockSize());

        // Read from a file that has not been created yet
        fileMgr.read(blk, p);
        System.out.println(p.getInt(0));
        System.out.println(p.getString(100));
        System.out.println(p.getBytes(200));
        System.out.println(p.getBoolean(54));
        System.out.println(p.getDouble(98));
        // The page should be filled with default "zero" values
        assertEquals(0, p.getInt(0), "Reading from non-existent file should result in a zeroed page");
        assertEquals("", p.getString(100), "String from non-existent file should be empty");
    }

    @Test
    void writeToNonExistentFile() {
        FileMgrBase fileMgr = new FileMgr(testDbDirectory, 400);
        BlockIdBase blk = new BlockId("newfile.dat", 0);
        PageBase pWrite = new Page(fileMgr.blockSize());
        String testString = "Hello, World!";
        int testInt = 12345;

        pWrite.setString(20, testString);
        pWrite.setInt(60, testInt);

        // Writing should create the file on-demand
        fileMgr.write(blk, pWrite);

        PageBase pRead = new Page(fileMgr.blockSize());
        fileMgr.read(blk, pRead);

        assertEquals(testString, pRead.getString(20));
        assertEquals(testInt, pRead.getInt(60));
    }

    @Test
    void pageBoundaryOverflowTest() {
        int blockSize = 100;
        FileMgrBase fileMgr = new FileMgr(testDbDirectory, blockSize);
        PageBase p = new Page(fileMgr.blockSize());

        // Create a string that is guaranteed to be too large for the page
        String oversizedString = "a".repeat(blockSize);

        // Writing a string that overflows the page's capacity should throw an exception
        assertThrows(IllegalArgumentException.class, () -> {
            p.setString(0, oversizedString);
        }, "Should throw exception when string overflows page boundaries");
    }

    @Test
    void persistenceTest() {
        int blockSize = 400;
        String filename = "persistent_data.dat";
        BlockIdBase blk = new BlockId(filename, 5);
        String testString = "This data must survive.";
        int testInt = 9876;

        // --- Phase 1: Create and write to a new database ---
        configureDb(true);
        FileMgrBase fileMgr1 = new FileMgr(testDbDirectory, blockSize);
        PageBase pWrite = new Page(blockSize);
        pWrite.setString(10, testString);
        pWrite.setInt(50, testInt);
        fileMgr1.write(blk, pWrite);

        // --- Phase 2: Create a new FileMgr for the existing database ---
        // This simulates a database shutdown and restart
        configureDb(false);
        FileMgrBase fileMgr2 = new FileMgr(testDbDirectory, blockSize);

        // Verify that the new FileMgr sees the correct file length
        assertEquals(6, fileMgr2.length(filename));

        // Read the data back and verify it's intact
        PageBase pRead = new Page(blockSize);
        fileMgr2.read(blk, pRead);
        assertEquals(testString, pRead.getString(10));
        assertEquals(testInt, pRead.getInt(50));
    }

    @Test
    void largeFileReadWriteTest() {
        int blockSize = 4096;
        int blockCount = 400;
        String filename = "largefile.dat";

        configureDb(true);
        FileMgrBase fileMgr = new FileMgr(testDbDirectory, blockSize);
        PageBase pWrite = new Page(blockSize);

        // Determine max string length that can fit in a block, accounting for the appended number
        int maxBlockNumberLength = String.valueOf(blockCount - 1).length();
        int maxStrLen = blockSize - Integer.BYTES - maxBlockNumberLength;
        String baseString = "X".repeat(maxStrLen);

        // Phase 1: Write 400 blocks to disk, each filled with a unique string
        for (int i = 0; i < blockCount; i++) {
            BlockIdBase blk = fileMgr.append(filename);
            assertEquals(i, blk.number());

            String data = baseString + i; // Make each block's data unique
            pWrite.setString(0, data);
            fileMgr.write(blk, pWrite);
        }

        assertEquals(blockCount, fileMgr.length(filename), "File should have 400 blocks after writing");

        // Phase 2: Read the 400 blocks back and verify contents
        PageBase pRead = new Page(blockSize);
        for (int i = 0; i < blockCount; i++) {
            BlockIdBase blk = new BlockId(filename, i);
            fileMgr.read(blk, pRead);
            String expectedData = baseString + i;
            assertEquals(expectedData, pRead.getString(0), "Data in block " + i + " did not match");
        }
    }

    //~1.5 seconds
    @Test
    void concurrencyAndPerformanceTest() throws InterruptedException {
        logger.info("Starting concurrency and performance test...");
        final int THREAD_COUNT = 10;
        final int BLOCKS_PER_THREAD = 1_000;
        final int TOTAL_BLOCKS = THREAD_COUNT * BLOCKS_PER_THREAD;
        final int BLOCK_SIZE = 4096;
        final String FILENAME = "concurrent_test.dat";

        configureDb(true);
        final FileMgrBase fileMgr = new FileMgr(testDbDirectory, BLOCK_SIZE);

        // Pre-allocate all blocks to avoid contention in the append method
        for (int i = 0; i < TOTAL_BLOCKS; i++) {
            fileMgr.append(FILENAME);
        }

        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Callable<Boolean>> writeTasks = new ArrayList<>();

        Instant start = Instant.now();

        // Create a write task for each thread
        for (int threadId = 0; threadId < THREAD_COUNT; threadId++) {
            final int startBlock = threadId * BLOCKS_PER_THREAD;
            final int endBlock = startBlock + BLOCKS_PER_THREAD;

            Callable<Boolean> task = () -> {
                PageBase p = new Page(BLOCK_SIZE);
                for (int blockNum = startBlock; blockNum < endBlock; blockNum++) {
                    BlockIdBase blk = new BlockId(FILENAME, blockNum);
                    String data = "Thread" + Thread.currentThread().getId() + "-Block" + blockNum;
                    p.setString(0, data);
                    fileMgr.write(blk, p);
                }
                return true;
            };
            writeTasks.add(task);
        }

        // Execute all write tasks and wait for them to complete
        List<Future<Boolean>> writeFutures = executor.invokeAll(writeTasks);
        writeFutures.forEach(f -> assertDoesNotThrow(() -> f.get())); // Check for exceptions

        Instant endWrite = Instant.now();
        logger.info("Concurrent write phase completed in {} ms", Duration.between(start, endWrite).toMillis());

        // Verification phase: read all blocks back and check data integrity
        PageBase pRead = new Page(BLOCK_SIZE);
        for (int threadId = 0; threadId < THREAD_COUNT; threadId++) {
            final int startBlock = threadId * BLOCKS_PER_THREAD;
            final int endBlock = startBlock + BLOCKS_PER_THREAD;
            for (int blockNum = startBlock; blockNum < endBlock; blockNum++) {
                BlockIdBase blk = new BlockId(FILENAME, blockNum);
                fileMgr.read(blk, pRead);
                String writtenData = pRead.getString(0);
                // We don't know the exact thread ID, but we can verify the block number
                assertTrue(writtenData.endsWith("-Block" + blockNum),
                        "Data corruption detected in block " + blockNum + ". Got: " + writtenData);
            }
        }

        Instant endRead = Instant.now();
        logger.info("Verification read phase completed in {} ms", Duration.between(endWrite, endRead).toMillis());
        executor.shutdown();
    }

    @Test
    void writeToFarBlockExtendsFile() {
        logger.info("Testing if writing to a distant block extends the file correctly...");
        int blockSize = 400;
        String filename = "sparse_file.dat";
        FileMgrBase fileMgr = new FileMgr(testDbDirectory, blockSize);

        // The file does not exist, so its length is 0.
        assertEquals(0, fileMgr.length(filename));

        // Write to block 17. The file manager should implicitly create blocks 0-16.
        BlockIdBase blk = new BlockId(filename, 17);
        PageBase p = new Page(blockSize);
        p.setString(0, "data in a faraway block");
        fileMgr.write(blk, p);

        // The file length should now be 18 (blocks 0 through 17).
        assertEquals(18, fileMgr.length(filename), "File should be extended to 18 blocks");

        // Bonus: Read from one of the implicitly created empty blocks
        PageBase pEmpty = new Page(blockSize);
        fileMgr.read(new BlockId(filename, 10), pEmpty);
        assertEquals(0, pEmpty.getInt(0), "Implicitly created blocks should be zeroed out");
    }

    /**
     * A simple record to hold the expected data written to each block for verification.
     * Using a double as an 8-byte value since long is not supported by the Page API.
     */
    private record BlockPayload(int magicNumber, double timestamp) {}

    @Test
    @DisplayName("Verify FileMgr thread-safety under heavy concurrent read load")
    public void fileMgrHandlesConcurrentReadsWithoutDataCorruption() throws InterruptedException {
        // ... (setup code remains the same)
        final int fileCount = 8;
        final int blocksPerFile = 5;
        final int threadPoolSize = 10;
        final int readsPerThread = 1000;
        final int totalBlocks = fileCount * blocksPerFile;

        FileMgr fm = new FileMgr(testDbDirectory, 4096);
        Map<BlockId, BlockPayload> groundTruth = new ConcurrentHashMap<>();

        // --- Setup Phase ---
        for (int i = 0; i < fileCount; i++) {
            for (int j = 0; j < blocksPerFile; j++) {
                BlockId currentBlock = new BlockId("concurrent_file_" + i, j);
                BlockPayload payload = generateDeterministicPayload(i, j);
                groundTruth.put(currentBlock, payload);
                Page writePage = new Page(4096);
                writePage.setInt(20, payload.magicNumber());
                writePage.setDouble(500, payload.timestamp());
                fm.write(currentBlock, writePage);
            }
        }

        ExecutorService executor = Executors.newFixedThreadPool(threadPoolSize);
        CountDownLatch startSignal = new CountDownLatch(1);
        CountDownLatch doneSignal = new CountDownLatch(threadPoolSize * readsPerThread);
        List<BlockId> blockIds = new ArrayList<>(groundTruth.keySet());

        // --- Start Timing ---
        long startTime = System.nanoTime();

        for (int i = 0; i < threadPoolSize * readsPerThread; i++) {
            executor.submit(() -> {
                try {
                    startSignal.await();
                    BlockId blockToRead = blockIds.get(ThreadLocalRandom.current().nextInt(totalBlocks));
                    BlockPayload expected = groundTruth.get(blockToRead);
                    Page readPage = new Page(4096);
                    fm.read(blockToRead, readPage);
                    assertEquals(expected.magicNumber(), readPage.getInt(20));
                    assertEquals(expected.timestamp(), readPage.getDouble(500));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneSignal.countDown();
                }
            });
        }

        startSignal.countDown();
        boolean completedInTime = doneSignal.await(15, TimeUnit.SECONDS);

        // --- Stop Timing ---
        long endTime = System.nanoTime();
        executor.shutdownNow();

        long durationMs = TimeUnit.NANOSECONDS.toMillis(endTime - startTime);
        System.out.printf("[TIMING] FileMgr concurrent reads (%d reads) took: %,d ms%n", (threadPoolSize * readsPerThread), durationMs);

        assertTrue(completedInTime, "Test timed out. Not all read tasks completed.");
    }

    /**
     * Creates a deterministic, unique payload based on the file and block index.
     * This avoids randomness in the test data itself, making it more repeatable.
     *
     * @param fileIndex The index of the file.
     * @param blockIndex The index of the block within the file.
     * @return A unique BlockPayload for the given coordinates.
     */
    private BlockPayload generateDeterministicPayload(int fileIndex, int blockIndex) {
        int magic = (fileIndex + 1) * 1000 + blockIndex;
        // Using a double to represent a unique 8-byte value.
        double timestamp = System.currentTimeMillis() + magic;
        return new BlockPayload(magic, timestamp);
    }


    // --- Helper Methods ---

    private void configureDb(boolean isNew) {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, String.valueOf(isNew));
        DBConfiguration.INSTANCE.setConfiguration(props);
    }

    private void deleteDirectory(File directory) {
        if (directory.exists()) {
            try {
                Files.walk(directory.toPath())
                        .sorted(Comparator.reverseOrder())
                        .map(Path::toFile)
                        .forEach(File::delete);
            } catch (IOException e) {
                // Not a test failure, just a cleanup issue
                System.err.println("Could not fully clean up test directory: " + directory.getAbsolutePath());
            }
        }
    }
}
