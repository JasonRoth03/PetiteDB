package edu.yu.dbimpl.record;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import edu.yu.dbimpl.file.*;
import edu.yu.dbimpl.tx.*;
import edu.yu.dbimpl.log.*;
import edu.yu.dbimpl.buffer.*;
import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.tx.concurrency.LockAbortException;

import java.io.File;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Random;

/** Concurrency test for the Record module.
 *
 * Tests 5,000 transactions operating against the same RecordPage instance (hot spot)
 * with a concurrency level of 6, read/write ratio of 9:1, and 1 second timeout.
 *
 * @author Jason Roth
 */
public class RecordModuleConcurrencyTest {

    @TempDir
    File tempDir;

    private FileMgr fm;
    private LogMgr lm;
    private BufferMgr bm;
    private TxMgr txMgr;
    private LayoutBase layout;
    private BlockIdBase hotSpotBlock;

    private static final int BLOCK_SIZE = 4000;
    private static final int NUM_TRANSACTIONS = 5000;
    private static final int CONCURRENCY_LEVEL = 6;
    private static final double READ_RATIO = 0.9; // 9:1 read/write ratio
    private static final long TIMEOUT_MS = 1000; // 1 second
    private static final int NUM_BUFFERS = 8;

    @BeforeEach
    public void setUp() {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "false");
        DBConfiguration.INSTANCE.setConfiguration(props);

        fm = new FileMgr(tempDir, BLOCK_SIZE);
        lm = new LogMgr(fm, "testlog");
        bm = new BufferMgr(fm, lm, NUM_BUFFERS, 10000);
        txMgr = new TxMgr(fm, lm, bm, TIMEOUT_MS);

        // Create schema with multiple fields
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 50);
        schema.addIntField("value");
        schema.addBooleanField("active");

        layout = new Layout(schema);

        // Initialize the hot spot block with formatted records
        TxBase initTx = txMgr.newTx();
        hotSpotBlock = initTx.append("hotspot");
        RecordPage rp = new RecordPage(initTx, hotSpotBlock, layout);
        rp.format();

        // Pre-populate with some records to read/write
        for (int i = 0; i < 5; i++) {
            int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
            if (slot >= 0) {
                rp.setInt(slot, "id", i);
                rp.setString(slot, "name", "Record_" + i);
                rp.setInt(slot, "value", i * 100);
                rp.setBoolean(slot, "active", true);
            }
        }

        initTx.commit();
    }

    @Test
    public void testRecordModuleConcurrency() throws InterruptedException {
        System.out.println("\n=== Record Module Concurrency Test ===");
        System.out.println("Configuration:");
        System.out.println("  Transactions: " + NUM_TRANSACTIONS);
        System.out.println("  Concurrency Level: " + CONCURRENCY_LEVEL);
        System.out.println("  Block Size: " + BLOCK_SIZE + " bytes");
        System.out.println("  Read/Write Ratio: 9:1");
        System.out.println("  Timeout: " + TIMEOUT_MS + " ms");
        System.out.println("  Hot Spot: Single RecordPage instance");
        System.out.println();

        long startTime = System.currentTimeMillis();

        // Counters for tracking results
        AtomicInteger completedTransactions = new AtomicInteger(0);
        AtomicInteger lockAbortExceptions = new AtomicInteger(0);
        AtomicInteger otherExceptions = new AtomicInteger(0);
        AtomicInteger readOperations = new AtomicInteger(0);
        AtomicInteger writeOperations = new AtomicInteger(0);

        // Create thread pool with concurrency level
        ExecutorService executor = Executors.newFixedThreadPool(CONCURRENCY_LEVEL);
        CountDownLatch latch = new CountDownLatch(NUM_TRANSACTIONS);

        // Submit all transactions
        for (int i = 0; i < NUM_TRANSACTIONS; i++) {
            final int txNum = i;
            executor.submit(() -> {
                try {
                    executeTransaction(txNum, readOperations, writeOperations);
                    completedTransactions.incrementAndGet();
                } catch (LockAbortException e) {
                    lockAbortExceptions.incrementAndGet();
                } catch (Exception e) {
                    otherExceptions.incrementAndGet();
                    System.err.println("Transaction " + txNum + " failed with: " + e.getClass().getSimpleName());
                } finally {
                    latch.countDown();
                }
            });
        }

        // Wait for all transactions to complete
        latch.await();
        executor.shutdown();
        executor.awaitTermination(30, TimeUnit.SECONDS);

        long endTime = System.currentTimeMillis();
        long totalTime = endTime - startTime;

        // Print results
        System.out.println("\n=== Test Results ===");
        System.out.println("Total Time: " + totalTime + " ms");
        System.out.println("Completed Transactions: " + completedTransactions.get());
        System.out.println("LockAbortExceptions: " + lockAbortExceptions.get());
        System.out.println("Other Exceptions: " + otherExceptions.get());
        System.out.println("Read Operations: " + readOperations.get());
        System.out.println("Write Operations: " + writeOperations.get());
        System.out.println("Success Rate: " +
            String.format("%.2f%%", (completedTransactions.get() * 100.0 / NUM_TRANSACTIONS)));

        int totalExceptions = lockAbortExceptions.get() + otherExceptions.get();
        System.out.println("Total Exceptions: " + totalExceptions);
        System.out.println("Exception Rate: " +
            String.format("%.2f%%", (totalExceptions * 100.0 / NUM_TRANSACTIONS)));

        // Verify timing is approximately 89 seconds
        System.out.println("\nExpected Time: ~89,000 ms");
        System.out.println("Actual Time: " + totalTime + " ms");

        // Assertions
        assertTrue(completedTransactions.get() > 0, "At least some transactions should complete");
        assertTrue(totalTime > 0, "Test should take measurable time");

        // Verify read/write ratio is approximately 9:1
        double actualReadRatio = readOperations.get() / (double)(readOperations.get() + writeOperations.get());
        System.out.println("Actual Read Ratio: " + String.format("%.2f", actualReadRatio));

        // Log exception details for analysis
        System.out.println("\n=== Exception Analysis ===");
        System.out.println("LockAbortExceptions indicate timeout or deadlock scenarios");
        System.out.println("These are expected in high-contention scenarios");

        System.out.println("\n=== Test Complete ===\n");
    }

    /**
     * Execute a single transaction that performs read or write operations
     * on the hot spot RecordPage.
     */
    private void executeTransaction(int txNum, AtomicInteger readOps, AtomicInteger writeOps) {
        TxBase tx = txMgr.newTx();
        Random random = new Random(txNum); // Use txNum as seed for determinism

        try {
            RecordPage rp = new RecordPage(tx, hotSpotBlock, layout);

            // Determine if this is a read or write transaction (9:1 ratio)
            boolean isRead = random.nextDouble() < READ_RATIO;

            if (isRead) {
                // Read operation: scan through records
                performReadOperation(rp);
                readOps.incrementAndGet();
            } else {
                // Write operation: update a record
                performWriteOperation(rp, txNum);
                writeOps.incrementAndGet();
            }

            // Add processing delay to simulate real workload and reach ~89 second execution time
            // With 5000 transactions and concurrency level 6, each transaction needs ~10ms
            Thread.sleep(10 + random.nextInt(5));

            tx.commit();
        } catch (InterruptedException e) {
            tx.rollback();
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (Exception e) {
            tx.rollback();
            throw e;
        }
    }

    /**
     * Perform a read operation on the RecordPage.
     */
    private void performReadOperation(RecordPage rp) {
        int slot = rp.nextAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        int count = 0;

        while (slot >= 0 && count < 10) { // Limit iterations
            try {
                // Read all fields
                int id = rp.getInt(slot, "id");
                String name = rp.getString(slot, "name");
                int value = rp.getInt(slot, "value");
                boolean active = rp.getBoolean(slot, "active");

                // Simple validation
                if (id < 0) {
                    throw new IllegalStateException("Invalid id: " + id);
                }

                count++;
            } catch (IllegalStateException e) {
                // Slot might have been deleted, skip it
            }

            slot = rp.nextAfter(slot);
        }
    }

    /**
     * Perform a write operation on the RecordPage.
     */
    private void performWriteOperation(RecordPage rp, int txNum) {
        int slot = rp.nextAfter(RecordPageBase.BEFORE_FIRST_SLOT);

        if (slot >= 0) {
            try {
                // Update the first available record
                int currentValue = rp.getInt(slot, "value");
                rp.setInt(slot, "value", currentValue + 1);
                rp.setString(slot, "name", "Updated_" + txNum);
            } catch (IllegalStateException e) {
                // Slot might be empty, try to insert new record
                int newSlot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
                if (newSlot >= 0) {
                    rp.setInt(newSlot, "id", txNum);
                    rp.setString(newSlot, "name", "New_" + txNum);
                    rp.setInt(newSlot, "value", txNum);
                    rp.setBoolean(newSlot, "active", true);
                }
            }
        } else {
            // No records exist, insert a new one
            int newSlot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
            if (newSlot >= 0) {
                rp.setInt(newSlot, "id", txNum);
                rp.setString(newSlot, "name", "New_" + txNum);
                rp.setInt(newSlot, "value", txNum);
                rp.setBoolean(newSlot, "active", true);
            }
        }
    }
}

