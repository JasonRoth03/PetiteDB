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

import java.io.File;
import java.util.Properties;

/** Insert Performance test for the Record module.
 *
 * Tests inserting 100,000 records using a single transaction with TableScan.
 * Configuration:
 * - Block size: 400 bytes
 * - Buffer size: 8 buffers
 * - Transaction timeout: 500 ms
 * - Schema: int, String, boolean, double
 * - Expected time: ~3,500 ms
 *
 * @author Jason Roth
 */
public class RecordInsertPerformanceTest {

    @TempDir
    File tempDir;

    private FileMgr fm;
    private LogMgr lm;
    private BufferMgr bm;
    private TxMgr txMgr;

    private static final int BLOCK_SIZE = 400;
    private static final int BUFFER_SIZE = 8;
    private static final long TIMEOUT_MS = 500;
    private static final int NUM_RECORDS = 100000;
    private static final String TABLE_NAME = "performance_test";

    @BeforeEach
    public void setUp() {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "false");
        DBConfiguration.INSTANCE.setConfiguration(props);

        fm = new FileMgr(tempDir, BLOCK_SIZE);
        lm = new LogMgr(fm, "testlog");
        bm = new BufferMgr(fm, lm, BUFFER_SIZE, 10000);
        txMgr = new TxMgr(fm, lm, bm, TIMEOUT_MS);
    }

    @Test
    public void testInsertPerformance() {
        System.out.println("\n=== Record Insert Performance Test ===");
        System.out.println("Configuration:");
        System.out.println("  Block Size: " + BLOCK_SIZE + " bytes");
        System.out.println("  Buffer Size: " + BUFFER_SIZE + " buffers");
        System.out.println("  Transaction Timeout: " + TIMEOUT_MS + " ms");
        System.out.println("  Number of Records: " + NUM_RECORDS);
        System.out.println("  Expected Time: ~3,500 ms");
        System.out.println();

        // Create schema with int, String, boolean, and double
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        schema.addBooleanField("active");
        schema.addDoubleField("price");

        LayoutBase layout = new Layout(schema);

        System.out.println("Schema:");
        System.out.println("  Fields: id (int), name (String[20]), active (boolean), price (double)");
        System.out.println("  Slot Size: " + layout.slotSize() + " bytes");
        System.out.println();

        long startTime = System.currentTimeMillis();

        // Use a single transaction to insert all records
        TxBase tx = txMgr.newTx();
        int insertedCount = 0;

        try {
            TableScan ts = new TableScan(tx, TABLE_NAME, layout);

            // Insert 100,000 records
            for (int i = 0; i < NUM_RECORDS; i++) {
                ts.insert();
                ts.setInt("id", i);
                ts.setString("name", "Record_" + i);
                ts.setBoolean("active", i % 2 == 0);
                ts.setDouble("price", i * 1.5);
                insertedCount++;

                // Progress indicator every 10,000 records
                if ((i + 1) % 10000 == 0) {
                    long elapsed = System.currentTimeMillis() - startTime;
                    System.out.println("  Inserted " + (i + 1) + " records in " + elapsed + " ms");
                }
            }

            ts.close();
            tx.commit();

        } catch (Exception e) {
            tx.rollback();
            fail("Insert operation failed: " + e.getMessage());
        }

        long endTime = System.currentTimeMillis();
        long totalTime = endTime - startTime;

        // Print results
        System.out.println("\n=== Test Results ===");
        System.out.println("Total Records Inserted: " + insertedCount);
        System.out.println("Total Time: " + totalTime + " ms");
        System.out.println("Average Time per Record: " +
            String.format("%.3f", (totalTime / (double)insertedCount)) + " ms");
        System.out.println("Throughput: " +
            String.format("%.0f", (insertedCount * 1000.0 / totalTime)) + " records/sec");

        // Verify the data
        System.out.println("\n=== Verification ===");
        TxBase verifyTx = txMgr.newTx();
        int verifiedCount = 0;

        try {
            TableScan ts = new TableScan(verifyTx, TABLE_NAME, layout);
            ts.beforeFirst();

            while (ts.next()) {
                verifiedCount++;
            }

            ts.close();
            verifyTx.commit();

        } catch (Exception e) {
            verifyTx.rollback();
            fail("Verification failed: " + e.getMessage());
        }

        System.out.println("Records Verified: " + verifiedCount);
        System.out.println("Verification Status: " +
            (verifiedCount == NUM_RECORDS ? "PASS" : "FAIL"));

        System.out.println("\n=== Performance Summary ===");
        System.out.println("Expected Time: ~3,500 ms");
        System.out.println("Actual Time: " + totalTime + " ms");
        double percentDiff = Math.abs(totalTime - 3500) / 3500.0 * 100;
        System.out.println("Difference: " + String.format("%.1f%%", percentDiff));

        System.out.println("\n=== Test Complete ===\n");

        // Assertions
        assertEquals(NUM_RECORDS, insertedCount, "Should insert all records");
        assertEquals(NUM_RECORDS, verifiedCount, "Should verify all records");
        assertTrue(totalTime > 0, "Test should take measurable time");
        assertTrue(totalTime < 60000, "Test should complete in reasonable time (< 60s)");
    }
}

