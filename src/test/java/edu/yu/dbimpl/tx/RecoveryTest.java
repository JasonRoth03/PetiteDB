package edu.yu.dbimpl.tx;

import edu.yu.dbimpl.buffer.BufferMgr;
import edu.yu.dbimpl.buffer.BufferMgrBase;
import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.BlockId;
import edu.yu.dbimpl.file.FileMgr;
import edu.yu.dbimpl.file.FileMgrBase;
import edu.yu.dbimpl.log.LogMgr;
import edu.yu.dbimpl.log.LogMgrBase;
import edu.yu.dbimpl.tx.concurrency.LockTable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive tests for transaction recovery functionality.
 * Tests commit, rollback, recovery, log records, and checkpoint operations.
 */
class RecoveryTest {
    private static final Logger logger = LogManager.getLogger(RecoveryTest.class);
    private static final AtomicInteger testCounter = new AtomicInteger(0);

    @BeforeEach
    void setUp() {
        logger.info("Setting up recovery test - resetting lock state");
        LockTable.getInstance().reset();
    }

    @AfterEach
    void tearDown() {
        logger.info("Tearing down recovery test - resetting lock state");
        LockTable.getInstance().reset();
    }

    /**
     * Get a unique log file name for this test to avoid interference between tests.
     */
    private String getUniqueLogName() {
        return "testlog_" + testCounter.incrementAndGet();
    }

    /**
     * Test basic commit operation - verify data persists after commit.
     */
    @Test
    void testBasicCommit(@TempDir File tempDir) {
        // Setup
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);

        int blockSize = 400;
        FileMgrBase fm = new FileMgr(tempDir, blockSize);
        LogMgrBase lm = new LogMgr(fm, getUniqueLogName());
        BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

        BlockId blk = new BlockId("testfile", 0);

        // Transaction 1: Write and commit
        TxBase tx1 = txMgr.newTx();
        tx1.pin(blk);
        tx1.setInt(blk, 0, 100, true);
        tx1.setString(blk, 50, "committed", true);
        tx1.commit();

        // Transaction 2: Verify committed data
        TxBase tx2 = txMgr.newTx();
        tx2.pin(blk);
        assertEquals(100, tx2.getInt(blk, 0), "Committed int value should persist");
        assertEquals("committed", tx2.getString(blk, 50), "Committed string value should persist");
        tx2.commit();

        logger.info("testBasicCommit passed");
    }

    /**
     * Test basic rollback operation - verify data is restored to original state.
     */
    @Test
    void testBasicRollback(@TempDir File tempDir) {
        // Setup
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);

        int blockSize = 400;
        FileMgrBase fm = new FileMgr(tempDir, blockSize);
        LogMgrBase lm = new LogMgr(fm, getUniqueLogName());
        BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

        BlockId blk = new BlockId("testfile", 0);

        // Transaction 1: Write initial value and commit
        TxBase tx1 = txMgr.newTx();
        tx1.pin(blk);
        tx1.setInt(blk, 0, 100, true);
        tx1.setBoolean(blk, 100, true, true);
        tx1.setDouble(blk, 150, 3.14, true);
        tx1.commit();

        // Transaction 2: Modify and rollback
        TxBase tx2 = txMgr.newTx();
        tx2.pin(blk);
        tx2.setInt(blk, 0, 999, true);
        tx2.setBoolean(blk, 100, false, true);
        tx2.setDouble(blk, 150, 9.99, true);
        tx2.rollback();

        // Transaction 3: Verify rollback worked
        TxBase tx3 = txMgr.newTx();
        tx3.pin(blk);
        assertEquals(100, tx3.getInt(blk, 0), "Int should be restored after rollback");
        assertTrue(tx3.getBoolean(blk, 100), "Boolean should be restored after rollback");
        assertEquals(3.14, tx3.getDouble(blk, 150), 0.001, "Double should be restored after rollback");
        tx3.commit();

        logger.info("testBasicRollback passed");
    }

    /**
     * Test multiple operations within a single transaction rollback.
     */
    @Test
    void testMultipleOperationsRollback(@TempDir File tempDir) {
        // Setup
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);

        int blockSize = 400;
        FileMgrBase fm = new FileMgr(tempDir, blockSize);
        LogMgrBase lm = new LogMgr(fm, getUniqueLogName());
        BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

        BlockId blk = new BlockId("testfile", 0);

        // Initialize with known values
        TxBase tx1 = txMgr.newTx();
        tx1.pin(blk);
        tx1.setInt(blk, 0, 1, true);
        tx1.setInt(blk, 10, 2, true);
        tx1.setInt(blk, 20, 3, true);
        tx1.setInt(blk, 30, 4, true);
        tx1.setInt(blk, 40, 5, true);
        tx1.commit();

        // Make multiple changes and rollback
        TxBase tx2 = txMgr.newTx();
        tx2.pin(blk);
        tx2.setInt(blk, 0, 10, true);
        tx2.setInt(blk, 10, 20, true);
        tx2.setInt(blk, 20, 30, true);
        tx2.setInt(blk, 30, 40, true);
        tx2.setInt(blk, 40, 50, true);
        tx2.rollback();

        // Verify all values were restored
        TxBase tx3 = txMgr.newTx();
        tx3.pin(blk);
        assertEquals(1, tx3.getInt(blk, 0));
        assertEquals(2, tx3.getInt(blk, 10));
        assertEquals(3, tx3.getInt(blk, 20));
        assertEquals(4, tx3.getInt(blk, 30));
        assertEquals(5, tx3.getInt(blk, 40));
        tx3.commit();

        logger.info("testMultipleOperationsRollback passed");
    }

    /**
     * Test recovery of uncommitted transaction on database restart.
     * This tests that uncommitted transactions are rolled back during recovery.
     */
    @Test
    void testRecoveryRollsBackUncommittedTransaction(@TempDir File tempDir) {
        int blockSize = 400;
        BlockId blk = new BlockId("testfile", 0);
        String logName = getUniqueLogName(); // Same log for both phases

        // Phase 1: Initial database with committed data
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "true");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // Commit initial value
            TxBase tx1 = txMgr.newTx();
            tx1.pin(blk);
            tx1.setInt(blk, 0, 100, true);
            tx1.commit();

            // Start tx2 but DON'T commit (simulates crash)
            TxBase tx2 = txMgr.newTx();
            tx2.pin(blk);
            tx2.setInt(blk, 0, 999, true);
            // DON'T commit - simulate crash

            // Manually flush to ensure log is written
            bm.flushAll(tx2.txnum());

            // CRITICAL: Manually release tx2's locks to simulate that the transaction
            // no longer exists in memory after a crash. In a real crash, all in-memory
            // state including lock tables would be lost, but log records would persist.
            // We need to simulate this by releasing locks while keeping log records.
            if (tx2 instanceof Tx) {
                ((Tx) tx2).releaseLocksOnly();
            }
        }

        // Phase 2: Restart database (recovery should happen)
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false"); // Existing database
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName); // Same log name
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000); // Should trigger recovery

            // Verify uncommitted change was rolled back
            TxBase tx3 = txMgr.newTx();
            tx3.pin(blk);
            assertEquals(100, tx3.getInt(blk, 0),
                "Uncommitted transaction should be rolled back during recovery");
            tx3.commit();
        }

        logger.info("testRecoveryRollsBackUncommittedTransaction passed");
    }

    /**
     * Test recovery with multiple uncommitted transactions.
     */
    @Test
    void testRecoveryMultipleUncommittedTransactions(@TempDir File tempDir) {
        int blockSize = 400;
        BlockId blk1 = new BlockId("testfile", 0);
        BlockId blk2 = new BlockId("testfile", 1);
        String logName = getUniqueLogName();

        // Phase 1: Create transactions, some committed, some not
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "true");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // Tx1: Commit
            TxBase tx1 = txMgr.newTx();
            tx1.pin(blk1);
            tx1.setInt(blk1, 0, 100, true);
            tx1.commit();

            // Tx2: Don't commit (should be rolled back)
            TxBase tx2 = txMgr.newTx();
            tx2.pin(blk1);
            tx2.setInt(blk1, 0, 200, true);
            // NO COMMIT

            // Tx3: Commit
            TxBase tx3 = txMgr.newTx();
            tx3.pin(blk2);
            tx3.setInt(blk2, 0, 300, true);
            tx3.commit();

            // Tx4: Don't commit (should be rolled back)
            TxBase tx4 = txMgr.newTx();
            tx4.pin(blk2);
            tx4.setInt(blk2, 0, 400, true);
            // NO COMMIT

            // Flush everything
            bm.flushAll(tx2.txnum());
            bm.flushAll(tx4.txnum());

            // Release locks to simulate crash
            if (tx2 instanceof Tx) ((Tx) tx2).releaseLocksOnly();
            if (tx4 instanceof Tx) ((Tx) tx4).releaseLocksOnly();
        }

        // Phase 2: Recovery
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // Verify recovery
            TxBase tx = txMgr.newTx();
            tx.pin(blk1);
            tx.pin(blk2);
            assertEquals(100, tx.getInt(blk1, 0), "Blk1 should have committed value");
            assertEquals(300, tx.getInt(blk2, 0), "Blk2 should have committed value");
            tx.commit();
        }

        logger.info("testRecoveryMultipleUncommittedTransactions passed");
    }

    /**
     * Test that recovery stops at checkpoint.
     */
    @Test
    void testRecoveryStopsAtCheckpoint(@TempDir File tempDir) {
        int blockSize = 400;
        BlockId blk = new BlockId("testfile", 0);
        String logName = getUniqueLogName(); // Same log for all phases

        // Phase 1: Create checkpoint scenario
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "true");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // Tx1: Before checkpoint
            TxBase tx1 = txMgr.newTx();
            tx1.pin(blk);
            tx1.setInt(blk, 0, 100, true);
            tx1.commit();

            // Perform recovery which writes checkpoint
            TxBase recoveryTx = txMgr.newTx();
            recoveryTx.recover();

            // Tx2: After checkpoint (uncommitted)
            TxBase tx2 = txMgr.newTx();
            tx2.pin(blk);
            tx2.setInt(blk, 0, 200, true);
            // NO COMMIT

            bm.flushAll(tx2.txnum());

            // Release locks to simulate crash
            if (tx2 instanceof Tx) ((Tx) tx2).releaseLocksOnly();
        }

        // Phase 2: Recovery should only process records after checkpoint
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // Should rollback tx2 (after checkpoint) but not touch tx1
            TxBase tx = txMgr.newTx();
            tx.pin(blk);
            assertEquals(100, tx.getInt(blk, 0), "Should have pre-checkpoint committed value");
            tx.commit();
        }

        logger.info("testRecoveryStopsAtCheckpoint passed");
    }

    /**
     * Test all data types in log records.
     */
    @Test
    void testAllDataTypesInLogRecords(@TempDir File tempDir) {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);

        int blockSize = 400;
        FileMgrBase fm = new FileMgr(tempDir, blockSize);
        LogMgrBase lm = new LogMgr(fm, "testlog");
        BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

        BlockId blk = new BlockId("testfile", 0);

        // Test all data types
        TxBase tx1 = txMgr.newTx();
        tx1.pin(blk);

        // Set initial values
        tx1.setInt(blk, 0, 42, true);
        tx1.setBoolean(blk, 50, true, true);
        tx1.setDouble(blk, 100, 3.14159, true);
        tx1.setString(blk, 150, "hello", true);

        byte[] testBytes = {1, 2, 3, 4, 5};
        tx1.setBytes(blk, 200, testBytes, true);

        tx1.commit();

        // Modify and rollback
        TxBase tx2 = txMgr.newTx();
        tx2.pin(blk);

        tx2.setInt(blk, 0, 999, true);
        tx2.setBoolean(blk, 50, false, true);
        tx2.setDouble(blk, 100, 9.999, true);
        tx2.setString(blk, 150, "goodbye", true);

        byte[] newBytes = {9, 8, 7, 6, 5};
        tx2.setBytes(blk, 200, newBytes, true);

        tx2.rollback();

        // Verify all types were restored
        TxBase tx3 = txMgr.newTx();
        tx3.pin(blk);

        assertEquals(42, tx3.getInt(blk, 0), "Int should be restored");
        assertTrue(tx3.getBoolean(blk, 50), "Boolean should be restored");
        assertEquals(3.14159, tx3.getDouble(blk, 100), 0.00001, "Double should be restored");
        assertEquals("hello", tx3.getString(blk, 150), "String should be restored");

        byte[] restoredBytes = tx3.getBytes(blk, 200);
        assertArrayEquals(testBytes, restoredBytes, "Bytes should be restored");

        tx3.commit();

        logger.info("testAllDataTypesInLogRecords passed");
    }

    /**
     * Test committed transaction survives recovery.
     */
    @Test
    void testCommittedTransactionSurvivesRecovery(@TempDir File tempDir) {
        int blockSize = 400;
        BlockId blk = new BlockId("testfile", 0);
        String logName = getUniqueLogName();

        // Phase 1: Commit data
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "true");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            TxBase tx1 = txMgr.newTx();
            tx1.pin(blk);
            tx1.setInt(blk, 0, 42, true);
            tx1.setString(blk, 50, "persistent", true);
            tx1.commit();
        }

        // Phase 2: Recovery - committed data should survive
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            TxBase tx = txMgr.newTx();
            tx.pin(blk);
            assertEquals(42, tx.getInt(blk, 0), "Committed data should survive recovery");
            assertEquals("persistent", tx.getString(blk, 50), "Committed data should survive recovery");
            tx.commit();
        }

        logger.info("testCommittedTransactionSurvivesRecovery passed");
    }

    /**
     * Test interleaved commits and rollbacks.
     */
    @Test
    void testInterleavedCommitsAndRollbacks(@TempDir File tempDir) {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);

        int blockSize = 400;
        FileMgrBase fm = new FileMgr(tempDir, blockSize);
        LogMgrBase lm = new LogMgr(fm, "testlog");
        BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

        BlockId blk1 = new BlockId("testfile", 0);
        BlockId blk2 = new BlockId("testfile", 1);

        // Tx1: Commit to blk1
        TxBase tx1 = txMgr.newTx();
        tx1.pin(blk1);
        tx1.setInt(blk1, 0, 100, true);
        tx1.commit();

        // Tx2: Rollback on blk1
        TxBase tx2 = txMgr.newTx();
        tx2.pin(blk1);
        tx2.setInt(blk1, 0, 200, true);
        tx2.rollback();

        // Tx3: Commit to blk2
        TxBase tx3 = txMgr.newTx();
        tx3.pin(blk2);
        tx3.setInt(blk2, 0, 300, true);
        tx3.commit();

        // Tx4: Rollback on blk2
        TxBase tx4 = txMgr.newTx();
        tx4.pin(blk2);
        tx4.setInt(blk2, 0, 400, true);
        tx4.rollback();

        // Verify final state
        TxBase verify = txMgr.newTx();
        verify.pin(blk1);
        verify.pin(blk2);
        assertEquals(100, verify.getInt(blk1, 0), "Blk1 should have first committed value");
        assertEquals(300, verify.getInt(blk2, 0), "Blk2 should have third tx committed value");
        verify.commit();

        logger.info("testInterleavedCommitsAndRollbacks passed");
    }

    /**
     * Test recovery with mixed committed and rolled back transactions.
     */
    @Test
    void testRecoveryWithMixedTransactionStates(@TempDir File tempDir) {
        int blockSize = 400;
        BlockId blk1 = new BlockId("testfile", 0);
        BlockId blk2 = new BlockId("testfile", 1);
        BlockId blk3 = new BlockId("testfile", 2);
        String logName = getUniqueLogName();

        // Phase 1: Create mixed state
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "true");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // Initialize all blocks to 0 first
            TxBase initTx = txMgr.newTx();
            initTx.pin(blk1);
            initTx.pin(blk2);
            initTx.pin(blk3);
            initTx.setInt(blk1, 0, 0, true);
            initTx.setInt(blk2, 0, 0, true);
            initTx.setInt(blk3, 0, 0, true);
            initTx.commit();

            // Tx1: Committed
            TxBase tx1 = txMgr.newTx();
            tx1.pin(blk1);
            tx1.setInt(blk1, 0, 100, true);
            tx1.commit();

            // Tx2: Rolled back
            TxBase tx2 = txMgr.newTx();
            tx2.pin(blk2);
            tx2.setInt(blk2, 0, 200, true);
            tx2.rollback();

            // Tx3: Uncommitted (simulates crash)
            TxBase tx3 = txMgr.newTx();
            tx3.pin(blk3);
            tx3.setInt(blk3, 0, 300, true);
            // NO COMMIT or ROLLBACK

            bm.flushAll(tx3.txnum());

            // Release locks to simulate crash
            if (tx3 instanceof Tx) ((Tx) tx3).releaseLocksOnly();
        }

        // Phase 2: Recovery
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            TxBase verify = txMgr.newTx();
            verify.pin(blk1);
            verify.pin(blk2);
            verify.pin(blk3);

            assertEquals(100, verify.getInt(blk1, 0), "Committed tx should persist");
            // blk2 was rolled back, so it should be 0 (initial state)
            assertEquals(0, verify.getInt(blk2, 0), "Rolled back tx should be undone");
            // blk3 was uncommitted, should be rolled back to 0
            assertEquals(0, verify.getInt(blk3, 0), "Uncommitted tx should be rolled back");

            verify.commit();
        }

        logger.info("testRecoveryWithMixedTransactionStates passed");
    }

    /**
     * Test that checkpoint record is written during recovery.
     */
    @Test
    void testCheckpointWrittenDuringRecovery(@TempDir File tempDir) {
        int blockSize = 400;
        BlockId blk = new BlockId("testfile", 0);
        String logName = getUniqueLogName();

        // Phase 1: Setup
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "true");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            TxBase tx1 = txMgr.newTx();
            tx1.pin(blk);
            tx1.setInt(blk, 0, 100, true);
            tx1.commit();
        }

        // Phase 2: First recovery (writes checkpoint)
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);
            // Recovery happens in constructor
        }

        // Phase 3: Second recovery (should stop at checkpoint from phase 2)
        {
            Properties props = new Properties();
            props.setProperty(DBConfiguration.DB_STARTUP, "false");
            DBConfiguration.INSTANCE.get().setConfiguration(props);

            FileMgrBase fm = new FileMgr(tempDir, blockSize);
            LogMgrBase lm = new LogMgr(fm, logName);
            BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
            TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

            // If checkpoint is working, this should complete quickly
            TxBase tx = txMgr.newTx();
            tx.pin(blk);
            assertEquals(100, tx.getInt(blk, 0));
            tx.commit();
        }

        logger.info("testCheckpointWrittenDuringRecovery passed");
    }

    /**
     * Test rollback with modifications to multiple blocks.
     */
    @Test
    void testRollbackMultipleBlocks(@TempDir File tempDir) {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);

        int blockSize = 400;
        FileMgrBase fm = new FileMgr(tempDir, blockSize);
        LogMgrBase lm = new LogMgr(fm, "testlog");
        BufferMgrBase bm = new BufferMgr(fm, lm, 8, 1000);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, 1000);

        BlockId blk1 = new BlockId("testfile", 0);
        BlockId blk2 = new BlockId("testfile", 1);
        BlockId blk3 = new BlockId("testfile", 2);

        // Initialize blocks
        TxBase tx1 = txMgr.newTx();
        tx1.pin(blk1);
        tx1.pin(blk2);
        tx1.pin(blk3);
        tx1.setInt(blk1, 0, 1, true);
        tx1.setInt(blk2, 0, 2, true);
        tx1.setInt(blk3, 0, 3, true);
        tx1.commit();

        // Modify all blocks and rollback
        TxBase tx2 = txMgr.newTx();
        tx2.pin(blk1);
        tx2.pin(blk2);
        tx2.pin(blk3);
        tx2.setInt(blk1, 0, 10, true);
        tx2.setInt(blk2, 0, 20, true);
        tx2.setInt(blk3, 0, 30, true);
        tx2.rollback();

        // Verify all blocks restored
        TxBase tx3 = txMgr.newTx();
        tx3.pin(blk1);
        tx3.pin(blk2);
        tx3.pin(blk3);
        assertEquals(1, tx3.getInt(blk1, 0), "Block 1 should be restored");
        assertEquals(2, tx3.getInt(blk2, 0), "Block 2 should be restored");
        assertEquals(3, tx3.getInt(blk3, 0), "Block 3 should be restored");
        tx3.commit();

        logger.info("testRollbackMultipleBlocks passed");
    }
}

