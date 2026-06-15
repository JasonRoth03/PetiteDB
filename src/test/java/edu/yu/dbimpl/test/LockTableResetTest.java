package edu.yu.dbimpl.test;

import edu.yu.dbimpl.buffer.BufferMgr;
import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.BlockId;
import edu.yu.dbimpl.file.FileMgr;
import edu.yu.dbimpl.log.LogMgr;
import edu.yu.dbimpl.tx.TxMgr;
import edu.yu.dbimpl.tx.concurrency.LockTable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.Properties;

public class LockTableResetTest {

    @Test
    public void testLockTableResetOnTxMgrCreation() {
        // Set DB_STARTUP to true
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.setConfiguration(props);

        // 1. Acquire a lock in LockTable
        BlockId blk = new BlockId("testfile", 0);
        LockTable.getInstance().xLock(blk, 1000);

        // 2. Create TxMgr (simulating fresh startup)
        File dbDir = new File("temp_LockTableResetTest");
        FileMgr fm = new FileMgr(dbDir, 400);
        LogMgr lm = new LogMgr(fm, "logfile");
        BufferMgr bm = new BufferMgr(fm, lm, 8, 1000);

        // This should reset the lock table if my fix is applied
        TxMgr tm = new TxMgr(fm, lm, bm, 1000);

        // 3. Verify lock is gone
        try {
            // If the lock was cleared, this should succeed immediately.
            // If not, it will timeout after 100ms.
            LockTable.getInstance().xLock(blk, 100);
        } catch (Exception e) {
            Assertions.fail("LockTable was not reset by TxMgr constructor", e);
        } finally {
            LockTable.getInstance().reset();
        }
    }
}

