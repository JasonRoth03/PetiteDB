package edu.yu.dbimpl.tx;

import edu.yu.dbimpl.buffer.BufferMgrBase;
import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.FileMgrBase;
import edu.yu.dbimpl.log.LogMgrBase;
import edu.yu.dbimpl.tx.concurrency.LockTable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Transaction manager - factory for creating transactions.
 * Singleton pattern: the DBMS has exactly one TxMgr instance.
 */
public class TxMgr extends TxMgrBase {
    private static final Logger logger = LogManager.getLogger(TxMgr.class);

    private final FileMgrBase fileMgr;
    private final LogMgrBase logMgr;
    private final BufferMgrBase bufferMgr;
    private final long maxWaitTimeInMillis;

    // Transaction number generator
    private static final AtomicInteger nextTxNum = new AtomicInteger(0);

    /**
     * Creates a TxMgr with the specified max waiting time.
     */
    public TxMgr(FileMgrBase fm, LogMgrBase lm, BufferMgrBase bm, long maxWaitTimeInMillis) {
        super(fm, lm, bm, maxWaitTimeInMillis);

        if (maxWaitTimeInMillis <= 0) {
            throw new IllegalArgumentException("maxWaitTimeInMillis must be greater than 0");
        }

        this.fileMgr = fm;
        this.logMgr = lm;
        this.bufferMgr = bm;
        this.maxWaitTimeInMillis = maxWaitTimeInMillis;

        logger.info("TxMgr created with maxWaitTime: {}ms", maxWaitTimeInMillis);

        // Check if this is a fresh database startup or existing database
        boolean isDBStartup = DBConfiguration.INSTANCE.get().isDBStartup();

        if (!isDBStartup) {
            // This is an existing database - need to perform recovery
            logger.info("Existing database detected (DB_STARTUP=false), initiating recovery process");
            performRecovery();
            logger.info("Recovery process completed successfully");
        } else {
            logger.info("Fresh database startup detected (DB_STARTUP=true), skipping recovery");
            // Reset lock table for fresh startup to clear any stale locks from previous tests
            LockTable.getInstance().reset();
        }
    }

    /**
     * Performs recovery on database startup.
     * Creates a recovery transaction that will roll back all uncommitted transactions
     * from the log and restore the database to a consistent state.
     */
    private void performRecovery() {
        logger.info("Starting system recovery process");

        // Create a special recovery transaction
        // This transaction will scan the log and undo any uncommitted transactions
        Tx recoveryTx = (Tx) newTx();

        logger.info("Created recovery transaction {}", recoveryTx.txnum());
        logger.info("Recovery transaction will scan log and rollback uncommitted transactions");

        try {
            // Call recover() which will:
            // 1. Flush all modified buffers
            // 2. Traverse the log backwards
            // 3. Roll back all uncommitted transactions
            // 4. Write a checkpoint record
            recoveryTx.recover();

            logger.info("Recovery transaction {} completed successfully", recoveryTx.txnum());
            logger.info("Database restored to consistent state");

            // IMPORTANT: Release all locks held by the recovery transaction
            // The recovery transaction may have acquired locks, and we must release
            // them so normal transactions can proceed. We use a package-private method
            // since the transaction is in RECOVERED state and can't commit/rollback.
            logger.info("Releasing locks held by recovery transaction {}", recoveryTx.txnum());
            recoveryTx.releaseLocksOnly();

        } catch (Exception e) {
            logger.error("Recovery process failed for transaction {}", recoveryTx.txnum(), e);
            throw new RuntimeException("System recovery failed", e);
        }
    }

    @Override
    public long getMaxWaitTimeInMillis() {
        return maxWaitTimeInMillis;
    }

    @Override
    public TxBase newTx() {
        int txnum = nextTxNum.getAndIncrement();
        Tx tx = new Tx(fileMgr, logMgr, bufferMgr, txnum, this);
        logger.info("Created new transaction {}", txnum);
        return tx;
    }

    @Override
    public void resetAllLockState() {
        // Reset the global lock table
        LockTable.getInstance().reset();

        // Reset transaction number counter for testing
        nextTxNum.set(0);

        logger.info("All lock state has been reset");
    }
}
