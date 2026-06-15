package edu.yu.dbimpl.tx.concurrency;

import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.tx.TxMgrBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.Map;

/**
 * Per-transaction concurrency manager.
 * Keeps track of which locks the transaction currently holds and
 * interacts with the global lock table.
 */
public class ConcurrencyMgr extends ConcurrencyMgrBase {
    private static final Logger logger = LogManager.getLogger(ConcurrencyMgr.class);

    private final TxMgrBase txMgr;
    private final LockTable lockTable;

    // Track which locks this transaction holds
    private final Map<BlockIdBase, LockType> locks = new HashMap<>();

    private enum LockType {
        SHARED,
        EXCLUSIVE
    }

    /**
     * Create a concurrency manager for a transaction.
     */
    public ConcurrencyMgr(TxMgrBase txMgr) {
        super(txMgr);
        this.txMgr = txMgr;
        this.lockTable = LockTable.getInstance();
        logger.debug("ConcurrencyMgr created");
    }

    /**
     * Obtain an SLock on the block, if necessary.
     * The method will ask the lock table for an SLock if the transaction
     * currently has no locks on that block.
     */
    @Override
    public void sLock(BlockIdBase blk) {
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }

        // Check if we already have a lock on this block
        LockType currentLock = locks.get(blk);

        if (currentLock == null) {
            // We don't have any lock, acquire a shared lock
            long maxWaitTime = txMgr.getMaxWaitTimeInMillis();
            lockTable.sLock(blk, maxWaitTime);
            locks.put(blk, LockType.SHARED);
            logger.debug("Transaction acquired sLock on block {}", blk);
        } else {
            // We already have a lock (either shared or exclusive), no need to acquire
            logger.debug("Transaction already has {} lock on block {}", currentLock, blk);
        }
    }

    /**
     * Obtain an XLock on the block, if necessary.
     * If the transaction does not have an XLock on that block, then the method
     * first gets an SLock on that block (if necessary), and then upgrades it to an XLock.
     */
    @Override
    public void xLock(BlockIdBase blk) {
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }

        LockType currentLock = locks.get(blk);

        if (currentLock == LockType.EXCLUSIVE) {
            // We already have an exclusive lock
            logger.debug("Transaction already has xLock on block {}", blk);
            return;
        }

        long maxWaitTime = txMgr.getMaxWaitTimeInMillis();

        if (currentLock == LockType.SHARED) {
            // Upgrade from shared to exclusive
            // First release the shared lock, then acquire exclusive
            lockTable.unlockS(blk);
            lockTable.xLock(blk, maxWaitTime);
            locks.put(blk, LockType.EXCLUSIVE);
            logger.debug("Transaction upgraded sLock to xLock on block {}", blk);
        } else {
            // No lock yet, acquire exclusive lock
            lockTable.xLock(blk, maxWaitTime);
            locks.put(blk, LockType.EXCLUSIVE);
            logger.debug("Transaction acquired xLock on block {}", blk);
        }
    }

    /**
     * Release all locks held by the concurrency manager's tx by asking the lock
     * table to unlock each one.
     */
    @Override
    public void release() {
        logger.debug("Releasing all locks held by transaction");

        for (Map.Entry<BlockIdBase, LockType> entry : locks.entrySet()) {
            BlockIdBase blk = entry.getKey();
            LockType lockType = entry.getValue();

            if (lockType == LockType.SHARED) {
                lockTable.unlockS(blk);
                logger.debug("Released sLock on block {}", blk);
            } else if (lockType == LockType.EXCLUSIVE) {
                lockTable.unlockX(blk);
                logger.debug("Released xLock on block {}", blk);
            }
        }

        locks.clear();
        logger.debug("All locks released");
    }
}

