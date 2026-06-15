package edu.yu.dbimpl.tx.concurrency;

import edu.yu.dbimpl.file.BlockIdBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Global lock table for managing locks on blocks.
 * Implements FIFO semantics: if an xLock is requested, any subsequent sLocks
 * must wait until the xLock is acquired and released.
 *
 * Thread-safe implementation using fine-grained locking on individual LockInfo objects.
 */
public class LockTable {
    private static final Logger logger = LogManager.getLogger(LockTable.class);

    // Singleton instance
    private static LockTable instance = new LockTable();

    // Maps block to its lock info - ConcurrentHashMap allows concurrent access to different blocks
    private final Map<BlockIdBase, LockInfo> locks = new ConcurrentHashMap<>();

    private LockTable() {
        // Private constructor for singleton
    }

    public static LockTable getInstance() {
        return instance;
    }

    /**
     * Reset all lock state - used for testing
     */
    public void reset() {
        locks.clear();
        logger.debug("All lock state has been reset");
    }

    /**
     * Acquire a shared lock on the block.
     * Will wait if there's an exclusive lock or pending exclusive lock requests.
     */
    public void sLock(BlockIdBase blk, long maxWaitTimeMs) {
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }

        // Get or create LockInfo for this block
        LockInfo lockInfo = locks.computeIfAbsent(blk, k -> new LockInfo());

        // Now synchronize on the specific LockInfo object
        synchronized (lockInfo) {
            long startTime = System.currentTimeMillis();

            try {
                // Wait while there's an exclusive lock or pending exclusive lock requests
                while (lockInfo.hasExclusiveLock() || lockInfo.hasPendingXLocks()) {
                    long elapsed = System.currentTimeMillis() - startTime;
                    long remaining = maxWaitTimeMs - elapsed;

                    if (remaining <= 0) {
                        logger.warn("Timeout waiting for sLock on block {}", blk);
                        throw new LockAbortException("Timeout waiting for sLock on block " + blk);
                    }

                    logger.debug("Waiting for sLock on block {}, remaining time: {}ms", blk, remaining);
                    lockInfo.wait(remaining);
                }

                // Acquire the shared lock
                lockInfo.addSharedLock();
                logger.debug("Acquired sLock on block {}, shared count: {}", blk, lockInfo.sharedLockCount);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LockAbortException("Interrupted while waiting for sLock", e);
            }
        }
    }

    /**
     * Acquire an exclusive lock on the block.
     * Will wait if there are any shared or exclusive locks.
     * Implements FIFO: subsequent lock requests wait for this xLock.
     */
    public void xLock(BlockIdBase blk, long maxWaitTimeMs) {
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }

        // Get or create LockInfo for this block
        LockInfo lockInfo = locks.computeIfAbsent(blk, k -> new LockInfo());

        // Now synchronize on the specific LockInfo object
        synchronized (lockInfo) {
            long startTime = System.currentTimeMillis();

            // Register this as a pending xLock request
            lockInfo.addPendingXLock();

            try {
                // Wait while there are shared locks or another exclusive lock
                while (lockInfo.hasSharedLocks() || lockInfo.hasExclusiveLock()) {
                    long elapsed = System.currentTimeMillis() - startTime;
                    long remaining = maxWaitTimeMs - elapsed;

                    if (remaining <= 0) {
                        lockInfo.removePendingXLock();
                        logger.warn("Timeout waiting for xLock on block {}", blk);
                        throw new LockAbortException("Timeout waiting for xLock on block " + blk);
                    }

                    logger.debug("Waiting for xLock on block {}, remaining time: {}ms", blk, remaining);
                    lockInfo.wait(remaining);
                }

                // Acquire the exclusive lock
                lockInfo.removePendingXLock();
                lockInfo.setExclusiveLock();
                logger.debug("Acquired xLock on block {}", blk);

            } catch (InterruptedException e) {
                lockInfo.removePendingXLock();
                Thread.currentThread().interrupt();
                throw new LockAbortException("Interrupted while waiting for xLock", e);
            }
        }
    }

    /**
     * Release a shared lock on the block.
     */
    public void unlockS(BlockIdBase blk) {
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }

        LockInfo lockInfo = locks.get(blk);
        if (lockInfo == null) {
            logger.warn("Attempted to unlock non-existent sLock on block {}", blk);
            return;
        }

        // Synchronize on the specific LockInfo object
        synchronized (lockInfo) {
            lockInfo.removeSharedLock();
            logger.debug("Released sLock on block {}, remaining shared locks: {}", blk, lockInfo.sharedLockCount);

            // DON'T remove from map - let it be cleaned up later
            // This prevents race condition where threads waiting on this LockInfo
            // would be waiting on an orphaned object

            // Notify waiting threads on this specific lock
            lockInfo.notifyAll();
        }
    }

    /**
     * Release an exclusive lock on the block.
     */
    public void unlockX(BlockIdBase blk) {
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }

        LockInfo lockInfo = locks.get(blk);
        if (lockInfo == null) {
            logger.warn("Attempted to unlock non-existent xLock on block {}", blk);
            return;
        }

        // Synchronize on the specific LockInfo object
        synchronized (lockInfo) {
            lockInfo.clearExclusiveLock();
            logger.debug("Released xLock on block {}", blk);

            // DON'T remove from map - let it be cleaned up later
            // This prevents race condition where threads waiting on this LockInfo
            // would be waiting on an orphaned object

            // Notify waiting threads on this specific lock
            lockInfo.notifyAll();
        }
    }

    /**
     * Information about locks on a single block.
     */
    private static class LockInfo {
        private int sharedLockCount = 0;
        private boolean exclusiveLock = false;
        private int pendingXLockCount = 0;

        void addSharedLock() {
            sharedLockCount++;
        }

        void removeSharedLock() {
            if (sharedLockCount > 0) {
                sharedLockCount--;
            }
        }

        boolean hasSharedLocks() {
            return sharedLockCount > 0;
        }

        void setExclusiveLock() {
            exclusiveLock = true;
        }

        void clearExclusiveLock() {
            exclusiveLock = false;
        }

        boolean hasExclusiveLock() {
            return exclusiveLock;
        }

        void addPendingXLock() {
            pendingXLockCount++;
        }

        void removePendingXLock() {
            if (pendingXLockCount > 0) {
                pendingXLockCount--;
            }
        }

        boolean hasPendingXLocks() {
            return pendingXLockCount > 0;
        }

        boolean hasAnyLocks() {
            return hasSharedLocks() || hasExclusiveLock() || hasPendingXLocks();
        }
    }
}

