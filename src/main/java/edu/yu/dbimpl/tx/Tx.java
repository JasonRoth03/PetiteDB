package edu.yu.dbimpl.tx;

import edu.yu.dbimpl.buffer.BufferBase;
import edu.yu.dbimpl.buffer.BufferMgrBase;
import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.file.FileMgrBase;
import edu.yu.dbimpl.log.LogMgrBase;
import edu.yu.dbimpl.tx.concurrency.ConcurrencyMgr;
import edu.yu.dbimpl.tx.recovery.RecoveryMgr;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.Map;

/**
 * Transaction implementation.
 * Provides ACID properties through concurrency and recovery management.
 */
public class Tx implements TxBase {
    @Override
    public String toString() {
        return "Tx{" +
                "status=" + status +
                ", txnum=" + txnum +
                '}';
    }

    private static final Logger logger = LogManager.getLogger(Tx.class);

    private final FileMgrBase fileMgr;
    private final LogMgrBase logMgr;
    private final BufferMgrBase bufferMgr;
    private final int txnum;

    private final ConcurrencyMgr concurrencyMgr;
    private final RecoveryMgr recoveryMgr;

    private Status status;
    private final Map<BlockIdBase, PinnedBufferRef> pinnedBuffers;

    /**
     * Create a new transaction.
     */
    public Tx(FileMgrBase fm, LogMgrBase lm, BufferMgrBase bm, int txnum, TxMgrBase txMgr) {
        this.fileMgr = fm;
        this.logMgr = lm;
        this.bufferMgr = bm;
        this.txnum = txnum;
        this.status = Status.ACTIVE;
        this.pinnedBuffers = new HashMap<>();

        // Create per-transaction managers
        this.concurrencyMgr = new ConcurrencyMgr(txMgr);
        this.recoveryMgr = new RecoveryMgr(this, logMgr, bufferMgr);

        logger.info("Transaction {} created", txnum);
    }

    @Override
    public Status getStatus() {
        return status;
    }

    @Override
    public int txnum() {
        return txnum;
    }

    @Override
    public void commit() {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to commit");
        }

        logger.info("Committing transaction {}", txnum);
        status = Status.COMMITTING;

        // Recovery manager handles flushing and logging
        recoveryMgr.commit();

        // Release all locks
        concurrencyMgr.release();

        // Unpin all buffers
        unpinAll();

        status = Status.COMMITTED;
        logger.info("Transaction {} committed successfully", txnum);
    }

    @Override
    public void rollback() {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to rollback");
        }

        logger.info("Rolling back transaction {}", txnum);
        status = Status.ROLLING_BACK;

        // Recovery manager handles undo and logging
        recoveryMgr.rollback();

        // Release all locks
        concurrencyMgr.release();

        // Unpin all buffers
        unpinAll();

        status = Status.ROLLED_BACK;
        logger.info("Transaction {} rolled back successfully", txnum);
    }

    @Override
    public void recover() {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to recover");
        }

        logger.info("Starting recovery for transaction {}", txnum);
        status = Status.RECOVERING;

        // Recovery manager handles recovery process
        recoveryMgr.recover();

        status = Status.RECOVERED;
        logger.info("Transaction {} recovered successfully", txnum);
    }

    /**
     * Release all locks held by this transaction.
     * This is a package-private method used only by TxMgr after recovery completes.
     * Normal transactions should use commit() or rollback() instead.
     */
    void releaseLocksOnly() {
        concurrencyMgr.release();
        logger.debug("Released all locks for transaction {}", txnum);
    }

    @Override
    public void pin(BlockIdBase blk) {
        if (blk == null) {
            throw new IllegalArgumentException("BlockId cannot be null");
        }
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to pin blocks");
        }

        BufferBase buff = bufferMgr.pin(blk);
        PinnedBufferRef ref = pinnedBuffers.get(blk);
        if (ref == null) {
            pinnedBuffers.put(blk, new PinnedBufferRef(buff));
            logger.debug("Transaction {} pinned block {} (refCount=1)", txnum, blk);
        } else {
            ref.refCount++;
            logger.debug("Transaction {} re-pinned block {} (refCount={})", txnum, blk, ref.refCount);
        }
    }

    @Override
    public void unpin(BlockIdBase blk) {
        // Allow to unpin during ACTIVE
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE");
        }

        PinnedBufferRef ref = pinnedBuffers.get(blk);
        if (ref == null) {
            logger.debug("Transaction {} ignoring unpin for non-pinned block {}", txnum, blk);
            return; // Idempotent: ignore redundant unpin
        }

        bufferMgr.unpin(ref.buffer);
        ref.refCount--;
        if (ref.refCount == 0) {
            pinnedBuffers.remove(blk);
            logger.debug("Transaction {} unpinned block {} (released)", txnum, blk);
        } else {
            logger.debug("Transaction {} unpinned block {} (refCount={})", txnum, blk, ref.refCount);
        }
    }

    @Override
    public int getInt(BlockIdBase blk, int offset) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to get value");
        }

        BufferBase buff = getBuffer(blk); // Throws ISE if not pinned

        // Acquire shared lock
        concurrencyMgr.sLock(blk);

        return buff.contents().getInt(offset);
    }

    @Override
    public boolean getBoolean(BlockIdBase blk, int offset) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to get value");
        }

        BufferBase buff = getBuffer(blk); // Throws ISE if not pinned

        // Acquire shared lock
        concurrencyMgr.sLock(blk);

        return buff.contents().getBoolean(offset);
    }

    @Override
    public double getDouble(BlockIdBase blk, int offset) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to get value");
        }

        BufferBase buff = getBuffer(blk); // Throws ISE if not pinned

        // Acquire shared lock
        concurrencyMgr.sLock(blk);

        return buff.contents().getDouble(offset);
    }

    @Override
    public String getString(BlockIdBase blk, int offset) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to get value");
        }

        BufferBase buff = getBuffer(blk); // Throws ISE if not pinned

        // Acquire shared lock
        concurrencyMgr.sLock(blk);

        return buff.contents().getString(offset);
    }

    @Override
    public byte[] getBytes(BlockIdBase blk, int offset) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to get value");
        }

        BufferBase buff = getBuffer(blk); // Throws ISE if not pinned

        // Acquire shared lock
        concurrencyMgr.sLock(blk);

        return buff.contents().getBytes(offset);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void setInt(BlockIdBase blk, int offset, int val, boolean okToLog) {
        // Allow set during ACTIVE
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE");
        }

        BufferBase buff = getBuffer(blk);

        // Acquire exclusive lock
        concurrencyMgr.xLock(blk);

        int lsn = -1;
        if (okToLog) {
            lsn = recoveryMgr.setInt(buff, offset, val);
        }

        // Set the value in the buffer
        buff.contents().setInt(offset, val);

        // Mark buffer as modified
        buff.setModified(txnum, lsn);
    }

    @Override
    public void setBoolean(BlockIdBase blk, int offset, boolean val, boolean okToLog) {
        // Allow set during ACTIVE
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE");
        }

        BufferBase buff = getBuffer(blk);

        // Acquire exclusive lock
        concurrencyMgr.xLock(blk);

        int lsn = -1;
        if (okToLog) {
            lsn = recoveryMgr.setBoolean(buff, offset, val);
        }

        // Set the value in the buffer
        buff.contents().setBoolean(offset, val);

        // Mark buffer as modified
        buff.setModified(txnum, lsn);
    }

    @Override
    public void setDouble(BlockIdBase blk, int offset, double val, boolean okToLog) {
        // Allow set during ACTIVE
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE");
        }

        BufferBase buff = getBuffer(blk);

        // Acquire exclusive lock
        concurrencyMgr.xLock(blk);

        int lsn = -1;
        if (okToLog) {
            lsn = recoveryMgr.setDouble(buff, offset, val);
        }

        // Set the value in the buffer
        buff.contents().setDouble(offset, val);

        // Mark buffer as modified
        buff.setModified(txnum, lsn);
    }

    @Override
    public void setString(BlockIdBase blk, int offset, String val, boolean okToLog) {
        // Allow set during ACTIVE
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE");
        }

        BufferBase buff = getBuffer(blk);

        // Acquire exclusive lock
        concurrencyMgr.xLock(blk);

        int lsn = -1;
        if (okToLog) {
            lsn = recoveryMgr.setString(buff, offset, val);
        }

        // Set the value in the buffer
        buff.contents().setString(offset, val);

        // Mark buffer as modified
        buff.setModified(txnum, lsn);
    }

    @Override
    public void setBytes(BlockIdBase blk, int offset, byte[] val, boolean okToLog) {
        // Allow set during ACTIVE
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE");
        }

        BufferBase buff = getBuffer(blk);

        // Acquire exclusive lock
        concurrencyMgr.xLock(blk);

        int lsn = -1;
        if (okToLog) {
            lsn = recoveryMgr.setBytes(buff, offset, val);
        }

        // Set the value in the buffer
        buff.contents().setBytes(offset, val);

        // Mark buffer as modified
        buff.setModified(txnum, lsn);
    }

    @Override
    public synchronized int size(String filename) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to get file size");
        }

        // Delegate to file manager
        return fileMgr.length(filename);
    }

    @Override
    public synchronized BlockIdBase append(String filename) {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to append block");
        }

        // Delegate to file manager
        return fileMgr.append(filename);
    }

    @Override
    public int blockSize() {
        return fileMgr.blockSize();
    }

    @Override
    public int availableBuffs() {
        if (status != Status.ACTIVE) {
            throw new IllegalStateException("Transaction must be ACTIVE to check available buffers");
        }

        return bufferMgr.available();
    }

    // Helper methods

    /**
     * Get the buffer pinned to the specified block by this transaction.
     * Throws an IllegalStateException if the block is not pinned by this transaction.
     * @param blk
     * @return The pinned buffer.
     */
    private BufferBase getBuffer(BlockIdBase blk) {
        PinnedBufferRef ref = pinnedBuffers.get(blk);
        BufferBase buff = ref == null ? null : ref.buffer;
        if (buff == null) {
            throw new IllegalStateException("Block " + blk + " is not currently pinned by this transaction");
        }
        return buff;
    }

    private void unpinAll() {
        for (PinnedBufferRef ref : pinnedBuffers.values()) {
            for (int i = 0; i < ref.refCount; i++) {
                bufferMgr.unpin(ref.buffer);
            }
        }
        pinnedBuffers.clear();
        logger.debug("Transaction {} unpinned all buffers", txnum);
    }

    private static final class PinnedBufferRef {
        final BufferBase buffer;
        int refCount;

        PinnedBufferRef(BufferBase buffer) {
            this.buffer = buffer;
            this.refCount = 1;
        }
    }
}
