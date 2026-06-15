package edu.yu.dbimpl.tx.recovery;

import edu.yu.dbimpl.buffer.BufferBase;
import edu.yu.dbimpl.buffer.BufferMgrBase;
import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.file.Page;
import edu.yu.dbimpl.file.PageBase;
import edu.yu.dbimpl.log.LogMgrBase;
import edu.yu.dbimpl.tx.TxBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Iterator;

/**
 * Per-transaction recovery manager.
 * Manages logging and recovery operations for a single transaction.
 */
public class RecoveryMgr extends RecoveryMgrBase {
    private static final Logger logger = LogManager.getLogger(RecoveryMgr.class);

    private final TxBase tx;
    private final LogMgrBase logMgr;
    private final BufferMgrBase bufferMgr;
    private final int txnum;

    // Log record operation codes
    public static final int CHECKPOINT = 0;
    public static final int START = 1;
    public static final int COMMIT = 2;
    public static final int ROLLBACK = 3;
    public static final int SETINT = 4;
    public static final int SETBOOLEAN = 5;
    public static final int SETDOUBLE = 6;
    public static final int SETSTRING = 7;
    public static final int SETBYTES = 8;

    /**
     * Create a recovery manager for the specified transaction.
     */
    public RecoveryMgr(TxBase tx, LogMgrBase logMgr, BufferMgrBase bufferMgr) {
        super(tx, logMgr, bufferMgr);
        this.tx = tx;
        this.logMgr = logMgr;
        this.bufferMgr = bufferMgr;
        this.txnum = tx.txnum();

        // Write a START record
        writeStartRecord();
        logger.debug("RecoveryMgr created for transaction {}", txnum);
    }

    /**
     * Write a commit record to the log and flush it to disk.
     */
    @Override
    public void commit() {
        // Flush all modified buffers for this transaction
        bufferMgr.flushAll(txnum);

        // Write commit record
        int lsn = writeCommitRecord();

        // Flush the log
        logMgr.flush(lsn);

        logger.debug("Transaction {} committed", txnum);
    }

    /**
     * Write a rollback record to the log and flush it to disk.
     */
    @Override
    public void rollback() {
        // Undo all changes made by this transaction
        doRollback();

        // Flush all modified buffers
        bufferMgr.flushAll(txnum);

        // Write rollback record
        int lsn = writeRollbackRecord();

        // Flush the log
        logMgr.flush(lsn);

        logger.debug("Transaction {} rolled back", txnum);
    }

    /**
     * Recover uncompleted transactions from the log and write a checkpoint record.
     */
    @Override
    public void recover() {
        logger.info("Starting recovery process");

        // Flush all modified buffers
        bufferMgr.flushAll(txnum);

        // Rollback all uncommitted transactions
        doRecover();

        // CRITICAL: Flush the undone changes back to disk
        // The doRecover() method modifies buffers in memory, but those changes
        // must be written to disk to actually restore the database state
        bufferMgr.flushAll(txnum);

        // Write checkpoint record
        int lsn = writeCheckpointRecord();

        // Flush the log
        logMgr.flush(lsn);

        logger.info("Recovery process completed");
    }

    /**
     * Write a setInt record to the log and return its lsn.
     */
    @Override
    public int setInt(BufferBase buff, int offset, int newval) {
        // Read the old value
        int oldval = buff.contents().getInt(offset);

        // Create and write the log record
        BlockIdBase blk = buff.block();
        return writeSetIntRecord(blk, offset, oldval);
    }

    /**
     * Write a setBoolean record to the log and return its lsn.
     */
    @Override
    public int setBoolean(BufferBase buff, int offset, boolean newval) {
        // Read the old value
        boolean oldval = buff.contents().getBoolean(offset);

        // Create and write the log record
        BlockIdBase blk = buff.block();
        return writeSetBooleanRecord(blk, offset, oldval);
    }

    /**
     * Write a setDouble record to the log and return its lsn.
     */
    @Override
    public int setDouble(BufferBase buff, int offset, double newval) {
        // Read the old value
        double oldval = buff.contents().getDouble(offset);

        // Create and write the log record
        BlockIdBase blk = buff.block();
        return writeSetDoubleRecord(blk, offset, oldval);
    }

    /**
     * Write a setString record to the log and return its lsn.
     */
    @Override
    public int setString(BufferBase buff, int offset, String newval) {
        // Read the old value
        String oldval = buff.contents().getString(offset);

        // Create and write the log record
        BlockIdBase blk = buff.block();
        return writeSetStringRecord(blk, offset, oldval);
    }

    /**
     * Write a setBytes record to the log and return its lsn.
     */
    @Override
    public int setBytes(BufferBase buff, int offset, byte[] newval) {
        // Read the old value
        byte[] oldval = buff.contents().getBytes(offset);

        // Create and write the log record
        BlockIdBase blk = buff.block();
        return writeSetBytesRecord(blk, offset, oldval);
    }

    // Helper methods to write log records

    private void writeStartRecord() {
        byte[] rec = new byte[Integer.BYTES * 2];
        Page page = new Page(rec);
        page.setInt(0, START);
        page.setInt(Integer.BYTES, txnum);
        logMgr.append(rec);
    }

    private int writeCommitRecord() {
        byte[] rec = new byte[Integer.BYTES * 2];
        Page page = new Page(rec);
        page.setInt(0, COMMIT);
        page.setInt(Integer.BYTES, txnum);
        return logMgr.append(rec);
    }

    private int writeRollbackRecord() {
        byte[] rec = new byte[Integer.BYTES * 2];
        Page page = new Page(rec);
        page.setInt(0, ROLLBACK);
        page.setInt(Integer.BYTES, txnum);
        return logMgr.append(rec);
    }

    private int writeCheckpointRecord() {
        byte[] rec = new byte[Integer.BYTES];
        Page page = new Page(rec);
        page.setInt(0, CHECKPOINT);
        return logMgr.append(rec);
    }

    private int writeSetIntRecord(BlockIdBase blk, int offset, int oldval) {
        int tpos = Integer.BYTES;
        int fpos = tpos + Integer.BYTES;
        int bpos = fpos + PageBase.maxLength(blk.fileName().length());
        int opos = bpos + Integer.BYTES;
        int vpos = opos + Integer.BYTES;
        int reclen = vpos + Integer.BYTES;

        byte[] rec = new byte[reclen];
        Page page = new Page(rec);
        page.setInt(0, SETINT);
        page.setInt(tpos, txnum);
        page.setString(fpos, blk.fileName());
        page.setInt(bpos, blk.number());
        page.setInt(opos, offset);
        page.setInt(vpos, oldval);

        return logMgr.append(rec);
    }

    private int writeSetBooleanRecord(BlockIdBase blk, int offset, boolean oldval) {
        int tpos = Integer.BYTES;
        int fpos = tpos + Integer.BYTES;
        int bpos = fpos + PageBase.maxLength(blk.fileName().length());
        int opos = bpos + Integer.BYTES;
        int vpos = opos + Integer.BYTES;
        int reclen = vpos + 1; // boolean is 1 byte

        byte[] rec = new byte[reclen];
        Page page = new Page(rec);
        page.setInt(0, SETBOOLEAN);
        page.setInt(tpos, txnum);
        page.setString(fpos, blk.fileName());
        page.setInt(bpos, blk.number());
        page.setInt(opos, offset);
        page.setBoolean(vpos, oldval);

        return logMgr.append(rec);
    }

    private int writeSetDoubleRecord(BlockIdBase blk, int offset, double oldval) {
        int tpos = Integer.BYTES;
        int fpos = tpos + Integer.BYTES;
        int bpos = fpos + PageBase.maxLength(blk.fileName().length());
        int opos = bpos + Integer.BYTES;
        int vpos = opos + Integer.BYTES;
        int reclen = vpos + Double.BYTES;

        byte[] rec = new byte[reclen];
        Page page = new Page(rec);
        page.setInt(0, SETDOUBLE);
        page.setInt(tpos, txnum);
        page.setString(fpos, blk.fileName());
        page.setInt(bpos, blk.number());
        page.setInt(opos, offset);
        page.setDouble(vpos, oldval);

        return logMgr.append(rec);
    }

    private int writeSetStringRecord(BlockIdBase blk, int offset, String oldval) {
        int tpos = Integer.BYTES;
        int fpos = tpos + Integer.BYTES;
        int bpos = fpos + PageBase.maxLength(blk.fileName().length());
        int opos = bpos + Integer.BYTES;
        int vpos = opos + Integer.BYTES;
        int reclen = vpos + PageBase.maxLength(oldval.length());

        byte[] rec = new byte[reclen];
        Page page = new Page(rec);
        page.setInt(0, SETSTRING);
        page.setInt(tpos, txnum);
        page.setString(fpos, blk.fileName());
        page.setInt(bpos, blk.number());
        page.setInt(opos, offset);
        page.setString(vpos, oldval);

        return logMgr.append(rec);
    }

    private int writeSetBytesRecord(BlockIdBase blk, int offset, byte[] oldval) {
        int tpos = Integer.BYTES;
        int fpos = tpos + Integer.BYTES;
        int bpos = fpos + PageBase.maxLength(blk.fileName().length());
        int opos = bpos + Integer.BYTES;
        int vpos = opos + Integer.BYTES;
        int reclen = vpos + Integer.BYTES + oldval.length;

        byte[] rec = new byte[reclen];
        Page page = new Page(rec);
        page.setInt(0, SETBYTES);
        page.setInt(tpos, txnum);
        page.setString(fpos, blk.fileName());
        page.setInt(bpos, blk.number());
        page.setInt(opos, offset);
        page.setBytes(vpos, oldval);

        return logMgr.append(rec);
    }

    // Recovery helper methods

    private void doRollback() {
        Iterator<byte[]> iter = logMgr.iterator();
        while (iter.hasNext()) {
            byte[] bytes = iter.next();
            LogRecordImpl rec = LogRecordImpl.createLogRecord(bytes);
            if (rec.txNumber() == txnum) {
                if (rec.op() == START) {
                    return; // Reached the start of this transaction
                }
                rec.undo(bufferMgr, txnum);
            }
        }
    }

    private void doRecover() {
        java.util.Set<Integer> finishedTxs = new java.util.HashSet<>();
        Iterator<byte[]> iter = logMgr.iterator();

        while (iter.hasNext()) {
            byte[] bytes = iter.next();
            LogRecordImpl rec = LogRecordImpl.createLogRecord(bytes);

            if (rec.op() == CHECKPOINT) {
                return; // Reached a checkpoint
            }

            if (rec.op() == COMMIT || rec.op() == ROLLBACK) {
                finishedTxs.add(rec.txNumber());
            } else if (!finishedTxs.contains(rec.txNumber())) {
                // Pass THIS recovery transaction's txnum so buffers are marked
                // with the recovery transaction number, allowing flushAll() to work
                rec.undo(bufferMgr, this.txnum);
            }
        }
    }
}

