package edu.yu.dbimpl.tx.recovery;

import edu.yu.dbimpl.buffer.BufferBase;
import edu.yu.dbimpl.buffer.BufferMgrBase;
import edu.yu.dbimpl.file.BlockId;
import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.file.Page;
import edu.yu.dbimpl.file.PageBase;

/**
 * Implementation of LogRecord interface.
 * Represents different types of log records.
 */
class LogRecordImpl implements LogRecord {

    private final int op;
    private final int txnum;
    private final BlockIdBase blk;
    private final int offset;

    // Old values for undo
    private final Integer oldIntVal;
    private final Boolean oldBooleanVal;
    private final Double oldDoubleVal;
    private final String oldStringVal;
    private final byte[] oldBytesVal;

    // Private constructor
    private LogRecordImpl(int op, int txnum, BlockIdBase blk, int offset,
                         Integer oldIntVal, Boolean oldBooleanVal, Double oldDoubleVal,
                         String oldStringVal, byte[] oldBytesVal) {
        this.op = op;
        this.txnum = txnum;
        this.blk = blk;
        this.offset = offset;
        this.oldIntVal = oldIntVal;
        this.oldBooleanVal = oldBooleanVal;
        this.oldDoubleVal = oldDoubleVal;
        this.oldStringVal = oldStringVal;
        this.oldBytesVal = oldBytesVal;
    }

    /**
     * Create a LogRecord from raw bytes.
     */
    public static LogRecordImpl createLogRecord(byte[] bytes) {
        Page page = new Page(bytes);
        int op = page.getInt(0);

        switch (op) {
            case RecoveryMgr.CHECKPOINT:
                return new LogRecordImpl(op, -1, null, -1, null, null, null, null, null);

            case RecoveryMgr.START:
            case RecoveryMgr.COMMIT:
            case RecoveryMgr.ROLLBACK:
                int txnum = page.getInt(Integer.BYTES);
                return new LogRecordImpl(op, txnum, null, -1, null, null, null, null, null);

            case RecoveryMgr.SETINT:
                return createSetIntRecord(page);

            case RecoveryMgr.SETBOOLEAN:
                return createSetBooleanRecord(page);

            case RecoveryMgr.SETDOUBLE:
                return createSetDoubleRecord(page);

            case RecoveryMgr.SETSTRING:
                return createSetStringRecord(page);

            case RecoveryMgr.SETBYTES:
                return createSetBytesRecord(page);

            default:
                return null;
        }
    }

    /**
     * Deserialize a SETINT log record from bytes.
     *
     * <p>Byte layout (all offsets in bytes):
     * <ul>
     * <li>tpos (4): Transaction number - right after operation code</li>
     * <li>fpos (8): Filename string (variable length with 4-byte length prefix)</li>
     * <li>bpos: Block number (4 bytes) - positioned at fpos + maxLength(filename)</li>
     * <li>opos: Offset in block (4 bytes) - positioned at bpos + 4</li>
     * <li>vpos: Old integer value (4 bytes) - the value to restore on undo</li>
     * </ul>
     *
     * <p>The spacing accounts for the maximum possible length of variable-length fields
     * to ensure proper alignment and prevent data corruption.
     *
     * @param page The page wrapper around the byte array for convenient reading
     * @return Deserialized SETINT log record with all fields populated
     */
    private static LogRecordImpl createSetIntRecord(Page page) {
        int tpos = Integer.BYTES;
        int txnum = page.getInt(tpos);

        int fpos = tpos + Integer.BYTES;
        String filename = page.getString(fpos);

        int bpos = fpos + PageBase.maxLength(filename.length());
        int blknum = page.getInt(bpos);

        int opos = bpos + Integer.BYTES;
        int offset = page.getInt(opos);

        int vpos = opos + Integer.BYTES;
        int oldval = page.getInt(vpos);

        BlockIdBase blk = new BlockId(filename, blknum);
        return new LogRecordImpl(RecoveryMgr.SETINT, txnum, blk, offset, oldval, null, null, null, null);
    }

    private static LogRecordImpl createSetBooleanRecord(Page page) {
        int tpos = Integer.BYTES;
        int txnum = page.getInt(tpos);

        int fpos = tpos + Integer.BYTES;
        String filename = page.getString(fpos);

        int bpos = fpos + PageBase.maxLength(filename.length());
        int blknum = page.getInt(bpos);

        int opos = bpos + Integer.BYTES;
        int offset = page.getInt(opos);

        int vpos = opos + Integer.BYTES;
        boolean oldval = page.getBoolean(vpos);

        BlockIdBase blk = new BlockId(filename, blknum);
        return new LogRecordImpl(RecoveryMgr.SETBOOLEAN, txnum, blk, offset, null, oldval, null, null, null);
    }

    private static LogRecordImpl createSetDoubleRecord(Page page) {
        int tpos = Integer.BYTES;
        int txnum = page.getInt(tpos);

        int fpos = tpos + Integer.BYTES;
        String filename = page.getString(fpos);

        int bpos = fpos + PageBase.maxLength(filename.length());
        int blknum = page.getInt(bpos);

        int opos = bpos + Integer.BYTES;
        int offset = page.getInt(opos);

        int vpos = opos + Integer.BYTES;
        double oldval = page.getDouble(vpos);

        BlockIdBase blk = new BlockId(filename, blknum);
        return new LogRecordImpl(RecoveryMgr.SETDOUBLE, txnum, blk, offset, null, null, oldval, null, null);
    }

    private static LogRecordImpl createSetStringRecord(Page page) {
        int tpos = Integer.BYTES;
        int txnum = page.getInt(tpos);

        int fpos = tpos + Integer.BYTES;
        String filename = page.getString(fpos);

        int bpos = fpos + PageBase.maxLength(filename.length());
        int blknum = page.getInt(bpos);

        int opos = bpos + Integer.BYTES;
        int offset = page.getInt(opos);

        int vpos = opos + Integer.BYTES;
        String oldval = page.getString(vpos);

        BlockIdBase blk = new BlockId(filename, blknum);
        return new LogRecordImpl(RecoveryMgr.SETSTRING, txnum, blk, offset, null, null, null, oldval, null);
    }

    private static LogRecordImpl createSetBytesRecord(Page page) {
        int tpos = Integer.BYTES;
        int txnum = page.getInt(tpos);

        int fpos = tpos + Integer.BYTES;
        String filename = page.getString(fpos);

        int bpos = fpos + PageBase.maxLength(filename.length());
        int blknum = page.getInt(bpos);

        int opos = bpos + Integer.BYTES;
        int offset = page.getInt(opos);

        int vpos = opos + Integer.BYTES;
        byte[] oldval = page.getBytes(vpos);

        BlockIdBase blk = new BlockId(filename, blknum);
        return new LogRecordImpl(RecoveryMgr.SETBYTES, txnum, blk, offset, null, null, null, null, oldval);
    }

    @Override
    public int op() {
        return op;
    }

    @Override
    public int txNumber() {
        return txnum;
    }

    /**
     * Undo this log record by restoring the old value to the block.
     *
     * <p>This method is called during transaction rollback or system recovery.
     * It reads the old value stored in this log record and writes it back to
     * the same offset in the same block, effectively reversing the original operation.
     *
     * <p><strong>Important:</strong> This method uses BufferMgr directly instead of
     * going through the transaction to avoid state conflicts (e.g., transaction being
     * in ROLLING_BACK state when undo needs to modify data).
     *
     * <p>For CHECKPOINT, START, COMMIT, and ROLLBACK records (where blk==null),
     * there is nothing to undo as they don't modify data blocks.
     *
     * <p>Process:
     * <ol>
     * <li>Pin the block using BufferMgr to ensure it's loaded into the buffer pool</li>
     * <li>Write the old value directly to the buffer's page</li>
     * <li>Mark the buffer as modified</li>
     * <li>Unpin the block (in finally block to ensure cleanup)</li>
     * </ol>
     *
     * @param bufferMgr The buffer manager to use for pinning blocks
     * @param txnum The transaction number performing the undo (for marking buffers)
     */
    @Override
    public void undo(BufferMgrBase bufferMgr, int txnum) {
        if (blk == null) {
            return; // Nothing to undo for CHECKPOINT, START, COMMIT, ROLLBACK
        }

        // Pin the block directly using buffer manager
        BufferBase buff = bufferMgr.pin(blk);

        try {
            // Get the page from the buffer
            PageBase page = buff.contents();

            // Restore the old value directly to the page
            switch (op) {
                case RecoveryMgr.SETINT:
                    page.setInt(offset, oldIntVal);
                    break;

                case RecoveryMgr.SETBOOLEAN:
                    page.setBoolean(offset, oldBooleanVal);
                    break;

                case RecoveryMgr.SETDOUBLE:
                    page.setDouble(offset, oldDoubleVal);
                    break;

                case RecoveryMgr.SETSTRING:
                    page.setString(offset, oldStringVal);
                    break;

                case RecoveryMgr.SETBYTES:
                    page.setBytes(offset, oldBytesVal);
                    break;
            }

            // Mark the buffer as modified by this transaction
            // Use -1 for LSN since we're not logging the undo operation
            buff.setModified(txnum, -1);

        } finally {
            // Unpin the block
            bufferMgr.unpin(buff);
        }
    }

    @Override
    public String toString() {
        switch (op) {
            case RecoveryMgr.CHECKPOINT:
                return "<CHECKPOINT>";
            case RecoveryMgr.START:
                return "<START " + txnum + ">";
            case RecoveryMgr.COMMIT:
                return "<COMMIT " + txnum + ">";
            case RecoveryMgr.ROLLBACK:
                return "<ROLLBACK " + txnum + ">";
            case RecoveryMgr.SETINT:
                return "<SETINT " + txnum + " " + blk + " " + offset + " " + oldIntVal + ">";
            case RecoveryMgr.SETBOOLEAN:
                return "<SETBOOLEAN " + txnum + " " + blk + " " + offset + " " + oldBooleanVal + ">";
            case RecoveryMgr.SETDOUBLE:
                return "<SETDOUBLE " + txnum + " " + blk + " " + offset + " " + oldDoubleVal + ">";
            case RecoveryMgr.SETSTRING:
                return "<SETSTRING " + txnum + " " + blk + " " + offset + " " + oldStringVal + ">";
            case RecoveryMgr.SETBYTES:
                return "<SETBYTES " + txnum + " " + blk + " " + offset + " [" + oldBytesVal.length + " bytes]>";
            default:
                return "<UNKNOWN>";
        }
    }
}

