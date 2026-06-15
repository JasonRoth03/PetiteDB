package edu.yu.dbimpl.buffer;

import edu.yu.dbimpl.file.*;
import edu.yu.dbimpl.log.LogMgrBase;

public class Buffer extends BufferBase{
    private FileMgrBase fileMgr;
    private LogMgrBase logMgr;
    private PageBase encapsulatedPage;
    private BlockIdBase referencedBlock;

    private int txnum = -1;
    private int lsn = -1;

    private int pinCount = 0;

    public Buffer(FileMgrBase fileMgr, LogMgrBase logMgr) {
        super(fileMgr, logMgr);
        this.fileMgr = fileMgr;
        this.logMgr = logMgr;
        this.encapsulatedPage = new Page(fileMgr.blockSize());
        this.referencedBlock = null;
    }

    /**
     * Returns the Page encapsulated by this Buffer instance.
     *
     * @return the encapsulated Page.
     */
    @Override
    public PageBase contents() {
        return encapsulatedPage;
    }

    /**
     * Returns a reference to the disk block allocated to the buffer.
     *
     * @return a reference to a disk block
     *
     * TODO Can this return null if no block has ever been assigned to this page?
     */
    @Override
    public BlockIdBase block() {
        return referencedBlock;
    }

    /**
     * Sets the buffer's "modified" bit.  This method enables performance
     * enhancements since buffers that have not been modified by the client need
     * not be flushed to disk (since the disk block represents the current
     * state).
     *
     * @param txnum identifies the transaction that modified the Buffer.
     * @param lsn   The LSN of the most recent log record, set to a negative number
     *              to indicate that the client didn't generate a log record when modifying
     *              the Buffer.
     * @throws IllegalArgumentException if txnum is negative
     */
    @Override
    public void setModified(int txnum, int lsn) {
        if(txnum < 0){
            throw new IllegalArgumentException("txnum = " + txnum + ", cannot be a negative value");
        }
        this.txnum = txnum;
        this.lsn = lsn;
    }

    /**
     * Return true iff the buffer is currently pinned, defined as "has a pin
     * count that is greater than 0".
     *
     * @return true iff the buffer is pinned.
     */
    @Override
    public boolean isPinned() {
        return pinCount > 0;
    }

    protected void flush() {
        if (txnum >= 0) {
            // FIX: Only flush if the LSN is valid (non-negative)
            if (lsn >= 0) {
                logMgr.flush(lsn);
            }
            fileMgr.write(referencedBlock, encapsulatedPage);
            txnum = -1;
        }
    }

    protected void pin() {
        pinCount++;
    }

    protected void unpin() {
        pinCount--;
    }

    protected void assignToBlock(BlockIdBase b) {
        flush();
        referencedBlock = b;
        fileMgr.read(referencedBlock, encapsulatedPage);
        pinCount = 0;
    }

    protected boolean isModifiedBy(int txnum){
        return this.txnum == txnum;
    }

    // Added to provide useful textual representation when Buffer objects are logged
    @Override
    public String toString() {
        return "Buffer{" +
                "block=" + referencedBlock +
                ", pinCount=" + pinCount +
                ", txnum=" + txnum +
                ", lsn=" + lsn +
                '}';
    }
}
