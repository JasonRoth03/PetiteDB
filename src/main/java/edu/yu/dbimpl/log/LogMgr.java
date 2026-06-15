package edu.yu.dbimpl.log;

import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.*;

import java.util.Iterator;
import java.util.NoSuchElementException;

public class LogMgr extends LogMgrBase{
    private final FileMgrBase fm;
    private final String logfile;
    private PageBase logPage;
    private BlockIdBase currentBlk;
    private int currentPos;
    private int latestLSN = 0;
    private int lastSavedLSN = -1;
    private final Object lock = new Object(); // For thread-safety


    /**
     * Creates the manager for the specified log file.  If the log file does
     * not yet exist, it is created with an empty first block.
     * <p>
     * The log manager MUST access the DBConfiguration singleton to determine if
     * implementation specific actions must be taken to (re)initialize the
     * necessary state.  The client is responsible for creating the file manager
     * before invoking the log manager constructor.  The log manager may
     * therefore rely on the file manager to do "file manager initialization".
     *
     * @param fm
     * @param logfile the name of the log file.
     */
    public LogMgr(FileMgrBase fm, String logfile) {
        super(fm, logfile);
            this.fm = fm;
            this.logfile = logfile;

            boolean isNewDB = DBConfiguration.INSTANCE.isDBStartup();
            int logsize = fm.length(logfile);

            if(isNewDB || logsize == 0){
                // logfile is new, append the first block
                this.currentBlk = appendNewBlock();
            }else {
                // Log file exists, setup from the last block
                this.currentBlk = new BlockId(logfile, logsize - 1);
                this.logPage = new Page(fm.blockSize());
                fm.read(currentBlk, logPage);
                this.currentPos = logPage.getInt(0); //boundary is at the start

                // to fulfill the requirement of initializing LSN, we must count the existing records
                Iterator<byte[]> it = this.iterator(); //this flushes buffer first
                while(it.hasNext()){
                    latestLSN++;
                    it.next();
                }
                lastSavedLSN = latestLSN - 1;
            }
    }

    /**
     * Ensures that the log record corresponding to the specified LSN has been
     * written to disk.  All log records in the same in-memory page as the
     * specified log record will also be written to disk.
     * <p>
     * IMPORTANT: the implementation should use the LSN value to determine
     * whether the specified log record has already been written to disk.  If it
     * HAS been written to disk, the method should be a no-op, potentially
     * improving performance by avoiding unnecessary disk-writes.
     *
     * @param lsn the LSN of a log record
     */
    @Override
    public void flush(int lsn) {
        synchronized (lock) {
            if(lsn >= latestLSN){
                throw new IllegalArgumentException("Cannot flush a future LSN: " + lsn +
                                                    ". The next lsn to be assigned is " + latestLSN + ".");
            }
            //Optimization: only flush if the records isn't already on disk
            if(lsn > lastSavedLSN){
                flushBuffer();
            }
        }
    }

    /**
     * First flushes the log to disk, then return an Iterator over the contents
     * of the persisted log.
     * <p>
     * The iterator iterates over log records in REVERSE order (most recently
     * created to earliest created).  This is the ONLY architected use case for
     * the iterator, and is needed to support transaction recovery.  At this
     * level of the module hierarchy, you do NOT need to understand why such
     * iteration is necessary: focus on providing this function.
     * <p>
     * Design note: given that log iteration is done on startup by the recovery
     * manager as a single-threaded process, or on a per-tx basis for rollback,
     * the iterator need not be thread-safe.  (Note to self: if these assumptions
     * are incorrect, then the iterator must be thread-safe.)
     * <p>
     * When this method returns (i.e., the iterator is instantiated), the
     * iterator is positioned after the LAST log record.  Thus if there is even a
     * single log record: hasNext() will return true, and next() will return that
     * record.  The hasNext() method returns false iff the current log record is
     * the first record in the log file (log iteration proceeds from latest
     * record to earliest record), otherwise returns true.  The next() method
     * returns the "next earliest" log record.  That is, it moves to the "next"
     * log record in the block (moving backwards).  If there are no more log
     * records in the current block, then move to the previous block and return
     * the last log record from that block.  Lather, rinse, and repeat.
     *
     * @return a LogIterator (typed as an Iterator<byte[]>)
     */
    @Override
    public Iterator<byte[]> iterator() {
        synchronized (lock) {
            if (latestLSN - 1 > lastSavedLSN) {
                flushBuffer();
            }
            return new LogIterator(fm, currentBlk);
        }
    }

    /**
     * Appends a log record (as an arbitray byte array), and return the current
     * ("pre-incremented") LSN to the client.  If successful, the LSN is
     * incremented internally.
     * <p>
     * Note: because performance matters, appending a record to the log MUST NOT
     * write to disk UNLESS the current log page/block doesn't have sufficient
     * room for the incoming record.  In THAT case only, the LogRecord MUST write
     * the current log page/block to disk and append the record to a new page.
     * <p>
     * Implication: to guarantee that a log record is immediately written to
     * disk, clients must invoke flush() after the append().
     * <p>
     * Suggested implementation (non-despositive, as long as the other API
     * semantics (including the Iterator) are provided) follows. Log records are
     * written from "right to left" order in a given Page (i.e., at decreasing
     * byte offsets in the main-memory page).  Storing the records backwards
     * makes it easy to read them in reverse order.
     *
     * @param logrec a byte buffer containing the bytes.  The only constraint is
     *               that the array must fits inside a single Page.
     * @return the LSN at the time before it was incremented as a side-effect of
     * this method.
     * @throws IllegalArgumentException if the log record is too large to fit
     *                                  into a single page.  The implementation can include "reasonable" amounts
     *                                  of meta-data when determining that a log record is too big.
     * @see #flush
     */
    @Override
    public int append(byte[] logrec) {
        synchronized (lock) {
            int recSize = logrec.length;
            //space needed is for the record plus an Integer to store its length
            int spaceNeeded = recSize + Integer.BYTES;

            // A log record cannot span multiple blocks, so check against the usable space
            if(spaceNeeded > fm.blockSize() - Integer.BYTES){
                throw new IllegalArgumentException("Log record is too large to fit into a single page");
            }

            // Check if there's enough room in the current page.
            // We reserve Integer.BYTES at the start of the page for the boundary pointer.
            if(currentPos - spaceNeeded < Integer.BYTES){
                flushBuffer(); //not enough space, so write the current page to disk

                this.currentBlk =  appendNewBlock(); // and move to a new block
            }

            currentPos -= spaceNeeded;
            logPage.setBytes(currentPos, logrec); // Writes length + data
            logPage.setInt(0, currentPos); //update the boundary pointer

            int myLSN = latestLSN;
            latestLSN++;
            return myLSN;
        }
    }

    /**
     * Appends a new, empty block to the log file and initializes it.
     * @return The BlockId of the newly appended block.
     */
    private BlockIdBase appendNewBlock() {
        BlockIdBase blk = fm.append(logfile);
        this.logPage = new Page(fm.blockSize());
        this.currentPos = fm.blockSize();
        logPage.setInt(0, this.currentPos); // Initial boundary points to the end
        fm.write(blk, logPage);
        return blk;
    }

    /**
     * Writes the current in-memory log page to its corresponding block on disk.
     */
    private void flushBuffer() {
        fm.write(currentBlk, logPage);
        lastSavedLSN = latestLSN - 1;
    }

    /**
     * An iterator that reads log records from the log file in reverse order
     * (from most recent to oldest). This class is not thread-safe, per the
     * assignment requirements.
     */
    private class LogIterator implements Iterator<byte[]> {
        private final FileMgrBase fm;
        private BlockIdBase currentBlk;
        private final PageBase page;
        private int currentPos;

        public LogIterator(FileMgrBase fm, BlockIdBase startBlk) {
            this.fm = fm;
            this.page = new Page(fm.blockSize());
            moveToBlock(startBlk);
        }

        @Override
        public boolean hasNext() {
            // True if there are more records in the current block,
            // or if there are previous blocks to read.
            return currentPos < fm.blockSize() || currentBlk.number() > 0;
        }

        @Override
        public byte[] next() {
            if (!hasNext()) {
                throw new NoSuchElementException("No more log records");
            }

            // If we've read all records in the current block, move to the previous one
            if (currentPos >= fm.blockSize()) {
                BlockIdBase prevBlk = new BlockId(currentBlk.fileName(), currentBlk.number() - 1);
                moveToBlock(prevBlk);
            }

            byte[] rec = page.getBytes(currentPos);
            // Move position to the start of the next (earlier) record
            currentPos += Integer.BYTES + rec.length;
            return rec;
        }

        /**
         * Helper method to load a specific block into the iterator's page
         * and set the position to the first record (in reverse).
         * @param blk The block to move to.
         */
        private void moveToBlock(BlockIdBase blk) {
            this.currentBlk = blk;
            fm.read(currentBlk, page);
            // The boundary at offset 0 points to the start of the last written record
            this.currentPos = page.getInt(0);
        }
    }

}
