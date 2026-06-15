package edu.yu.dbimpl.buffer;

import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.file.FileMgrBase;
import edu.yu.dbimpl.log.LogMgrBase;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.Map;

public class BufferMgr extends BufferMgrBase {
    private static final Logger logger = LogManager.getLogger(BufferMgr.class);
    private FileMgrBase fileMgr;
    private LogMgrBase logMgr;
    private int nBuffers;
    private int maxWaitTime;
    private EvictionPolicy policy;
    private int numAvailable;
    private final Map<BlockIdBase, Buffer> bufferPoolMap;
    private int nextBufferToReplace = 0; // "Clock hand" for the CLOCK policy

    private Buffer[] bufferPool;

    /**
     * Creates a buffer manager having the specified number of buffer slots, and
     * specify the EvictionPolicy that must be used.
     * <p>
     * Be sure to also see the Javadoc on the default eviction policy
     * constructor.
     *
     * @param fileMgr     file manager singleton
     * @param logMgr      log manager singleton
     * @param nBuffers    number of buffers to allocate in main-memory
     * @param maxWaitTime maximum number of milliseconds to wait before throwing
     *                    a BufferAbortException to a client invoking pin().  Must be greater than 0.
     * @param policy      the eviction policy to be used
     * @see #pin
     * @see EvictionPolicy
     */
    public BufferMgr(FileMgrBase fileMgr, LogMgrBase logMgr, int nBuffers, int maxWaitTime, EvictionPolicy policy) {
        super(fileMgr, logMgr, nBuffers, maxWaitTime, policy);
        if(maxWaitTime <= 0){
            throw new IllegalArgumentException("maxWaitTime must be greater than 0");
        }
        if(nBuffers <= 0){
            throw new IllegalArgumentException("nBuffers must be greater than 0");
        }
        this.fileMgr = fileMgr;
        this.logMgr = logMgr;
        this.nBuffers = nBuffers;
        this.maxWaitTime = maxWaitTime;
        this.policy = policy;
        bufferPool = new Buffer[nBuffers];
        numAvailable = nBuffers;
        bufferPoolMap = new HashMap<>(nBuffers);
        for (int i = 0; i < nBuffers; i++) {
            bufferPool[i] = new Buffer(fileMgr, logMgr);
        }
        logger.info("Buffer manager created with {} buffers, policy {}, maxWaitTime {}", nBuffers, policy, maxWaitTime);
    }

    /**
     * Creates a buffer manager having the specified number of buffer slots, and
     * use the EvictionPolicy.NAIVE.
     * <p>
     * The buffer manager MUST access the DBConfiguration singleton to determine
     * if implementation specific actions must be taken to (re)initialize the
     * necessary state.  The client is responsible for creating the file and log
     * managers before invoking the buffer manager constructor.  The buffer
     * manager may therefore assume that these module managers have been
     * correctly initially when this constructor is invoked.
     *
     * @param fileMgr     file manager singleton
     * @param logMgr      log manager singleton
     * @param nBuffers    number of buffers to allocate in main-memory
     * @param maxWaitTime maximum number of milliseconds to wait before throwing
     *                    a BufferAbortException to a client invoking pin().  Must be greater than 0.
     * @see #pin
     */
    public BufferMgr(FileMgrBase fileMgr, LogMgrBase logMgr, int nBuffers, int maxWaitTime) {
        this(fileMgr, logMgr, nBuffers, maxWaitTime, EvictionPolicy.NAIVE);
    }

    /**
     * Returns the number of available (i.e. unpinned) buffers.
     *
     * @return the number of available buffers
     */
    @Override
    public synchronized int available() {
        return numAvailable;
    }

    /**
     * Flushes all modified ("dirty") buffers modified by the specified
     * transaction.  Any association between the transaction and its buffers is
     * removed.
     *
     * @param txnum the transaction's id number
     * @throws IllegalArgumentException if txnum is negative
     * @see BufferBase#setModified
     */
    @Override
    public synchronized void flushAll(int txnum) {
        if (txnum < 0) {
            throw new IllegalArgumentException("Transaction number cannot be negative.");
        }
        logger.debug("Flushing all buffers for transaction {}", txnum);
        for (Buffer buff : bufferPool) {
            if (buff.isModifiedBy(txnum)) {
                buff.flush();
            }
        }
    }

    /**
     * Unpins the specified data buffer. If its pin count goes to zero, must
     * inform all clients currently blocked invoking pin() that a buffer instance
     * is now available.
     *
     * @param buffer the buffer to be unpinned
     * @throws IllegalArgumentException if buffer is null.
     * @throws IllegalArgumentException if buffer isn't currently pinned
     * @see #pin
     */
    @Override
    public synchronized void unpin(BufferBase buffer) {
        if (buffer == null) {
            throw new IllegalArgumentException("Buffer cannot be null.");
        }
        if(!buffer.isPinned()){
            throw new IllegalArgumentException("Buffer is not currently pinned.");
        }
        logger.debug("Unpinning buffer {}", buffer);
        Buffer buff = (Buffer) buffer;
        buff.unpin();
        if (!buff.isPinned()) {
            numAvailable++;
            logger.debug("Buffer {} is now available. Notifying waiters.", buffer);
            notifyAll();
        }
    }

    /**
     * Pins a buffer to the specified block, writing the current contents to
     * disk if modified by the previous client and a new disk block is being read
     * from disk.  If no buffers are currently available, the client will block,
     * waiting for a buffer instance to become available.  If no buffer becomes
     * available within the time specified by the "maxWaitTime" value supplied to
     * the constructor, throws a {@link BufferAbortException}.
     *
     * @param blk a reference to a disk block
     * @return the buffer pinned to that block
     * @throws IllegalArgumentException if BlockId is null.
     * @throws BufferAbortException     if the client times out waiting for a buffer
     *                                  to become available.
     */
    @Override
    public synchronized BufferBase pin(BlockIdBase blk) {
        if (blk == null) {
            throw new IllegalArgumentException("BlockId cannot be null.");
        }
        try {
            long timestamp = System.currentTimeMillis();
            Buffer buff = tryToPin(blk);
            while (buff == null && !waitingTooLong(timestamp)) {
                logger.debug("Waiting for a buffer for block {}", blk);
                wait(maxWaitTime);
                buff = tryToPin(blk);
            }
            if (buff == null) {
                logger.warn("Timeout waiting for a buffer for block {}", blk);
                throw new BufferAbortException("Timeout waiting for a buffer");
            }
            logger.debug("Pinned block {} to buffer {}", blk, buff);
            return buff;
        } catch (InterruptedException e) {
            logger.warn("Interrupted while waiting for a buffer for block {}", blk, e);
            throw new BufferAbortException("Interrupted while waiting for a buffer");
        }
    }

    /**
     * Returns the EvictionPolicy used by the buffer manager.
     */
    @Override
    public EvictionPolicy getEvictionPolicy() {
        return policy;
    }

    private boolean waitingTooLong(long starttime) {
        return System.currentTimeMillis() - starttime > maxWaitTime;
    }

    private Buffer tryToPin(BlockIdBase blk) {
        Buffer buff = findExistingBuffer(blk);
        if (buff == null) {
            logger.debug("Block {} not in buffer pool, choosing a replacement.", blk);
            buff = chooseUnpinnedBuffer();
            if (buff == null) {
                logger.debug("No available buffers to pin block {}", blk);
                return null;
            }
            logger.debug("Assigning block {} to new buffer {}", blk, buff);
            buff.assignToBlock(blk);
            bufferPoolMap.put(blk, buff);
        } else {
            logger.debug("Found existing buffer for block {}: {}", blk, buff);
        }
        if (!buff.isPinned()) {
            numAvailable--;
        }
        buff.pin();
        return buff;
    }

    private Buffer findExistingBuffer(BlockIdBase blk) {
        return bufferPoolMap.get(blk);
    }

    private Buffer chooseUnpinnedBuffer() {
        Buffer buff;
        if (getEvictionPolicy() == EvictionPolicy.CLOCK) {
            buff = chooseUnpinnedClock();
        }else{
            buff = chooseUnpinnedNaive();
        }
        if(buff != null && buff.block() != null){
            logger.debug("Evicting block {} from buffer {}", buff.block(), buff);
            bufferPoolMap.remove(buff.block());
        }
        return buff;
    }

    private Buffer chooseUnpinnedNaive() {
        for (Buffer buff : bufferPool) {
            if (!buff.isPinned()) {
                return buff;
            }
        }
        return null;
    }

    private Buffer chooseUnpinnedClock() {
        // Search starting from the "clock hand" position
        for (int i = 0; i < bufferPool.length; i++) {
            int index = (nextBufferToReplace + i) % bufferPool.length;
            Buffer buff = bufferPool[index];
            if (!buff.isPinned()) {
                // Found a buffer, advance the clock hand for the next search
                nextBufferToReplace = (index + 1) % bufferPool.length;
                return buff;
            }
        }
        return null; // No unpinned buffers available
    }
}
