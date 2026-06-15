package edu.yu.dbimpl.file;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Objects;

public class BlockId extends BlockIdBase {
    /**
     * Constructor
     *
     * @param filename
     * @param blknum   must be a non-negative integer
     * @throws IllegalArgumentException as appropriate
     */
    private static final Logger logger = LogManager.getLogger(BlockId.class);
    private final String filename;
    private final int blknum;

    public BlockId(String filename, int blknum) {
        super(filename, blknum);
        if(blknum < 0){
            throw new IllegalArgumentException("blknum should be greater than 0");
        }
        if(filename == null || filename.isEmpty()){
            throw new IllegalArgumentException("filename should not be empty or null");
        }
        if(filename.trim().length() <= 0){
            throw new IllegalArgumentException("filename should have a trimmed length greater than 0");
        }
        this.filename = filename;
        this.blknum = blknum;
        logger.trace("BlockId created: [file {}, block {}]", filename, blknum);
    }

    @Override
    public String fileName() {
        return filename;
    }

    @Override
    public int number() {
        return blknum;
    }

    //TODO make sure equals implementation is correct, since BufferMgr needs to check
    //  Equality to make see if it needs to pin a new buffer or not
    @Override
    public boolean equals(Object o) {
        if (!(o instanceof BlockId blockId)) return false;
        return blknum == blockId.blknum && Objects.equals(filename, blockId.filename);
    }

    @Override
    public int hashCode() {
        return Objects.hash(filename, blknum);
    }

    @Override
    public String toString() {
        return "BlockId{" +
                "filename='" + filename + '\'' +
                ", blknum=" + blknum +
                '}';
    }
}
