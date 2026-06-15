package edu.yu.dbimpl.file;

import edu.yu.dbimpl.config.DBConfiguration;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public class FileMgr extends FileMgrBase {
    private static final Logger logger = LogManager.getLogger(FileMgr.class);
    private final File dbDirectory;
    private final int blocksize;
    private final Map<String, FileChannel> openFiles = new ConcurrentHashMap<>();

    /**
     * The file manager MUST access the DBConfiguration singleton to determine
     * if it is required to manage a brand-new database or to use an existing
     * database.  If the former, the file manager is responsible for
     * (re)initializing the file system to a brand-new state (this is
     * implementation specific).  If the latter, the file manager is responsible
     * to not modify previously persisted state.
     *
     * @param dbDirectory specifies the location of the root database directory
     *                    in which files will be created.  The root directory is the containing
     *                    directory for all database files. If no such directory exists when the
     *                    constructor is invoked, the implementation must create it.
     * @param blocksize
     * @throws IllegalStateException if DBConfiguration cannot supply startup
     *                               information.
     */
    public FileMgr(File dbDirectory, int blocksize) {
        super(dbDirectory, blocksize);
        this.dbDirectory = dbDirectory;
        this.blocksize = blocksize;
        logger.info("FileMgr created for directory '{}' with blocksize {}", dbDirectory.getName(), blocksize);

        try{
            //access the singleton to check if this is a fresh startup
            boolean isNew = DBConfiguration.INSTANCE.isDBStartup();
            logger.info("(Re)initialize database? {}", isNew);

            if(isNew){ //Database is new
                //delete all old files in the directory if directory exists
                if(dbDirectory.exists()){
                    logger.warn("Reinitializing database: deleting old files from {}", dbDirectory.getName());
                    openFiles.values().forEach(this::closeChannel);
                    openFiles.clear();
                    for(File file : dbDirectory.listFiles()){
                        //only delete files not subdirectories
                        if(file.isFile()){
                            file.delete();
                            logger.trace("Deleted file: {}", file.getName());
                        }
                    }
                }else{ // Directory does not exist
                    //create the directory
                    dbDirectory.mkdirs();
                    logger.info("Created database directory: {}", dbDirectory.getAbsolutePath());
                }
            }else{
                logger.info("Using existing database in directory '{}'", dbDirectory.getName());
            }
        }catch (Exception e){
            throw new IllegalStateException("DBConfiguration cannot supply startup info", e);
        }
    }


    @Override
    public void read(BlockIdBase blk, PageBase p) {
        logger.debug("Reading block {}", blk);
        try {
            FileChannel fc = getChannel(blk.fileName());
            Page page = (Page) p;
            page.buffer.clear(); // Prepare buffer for reading
            fc.read(page.buffer, (long) blk.number() * blocksize);
        } catch (IOException e) {
            logger.error("Error reading block {}", blk, e);
            throw new RuntimeException("Cannot read block " + blk, e);
        }
    }

    @Override
    public void write(BlockIdBase blk, PageBase p) {
        logger.debug("Writing to block {}", blk);
        try {
            FileChannel fc = getChannel(blk.fileName());
            Page page = (Page) p;
            page.buffer.rewind(); // Prepare buffer for writing
            fc.write(page.buffer, (long) blk.number() * blocksize);
        } catch (IOException e) {
            logger.error("Error writing block {}", blk, e);
            throw new RuntimeException("Cannot write block " + blk, e);
        }
    }

    /**
     * Allocates a block at the end of the specified file.  The contents of the
     * new block is implementation dependent, but a block of the correct size
     * MUST be written to disk after the call completes.
     *
     * @param filename specifies the file to which the block should be appended
     */
    @Override
    public synchronized BlockIdBase append(String filename) {
        logger.debug("Appending a new block to file '{}'", filename);

        try {
            int newBlockNum = length(filename);
            BlockIdBase blk = new BlockId(filename, newBlockNum);
            FileChannel fc = getChannel(filename);
            ByteBuffer emptyBlock = ByteBuffer.allocate(blocksize);
            fc.write(emptyBlock, (long) newBlockNum * blocksize);

            logger.info("Appended new block {}, file '{}' now has length {}", blk, filename, newBlockNum + 1);
            return blk;
        }catch(IOException e) {
            logger.error("Error appending to file {}", filename, e);
            throw new RuntimeException("Cannot append block to file " + filename, e);
        }
    }

    /**
     * Return the number of blocks of the specified file.  If the File has not
     * yet been created, returns 0.
     *
     * @param filename specifies the file
     * @return the number of blocks of that file
     */
    @Override
    public int length(String filename) {
        try {
            FileChannel fc = getChannel(filename);
            int len = (int) (fc.size() / blocksize);
            logger.trace("Checked length of file '{}': {} blocks", filename, len);
            return len;
        } catch (IOException e) {
            // If getChannel throws an UncheckedIOException because the file doesn't exist, its length is 0.
            return 0;
        }
    }

    /**
     * Returns the value of the blockSize supplied to the constructor (and
     * conceptually a constant value used by all layers of the PetiteDB system).
     *
     * @return the block size used by the file module
     */
    @Override
    public int blockSize() {
        return blocksize;
    }

    private FileChannel getChannel(String filename) throws IOException {
        // computeIfAbsent ensures this block is thread-safe
        return openFiles.computeIfAbsent(filename, f -> {
            try {
                File dbFile = new File(dbDirectory, f);
                // Open the file with "rwd" for better performance than "rws"
                RandomAccessFile raf = new RandomAccessFile(dbFile, "rws");
                return raf.getChannel();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    // Helper to safely close channels
    private void closeChannel(FileChannel fc) {
        try {
            if (fc != null && fc.isOpen()) {
                fc.close();
            }
        } catch (IOException e) {
            logger.error("Error closing file channel", e);
        }
    }

    // Custom exception class to handle checked exceptions inside lambda
    private static class UncheckedIOException extends RuntimeException {
        UncheckedIOException(IOException cause) {
            super(cause);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        FileMgr fileMgr = (FileMgr) o;
        return blocksize == fileMgr.blocksize && dbDirectory.equals(fileMgr.dbDirectory);
    }

    @Override
    public int hashCode() {
        return Objects.hash(dbDirectory, blocksize);
    }

    @Override
    public String toString() {
        return "FileMgr{" +
                "dbDirectory=" + dbDirectory +
                ", blocksize=" + blocksize +
                "}";
    }
}
