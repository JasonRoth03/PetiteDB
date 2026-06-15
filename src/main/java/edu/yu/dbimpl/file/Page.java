package edu.yu.dbimpl.file;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.util.Objects;

public class Page extends PageBase {
    private static final Logger logger = LogManager.getLogger(Page.class);
    ByteBuffer buffer;

    /**
     * Use this constructor when a Page's bytes are explicitly supplied by the
     * client.  The client is responsible for ensuring that the byte[] has
     * sufficient space to store the data that are to be written into/read from
     * the Page instance.
     * <p>
     * Space calculation should be done in terms of the raw space required by the
     * PetiteDB data-types, keeping in mind that Strings must be properly
     * encoded, per PageBase.maxLength, and per the rules for encoding
     * variable-length data types.
     * That is: the client should not need to do any offset translation when
     * retrieving fields from the Page getter methods.
     *
     * @param b a byte array containing the memory that will be read from/written
     *          by the Page instance.  Having invoked this constructor, the client is
     *          required to only set the byte array's state via calls to the PageBase API
     *          (e.g., setString()), and similarly to only get state via calls to the
     *          PageBase's API (e.g., getString()).  Changes made by the Page instance
     *          will be reflected in the byte array parameter passed by the client.
     *          <p>
     *          Note: it's the client's responsibility to ensure that the byte array,
     *          after being serialized to disk, can be deserialized to fit into the
     *          blocksize supplied to the FileMgr constructor.
     */
    public Page(byte[] b) {
        super(b);
        buffer = ByteBuffer.wrap(b);
        logger.trace("Page created by wrapping a byte array of size {}", b.length);
    }

    /**
     * Use this constructor when a Page's bytes are supplied implicitly by the
     * Page implementation.
     *
     * @param blocksize specifies the size of the blocks stored by a single Page:
     *                  must match the value supplied to the FileMgr constructor.
     *                  <p>
     *                  Note: it's the client's responsibility to ensure that the blocksize
     *                  parameter is valid!
     */
    public Page(int blocksize) {
        super(blocksize);
        buffer = ByteBuffer.allocateDirect(blocksize);
        logger.trace("Page created with new direct buffer of size {}", blocksize);
    }

    /** For all of the getter methods
     *
     * @param offset the offset into the Page's main-memory from which the
     * initial byte is read, cannot be a negative value
     * @throws IllegalArgumentException per design note above.
     */

    /**
     * For all of the setter methods
     *
     * @param offset the offset into the Page's main-memory at which the initial
     *               byte is written, cannot be a negative value
     * @param 2nd    parameter, the value to be written
     * @throws IllegalArgumentException per design note above.
     */

    @Override
    public int getInt(int offset) {
        if (offset < 0 || offset + Integer.BYTES > buffer.capacity()) {
            logger.trace("getInt at offset {} is out of bounds (capacity {})", offset, buffer.limit());
            throw new IllegalArgumentException("offset out of bounds for getInt");
        }
//        if(offset + Integer.BYTES > buffer.limit()) {
//            return 0;
//        }
        int val = buffer.getInt(offset);
        logger.trace("getInt at offset {}: {}", offset, val);
        return val;
    }

    @Override
    public void setInt(int offset, int n) {
        if (offset < 0 || offset + Integer.BYTES > buffer.capacity()) {
            throw new IllegalArgumentException("offset out of bounds for setInt");
        }
        buffer.putInt(offset, n);
        logger.trace("setInt at offset {}: {}", offset, n);
    }

    @Override
    public double getDouble(int offset) {
        if(offset < 0 || offset + Double.BYTES > buffer.capacity()) {
            throw new IllegalArgumentException("offset out of bounds for getDouble");
        }
//        if(offset + Double.BYTES > buffer.limit()) {
//            return 0;
//        }
        return buffer.getDouble(offset);
    }

    @Override
    public void setDouble(int offset, double d) {
        if (offset < 0 || offset + Double.BYTES > buffer.capacity()) {
            throw new IllegalArgumentException("offset out of bounds for setDouble");
        }
        buffer.putDouble(offset, d);
    }

    @Override
    public boolean getBoolean(int offset) {
        if(offset < 0 || offset + 1 > buffer.capacity()) {
            throw new IllegalArgumentException("offset out of bounds for getBoolean");
        }
//        if(offset + 1 > buffer.limit()) {
//            return false;
//        }
        return buffer.get(offset) == 1;
    }

    @Override
    public void setBoolean(int offset, boolean d) {
        if(offset < 0 || offset + 1 > buffer.capacity()) {
            throw new IllegalArgumentException("offset out of bounds for setBoolean");
        }
        buffer.put(offset, (byte) (d ? 1 : 0));
    }

    @Override
    public byte[] getBytes(int offset) {
        if(offset < 0 || offset + Integer.BYTES > buffer.capacity()) {
            throw new IllegalArgumentException("offset out of bounds for getBytes, reading array length");
        }
//        if(offset + Byte.BYTES > buffer.limit()) {
//            return new byte[0];
//        }
        int len = buffer.getInt(offset);
        if(offset + len + Integer.BYTES > buffer.capacity()) {
            throw new IllegalArgumentException("Byte array is too large to fit in the page @ Page.getBytes()");
        }
        byte[] b = new byte[len];
        buffer.get(offset + Integer.BYTES, b);
        logger.trace("getBytes at offset {}: read {} bytes", offset, len);
        return b;
    }

    /**
     * Writes the byte array to the specified offset in the block.
     *
     * @param offset the position to which the value will be written
     * @param b      the byte array to write
     * @throws IllegalArgumentException if the byte array is too large to fit
     *                                  into the block or if anything else goes wrong
     */
    @Override
    public void setBytes(int offset, byte[] b) {
        if(offset< 0 || offset + Integer.BYTES + b.length > buffer.capacity()) {
            throw new IllegalArgumentException("Byte array is too large to fit in the page @ Page.setBytes()");
        }
        logger.trace("setBytes at offset {}: writing {} bytes", offset, b.length);
        buffer.putInt(offset, b.length);
        buffer.put(offset + Integer.BYTES, b);
    }

    @Override
    public String getString(int offset) {
        //read the variable length byte array from the page
        byte[] b = getBytes(offset);
        String val = new String(b, PageBase.CHARSET);
        logger.trace("getString at offset {}: \"{}\"", offset, val);
        return val;
    }

    /**
     * Writes the string to the specified offset in the block.
     *
     * @param offset the position to which the value will be written
     * @param s      the string to write
     * @throws IllegalArgumentException if the string is too large to fit into
     *                                  the block or if anything else goes wrong
     */
    @Override
    public void setString(int offset, String s) {
        logger.trace("setString at offset {}: \"{}\"", offset, s);
        //convert the string to a byte array
        byte[] b = s.getBytes(PageBase.CHARSET);
        //write the variable-length byte array to the page
        setBytes(offset, b);
    }

    @Override
    public String toString() {
        return "Page{" +
                "buffer=" + buffer +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        Page page = (Page) o;
        return Objects.equals(buffer, page.buffer);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(buffer);
    }
}
