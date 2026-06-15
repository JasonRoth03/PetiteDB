package edu.yu.dbimpl.record;

import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.query.DatumBase;
import edu.yu.dbimpl.query.Datum;
import edu.yu.dbimpl.tx.TxBase;
import java.sql.Types;

/** Implementation of TableScanBase representing an UpdateScan over records stored in a file.
 *
 * @author Jason Roth
 */
public class TableScan extends TableScanBase {
    private final TxBase tx;
    private final String tableName;
    private final LayoutBase layout;
    private RecordPage rp;
    private String filename;
    private int currentSlot;

    /** Constructor. */
    public TableScan(TxBase tx, String tblname, LayoutBase layout) {
        super(tx, tblname, layout);

        if (tx == null) {
            throw new IllegalArgumentException("Transaction cannot be null");
        }
        if (tblname == null || tblname.trim().isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        if (layout == null) {
            throw new IllegalArgumentException("Layout cannot be null");
        }

        this.tx = tx;
        this.tableName = tblname;
        this.layout = layout;
        this.filename = tblname + ".tbl";

        // If the file is empty, append a block
        if (tx.size(filename) == 0) {
            moveToNewBlock();
        } else {
            // Position on the first block
            moveToBlock(0);
        }
    }

    @Override
    public String getTableFileName() {
        return filename;
    }

    // Scan interface methods

    @Override
    public void beforeFirst() {
        moveToBlock(0);
    }

    @Override
    public boolean next() {
        currentSlot = rp.nextAfter(currentSlot);

        while (currentSlot < 0) {
            // No more records in this block, try the next block
            if (atLastBlock()) {
                return false;
            }
            moveToBlock(rp.block().number() + 1);
            currentSlot = rp.nextAfter(currentSlot);
        }

        return true;
    }

    @Override
    public int getInt(String fldname) {
        validateCurrentPosition();
        return rp.getInt(currentSlot, fldname);
    }

    @Override
    public String getString(String fldname) {
        validateCurrentPosition();
        return rp.getString(currentSlot, fldname);
    }

    @Override
    public boolean getBoolean(String fldname) {
        validateCurrentPosition();
        return rp.getBoolean(currentSlot, fldname);
    }

    @Override
    public double getDouble(String fldname) {
        validateCurrentPosition();
        return rp.getDouble(currentSlot, fldname);
    }

    @Override
    public DatumBase getVal(String fldname) {
        validateCurrentPosition();

        int type = getType(fldname);

        switch (type) {
            case Types.INTEGER:
                return new Datum(getInt(fldname));
            case Types.VARCHAR:
                return new Datum(getString(fldname));
            case Types.BOOLEAN:
                return new Datum(getBoolean(fldname));
            case Types.DOUBLE:
                return new Datum(getDouble(fldname));
            default:
                throw new IllegalArgumentException("Unsupported type: " + type);
        }
    }

    @Override
    public boolean hasField(String fldname) {
        return layout.schema().hasField(fldname);
    }

    @Override
    public int getType(String fldname) {
        if (!hasField(fldname)) {
            throw new IllegalArgumentException("Field " + fldname + " does not exist");
        }
        return layout.schema().type(fldname);
    }

    @Override
    public void close() {
        if (rp != null) {
            tx.unpin(rp.block());
            rp = null;
        }
    }

    // UpdateScan interface methods

    @Override
    public void setVal(String fldname, DatumBase val) {
        validateCurrentPosition();

        if (val == null) {
            throw new IllegalArgumentException("Value cannot be null");
        }

        int expectedType = getType(fldname);
        int actualType = val.getSQLType();

        if (expectedType != actualType) {
            throw new IllegalArgumentException(
                "Type mismatch for field " + fldname +
                ": expected " + expectedType + " but got " + actualType);
        }

        switch (expectedType) {
            case Types.INTEGER:
                setInt(fldname, val.asInt());
                break;
            case Types.VARCHAR:
                setString(fldname, val.asString());
                break;
            case Types.BOOLEAN:
                setBoolean(fldname, val.asBoolean());
                break;
            case Types.DOUBLE:
                setDouble(fldname, val.asDouble());
                break;
            default:
                throw new IllegalArgumentException("Unsupported type: " + expectedType);
        }
    }

    @Override
    public void setInt(String fldname, int val) {
        validateCurrentPosition();
        rp.setInt(currentSlot, fldname, val);
    }

    @Override
    public void setDouble(String fldname, double val) {
        validateCurrentPosition();
        rp.setDouble(currentSlot, fldname, val);
    }

    @Override
    public void setBoolean(String fldname, boolean val) {
        validateCurrentPosition();
        rp.setBoolean(currentSlot, fldname, val);
    }

    @Override
    public void setString(String fldname, String val) {
        validateCurrentPosition();
        rp.setString(currentSlot, fldname, val);
    }

    @Override
    public void insert() {
        currentSlot = rp.insertAfter(currentSlot);

        while (currentSlot < 0) {
            // No empty slot in this block, try the next block or create a new one
            if (atLastBlock()) {
                moveToNewBlock();
            } else {
                moveToBlock(rp.block().number() + 1);
            }
            currentSlot = rp.insertAfter(currentSlot);
        }
    }

    @Override
    public void delete() {
        validateCurrentPosition();
        rp.delete(currentSlot);
    }

    @Override
    public RID getRid() {
        validateCurrentPosition();
        return new RID(rp.block().number(), currentSlot);
    }

    @Override
    public void moveToRid(RID rid) {
        if (rid == null) {
            throw new IllegalArgumentException("RID cannot be null");
        }

        close();
        BlockIdBase blk = new edu.yu.dbimpl.file.BlockId(filename, rid.blockNumber());
        rp = new RecordPage(tx, blk, layout);
        currentSlot = rid.slot();

        if (!isValidPosition()) {
            throw new IllegalArgumentException("Invalid RID: " + rid);
        }
    }

    // Helper methods

    /** Moves to the specified block number. */
    private void moveToBlock(int blknum) {
        close();
        BlockIdBase blk = new edu.yu.dbimpl.file.BlockId(filename, blknum);
        rp = new RecordPage(tx, blk, layout);
        currentSlot = RecordPageBase.BEFORE_FIRST_SLOT;
    }

    /** Appends a new block and moves to it. */
    private void moveToNewBlock() {
        close();
        BlockIdBase blk = tx.append(filename);
        rp = new RecordPage(tx, blk, layout);
        rp.format();
        currentSlot = RecordPageBase.BEFORE_FIRST_SLOT;
    }

    /** Checks if we're at the last block in the file. */
    private boolean atLastBlock() {
        return rp.block().number() == tx.size(filename) - 1;
    }

    /** Validates that the scan is positioned on a valid, in-use slot. */
    private void validateCurrentPosition() {
        if (!isValidPosition()) {
            throw new IllegalStateException("TableScan is not positioned on an in-use slot");
        }
    }

    /** Checks if the current position is valid. */
    private boolean isValidPosition() {
        return rp != null && currentSlot >= 0;
    }
}

