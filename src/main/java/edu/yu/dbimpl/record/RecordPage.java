package edu.yu.dbimpl.record;

import edu.yu.dbimpl.file.BlockIdBase;
import edu.yu.dbimpl.tx.TxBase;
import java.sql.Types;

/** Implementation of RecordPageBase managing record-slots at block granularity.
 * Uses the slotted page design for fixed-length fields.
 *
 * @author Jason Roth
 */
public class RecordPage extends RecordPageBase {
    private final TxBase tx;
    private final BlockIdBase blk;
    private final LayoutBase layout;

    /** Constructor. */
    public RecordPage(TxBase tx, BlockIdBase blk, LayoutBase layout) {
        super(tx, blk, layout);

        if (tx == null) {
            throw new IllegalArgumentException("Transaction cannot be null");
        }
        if (blk == null) {
            throw new IllegalArgumentException("Block cannot be null");
        }
        if (layout == null) {
            throw new IllegalArgumentException("Layout cannot be null");
        }

        // Check if block can hold at least one record
        int blockSize = tx.blockSize();
        if (layout.slotSize() > blockSize) {
            throw new IllegalArgumentException("Block is too small to hold at least one record");
        }

        this.tx = tx;
        this.blk = blk;
        this.layout = layout;

        // Pin the block
        tx.pin(blk);
    }

    @Override
    public int getInt(int slot, String fldname) {
        validateSlot(slot);
        validateFieldType(fldname, Types.INTEGER);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        return tx.getInt(blk, offset);
    }

    @Override
    public String getString(int slot, String fldname) {
        validateSlot(slot);
        validateFieldType(fldname, Types.VARCHAR);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        return tx.getString(blk, offset);
    }

    @Override
    public boolean getBoolean(int slot, String fldname) {
        validateSlot(slot);
        validateFieldType(fldname, Types.BOOLEAN);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        return tx.getBoolean(blk, offset);
    }

    @Override
    public double getDouble(int slot, String fldname) {
        validateSlot(slot);
        validateFieldType(fldname, Types.DOUBLE);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        return tx.getDouble(blk, offset);
    }

    @Override
    public void setInt(int slot, String fldname, int val) {
        validateSlot(slot);
        validateFieldType(fldname, Types.INTEGER);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        tx.setInt(blk, offset, val, true);
    }

    @Override
    public void setString(int slot, String fldname, String val) {
        validateSlot(slot);
        validateFieldType(fldname, Types.VARCHAR);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        // Validate string length
        if (val != null) {
            int maxLength = layout.schema().length(fldname);
            if (val.length() > maxLength) {
                throw new IllegalArgumentException(
                    "String length " + val.length() + " exceeds maximum length " + maxLength);
            }
        }

        int offset = offsetOfField(slot, fldname);
        tx.setString(blk, offset, val, true);
    }

    @Override
    public void setBoolean(int slot, String fldname, boolean val) {
        validateSlot(slot);
        validateFieldType(fldname, Types.BOOLEAN);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        tx.setBoolean(blk, offset, val, true);
    }

    @Override
    public void setDouble(int slot, String fldname, double val) {
        validateSlot(slot);
        validateFieldType(fldname, Types.DOUBLE);

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        int offset = offsetOfField(slot, fldname);
        tx.setDouble(blk, offset, val, true);
    }

    @Override
    public void delete(int slot) {
        if (slot < 0) {
            throw new IllegalArgumentException("Slot cannot be negative");
        }

        if (!isInUse(slot)) {
            throw new IllegalStateException("Slot " + slot + " is not in use");
        }

        setInUse(slot, false);
    }

    @Override
    public void format() {
        int slot = 0;
        while (isValidSlot(slot)) {
            // Set slot to empty (not in use)
            setInUse(slot, false, false); // Don't log format operations

            // Initialize all fields to default values
            for (String fldname : layout.schema().fields()) {
                int type = layout.schema().type(fldname);
                int offset = offsetOfField(slot, fldname);

                switch (type) {
                    case Types.INTEGER:
                        tx.setInt(blk, offset, 0, false);
                        break;
                    case Types.BOOLEAN:
                        tx.setBoolean(blk, offset, false, false);
                        break;
                    case Types.DOUBLE:
                        tx.setDouble(blk, offset, 0.0, false);
                        break;
                    case Types.VARCHAR:
                        tx.setString(blk, offset, "", false);
                        break;
                }
            }

            slot++;
        }
    }

    @Override
    public int nextAfter(int slot) {
        if (slot < BEFORE_FIRST_SLOT) {
            throw new IllegalArgumentException("Slot must be >= " + BEFORE_FIRST_SLOT);
        }

        return searchAfter(slot, true);
    }

    @Override
    public int insertAfter(int slot) {
        if (slot < BEFORE_FIRST_SLOT) {
            throw new IllegalArgumentException("Slot must be >= " + BEFORE_FIRST_SLOT);
        }

        int emptySlot = searchAfter(slot, false);
        if (emptySlot >= 0) {
            setInUse(emptySlot, true);
        }
        return emptySlot;
    }

    @Override
    public BlockIdBase block() {
        return blk;
    }

    /** Helper method to validate slot number. */
    private void validateSlot(int slot) {
        if (slot < 0) {
            throw new IllegalArgumentException("Slot cannot be negative");
        }
    }

    /** Helper method to validate field type. */
    private void validateFieldType(String fldname, int expectedType) {
        if (!layout.schema().hasField(fldname)) {
            throw new IllegalArgumentException("Field " + fldname + " does not exist in schema");
        }

        int actualType = layout.schema().type(fldname);
        if (actualType != expectedType) {
            throw new IllegalArgumentException(
                "Field " + fldname + " has type " + actualType + " but expected " + expectedType);
        }
    }

    /** Helper method to calculate the offset of a field within a slot. */
    private int offsetOfField(int slot, String fldname) {
        int slotOffset = slot * layout.slotSize();
        int fieldOffset = layout.offset(fldname);
        return slotOffset + fieldOffset;
    }

    /** Helper method to get the offset of the in-use flag for a slot. */
    private int offsetOfInUseFlag(int slot) {
        return slot * layout.slotSize();
    }

    /** Helper method to check if a slot is in use. */
    private boolean isInUse(int slot) {
        int offset = offsetOfInUseFlag(slot);
        return tx.getBoolean(blk, offset);
    }

    /** Helper method to set the in-use flag for a slot. */
    private void setInUse(int slot, boolean inUse) {
        setInUse(slot, inUse, true);
    }

    /** Helper method to set the in-use flag for a slot with optional logging. */
    private void setInUse(int slot, boolean inUse, boolean okToLog) {
        int offset = offsetOfInUseFlag(slot);
        tx.setBoolean(blk, offset, inUse, okToLog);
    }

    /** Helper method to check if a slot number is valid for this block. */
    private boolean isValidSlot(int slot) {
        int blockSize = tx.blockSize();
        int slotOffset = slot * layout.slotSize();
        return slotOffset + layout.slotSize() <= blockSize;
    }

    /** Helper method to search for a slot after the given slot.
     *
     * @param slot the slot to start searching after
     * @param findInUse true to find an in-use slot, false to find an empty slot
     * @return the slot number, or -1 if not found
     */
    private int searchAfter(int slot, boolean findInUse) {
        int currentSlot = slot + 1;

        while (isValidSlot(currentSlot)) {
            if (isInUse(currentSlot) == findInUse) {
                return currentSlot;
            }
            currentSlot++;
        }

        return -1;
    }
}

