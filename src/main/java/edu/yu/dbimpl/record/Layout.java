package edu.yu.dbimpl.record;

import edu.yu.dbimpl.file.PageBase;
import java.sql.Types;
import java.util.*;

/** Implementation of LayoutBase representing the physical record schema of a table.
 *
 * @author Jason Roth
 */
public class Layout extends LayoutBase {
    private final SchemaBase schema;
    private final Map<String, Integer> offsets;
    private final int slotSize;

    /** Constructs a Layout object from a SchemaBase.
     * This constructor is used when a table is created.
     */
    public Layout(SchemaBase schema) {
        super(schema);
        if (schema == null) {
            throw new IllegalArgumentException("Schema cannot be null");
        }

        this.schema = schema;
        this.offsets = new HashMap<>();

        // First byte(s) store the "in-use/empty" flag (boolean)
        int offset = 1; // 1 byte for the flag

        // Process fields in the order they were added
        for (String fldname : schema.fields()) {
            offsets.put(fldname, offset);
            offset += lengthInBytes(fldname);
        }

        this.slotSize = offset;
    }

    /** Constructs a Layout object from a SchemaBase with pre-calculated offsets.
     * Intended for when metadata is retrieved from the internal catalog.
     */
    public Layout(SchemaBase schema, Map<String, Integer> offsets, int slotSize) {
        super(schema, offsets, slotSize);
        if (schema == null) {
            throw new IllegalArgumentException("Schema cannot be null");
        }
        if (offsets == null) {
            throw new IllegalArgumentException("Offsets cannot be null");
        }
        if (slotSize <= 0) {
            throw new IllegalArgumentException("Slot size must be positive");
        }

        this.schema = schema;
        this.offsets = new HashMap<>(offsets);
        this.slotSize = slotSize;
    }

    @Override
    public SchemaBase schema() {
        return schema;
    }

    @Override
    public int offset(String fldname) {
        if (!offsets.containsKey(fldname)) {
            throw new IllegalArgumentException("Field " + fldname + " is not defined in this Layout");
        }
        return offsets.get(fldname);
    }

    @Override
    public int slotSize() {
        return slotSize;
    }

    /** Helper method to calculate the physical length in bytes for a field. */
    private int lengthInBytes(String fldname) {
        int type = schema.type(fldname);

        switch (type) {
            case Types.INTEGER:
                return Integer.BYTES;
            case Types.BOOLEAN:
                return 1;
            case Types.DOUBLE:
                return Double.BYTES;
            case Types.VARCHAR:
                // For VARCHAR, use PageBase.maxLength with the logical length
                int logicalLength = schema.length(fldname);
                return PageBase.maxLength(logicalLength);
            case Types.VARBINARY:
                // For binary data, assume similar to VARCHAR
                int binaryLength = schema.length(fldname);
                return Integer.BYTES + binaryLength;
            default:
                throw new IllegalArgumentException("Unsupported type: " + type);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Layout layout = (Layout) o;
        return slotSize == layout.slotSize &&
                Objects.equals(schema, layout.schema) &&
                Objects.equals(offsets, layout.offsets);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schema, offsets, slotSize);
    }

    @Override
    public String toString() {
        return "Layout{" +
                "schema=" + schema +
                ", offsets=" + offsets +
                ", slotSize=" + slotSize +
                '}';
    }
}
