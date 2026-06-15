package edu.yu.dbimpl.record;

import java.sql.Types;
import java.util.*;

/** Implementation of SchemaBase representing the logical record schema of a table.
 *
 * @author Jason Roth
 */
public class Schema extends SchemaBase {
    private final List<String> fieldNames;
    private final Map<String, Integer> fieldTypes;
    private final Map<String, Integer> fieldLengths;

    /** No-arg constructor. */
    public Schema() {
        super();
        this.fieldNames = new ArrayList<>();
        this.fieldTypes = new HashMap<>();
        this.fieldLengths = new HashMap<>();
    }

    @Override
    public void addField(String fldname, int type, int length) {
        if (fldname == null || fldname.trim().isEmpty()) {
            throw new IllegalArgumentException("Field name cannot be null or empty");
        }

        // Validate type
        if (type != Types.INTEGER && type != Types.VARCHAR &&
            type != Types.BOOLEAN && type != Types.DOUBLE &&
            type != Types.VARBINARY) {
            throw new IllegalArgumentException("Invalid SQL type: " + type);
        }

        // Validate length for VARCHAR
        if (type == Types.VARCHAR && length <= 0) {
            throw new IllegalArgumentException("VARCHAR length must be greater than 0");
        }

        fldname = fldname.trim();

        // Remove existing field if present (overwrite semantics)
        if (fieldTypes.containsKey(fldname)) {
            // Field already exists, we're overwriting
        } else {
            // New field
            fieldNames.add(fldname);
        }

        fieldTypes.put(fldname, type);

        // Set length
        if (type == Types.VARCHAR) {
            fieldLengths.put(fldname, length);
        } else if (type == Types.INTEGER) {
            fieldLengths.put(fldname, Integer.BYTES);
        } else if (type == Types.BOOLEAN) {
            fieldLengths.put(fldname, 1);
        } else if (type == Types.DOUBLE) {
            fieldLengths.put(fldname, Double.BYTES);
        } else {
            // For other types, ignore the length parameter
            fieldLengths.put(fldname, 0);
        }
    }

    @Override
    public void addIntField(String fldname) {
        addField(fldname, Types.INTEGER, 0);
    }

    @Override
    public void addBooleanField(String fldname) {
        addField(fldname, Types.BOOLEAN, 0);
    }

    @Override
    public void addDoubleField(String fldname) {
        addField(fldname, Types.DOUBLE, 0);
    }

    @Override
    public void addStringField(String fldname, int length) {
        addField(fldname, Types.VARCHAR, length);
    }

    @Override
    public void add(String fldname, SchemaBase sch) {
        if (fldname == null || fldname.trim().isEmpty()) {
            throw new IllegalArgumentException("Field name cannot be null or empty");
        }
        if (sch == null) {
            throw new IllegalArgumentException("Schema cannot be null");
        }
        if (!sch.hasField(fldname)) {
            throw new IllegalArgumentException("Field " + fldname + " not found in source schema");
        }

        addField(fldname, sch.type(fldname), sch.length(fldname));
    }

    @Override
    public void addAll(SchemaBase sch) {
        if (sch == null) {
            throw new IllegalArgumentException("Schema cannot be null");
        }

        for (String fldname : sch.fields()) {
            add(fldname, sch);
        }
    }

    @Override
    public List<String> fields() {
        return new ArrayList<>(fieldNames);
    }

    @Override
    public boolean hasField(String fldname) {
        if (fldname == null) {
            return false;
        }
        return fieldTypes.containsKey(fldname);
    }

    @Override
    public int type(String fldname) {
        if (!hasField(fldname)) {
            throw new IllegalArgumentException("Field " + fldname + " does not exist");
        }
        return fieldTypes.get(fldname);
    }

    @Override
    public int length(String fldname) {
        if (!hasField(fldname)) {
            throw new IllegalArgumentException("Field " + fldname + " does not exist");
        }
        return fieldLengths.get(fldname);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Schema schema = (Schema) o;
        return Objects.equals(fieldNames, schema.fieldNames) &&
                Objects.equals(fieldTypes, schema.fieldTypes) &&
                Objects.equals(fieldLengths, schema.fieldLengths);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fieldNames, fieldTypes, fieldLengths);
    }

    @Override
    public String toString() {
        return "Schema{" +
                "fields=" + fieldNames +
                ", fieldTypes=" + fieldTypes +
                ", fieldLengths=" + fieldLengths +
                '}';
    }
}
