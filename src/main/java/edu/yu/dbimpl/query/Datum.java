package edu.yu.dbimpl.query;

import java.sql.Types;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Implementation of DatumBase representing a single database value.
 *
 * @author Jason Roth
 */
public class Datum extends DatumBase {
    private final Object value;
    private final int sqlType;

    /** Constructor: wrap a Java integer. */
    public Datum(final Integer ival) {
        super(ival);
        if (ival == null) {
            throw new IllegalArgumentException("Integer value cannot be null");
        }
        this.value = ival;
        this.sqlType = Types.INTEGER;
    }

    /** Constructor: wrap a Java String. */
    public Datum(final String sval) {
        super(sval);
        if (sval == null) {
            throw new IllegalArgumentException("String value cannot be null");
        }
        this.value = sval;
        this.sqlType = Types.VARCHAR;
    }

    /** Constructor: wrap a Java boolean. */
    public Datum(final Boolean bval) {
        super(bval);
        if (bval == null) {
            throw new IllegalArgumentException("Boolean value cannot be null");
        }
        this.value = bval;
        this.sqlType = Types.BOOLEAN;
    }

    /** Constructor: wrap a Java double. */
    public Datum(final Double dval) {
        super(dval);
        if (dval == null) {
            throw new IllegalArgumentException("Double value cannot be null");
        }
        this.value = dval;
        this.sqlType = Types.DOUBLE;
    }

    /** Constructor: wrap a binary array */
    public Datum(final byte[] array) {
        super(array);
        if (array == null) {
            throw new IllegalArgumentException("Byte array cannot be null");
        }
        this.value = array;
        this.sqlType = Types.VARBINARY;
    }

    @Override
    public int asInt() {
        if (value instanceof Integer) {
            return ((Integer) value).intValue();
        } else if (value instanceof Double) {
            return ((Double) value).intValue();
        }
        throw new ClassCastException("Datum does not contain an Integer or Double");
    }

    @Override
    public boolean asBoolean() {
        if (!(value instanceof Boolean)) {
            throw new ClassCastException("Datum does not contain a Boolean");
        }
        return ((Boolean) value).booleanValue();
    }

    @Override
    public double asDouble() {
        if (value instanceof Double) {
            return ((Double) value).doubleValue();
        } else if (value instanceof Integer) {
            return ((Integer) value).doubleValue();
        }
        throw new ClassCastException("Datum does not contain a Double or Integer");
    }

    @Override
    public String asString() {
        if (value instanceof String) {
            return (String) value;
        } else if (value instanceof byte[]) {
            return new String((byte[]) value, StandardCharsets.US_ASCII);
        }
        throw new ClassCastException("Datum cannot be converted to String");
    }

    @Override
    public byte[] asBinaryArray() {
        if (value instanceof byte[]) {
            return (byte[]) value;
        } else if (value instanceof String) {
            return ((String) value).getBytes(StandardCharsets.US_ASCII);
        }
        throw new ClassCastException("Datum cannot be converted to byte array");
    }

    @Override
    public int getSQLType() {
        return sqlType;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof DatumBase)) {
            return false;
        }
        Datum other = (Datum) obj;
        if (value instanceof byte[] && other.value instanceof byte[]) {
            return java.util.Arrays.equals((byte[]) value, (byte[]) other.value);
        }
        return value.equals(other.value);
    }

    @Override
    public int hashCode() {
        if (value instanceof byte[]) {
            return java.util.Arrays.hashCode((byte[]) value);
        }
        return value.hashCode();
    }

    @Override
    public int compareTo(DatumBase other) {
        if (other == null) {
            throw new NullPointerException("Cannot compare to null");
        }
        if (!(other instanceof Datum)) {
            throw new ClassCastException("Cannot compare to non-Datum object");
        }

        Datum otherDatum = (Datum) other;

        // Check if types are compatible
        if (!value.getClass().equals(otherDatum.value.getClass())) {
            throw new ClassCastException("Cannot compare Datum objects of different types");
        }

        if (value instanceof Integer) {
            return ((Integer) value).compareTo((Integer) otherDatum.value);
        } else if (value instanceof String) {
            return ((String) value).compareTo((String) otherDatum.value);
        } else if (value instanceof Boolean) {
            return ((Boolean) value).compareTo((Boolean) otherDatum.value);
        } else if (value instanceof Double) {
            return ((Double) value).compareTo((Double) otherDatum.value);
        } else if (value instanceof byte[]) {
            byte[] thisArray = (byte[]) value;
            byte[] otherArray = (byte[]) otherDatum.value;
            return java.util.Arrays.compare(thisArray, otherArray);
        }

        throw new ClassCastException("Unsupported type for comparison");
    }

    @Override
    public String toString() {
        return "Datum: type=" + sqlType + "(" + sqlTypeName(sqlType) + "), value=" + valueRepr();
    }

    private String sqlTypeName(int type) {
        switch (type) {
            case Types.INTEGER: return "INTEGER";
            case Types.VARCHAR: return "VARCHAR";
            case Types.BOOLEAN: return "BOOLEAN";
            case Types.DOUBLE: return "DOUBLE";
            case Types.VARBINARY: return "VARBINARY";
            default: return "UNKNOWN";
        }
    }

    private String valueRepr() {
        if (value instanceof byte[]) {
            return Arrays.toString((byte[]) value);
        }
        return String.valueOf(value);
    }
}
