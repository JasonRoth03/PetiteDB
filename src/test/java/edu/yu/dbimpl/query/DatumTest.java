package edu.yu.dbimpl.query;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

import java.sql.Types;

/** Test class for Datum implementation.
 *
 * @author Jason Roth
 */
public class DatumTest {

    @Test
    public void testIntegerDatum() {
        DatumBase datum = new Datum(42);

        assertEquals(42, datum.asInt());
        assertEquals(Types.INTEGER, datum.getSQLType());
        assertEquals(42.0, datum.asDouble(), 0.001);

        assertThrows(ClassCastException.class, () -> datum.asString());
        assertThrows(ClassCastException.class, () -> datum.asBoolean());
    }

    @Test
    public void testStringDatum() {
        DatumBase datum = new Datum("Hello World");

        assertEquals("Hello World", datum.asString());
        assertEquals(Types.VARCHAR, datum.getSQLType());

        assertThrows(ClassCastException.class, () -> datum.asInt());
        assertThrows(ClassCastException.class, () -> datum.asBoolean());
        assertThrows(ClassCastException.class, () -> datum.asDouble());
    }

    @Test
    public void testBooleanDatum() {
        DatumBase datum = new Datum(true);

        assertTrue(datum.asBoolean());
        assertEquals(Types.BOOLEAN, datum.getSQLType());

        assertThrows(ClassCastException.class, () -> datum.asInt());
        assertThrows(ClassCastException.class, () -> datum.asString());
        assertThrows(ClassCastException.class, () -> datum.asDouble());
    }

    @Test
    public void testDoubleDatum() {
        DatumBase datum = new Datum(3.14);

        assertEquals(3.14, datum.asDouble(), 0.001);
        assertEquals(Types.DOUBLE, datum.getSQLType());
        assertEquals(3, datum.asInt());

        assertThrows(ClassCastException.class, () -> datum.asString());
        assertThrows(ClassCastException.class, () -> datum.asBoolean());
    }

    @Test
    public void testBinaryArrayDatum() {
        byte[] data = {1, 2, 3, 4, 5};
        DatumBase datum = new Datum(data);

        assertArrayEquals(data, datum.asBinaryArray());
        assertEquals(Types.VARBINARY, datum.getSQLType());

        assertThrows(ClassCastException.class, () -> datum.asInt());
        assertThrows(ClassCastException.class, () -> datum.asBoolean());
        assertThrows(ClassCastException.class, () -> datum.asDouble());
    }

    @Test
    public void testNullValueThrowsException() {
        assertThrows(IllegalArgumentException.class, () -> new Datum((Integer) null));
        assertThrows(IllegalArgumentException.class, () -> new Datum((String) null));
        assertThrows(IllegalArgumentException.class, () -> new Datum((Boolean) null));
        assertThrows(IllegalArgumentException.class, () -> new Datum((Double) null));
        assertThrows(IllegalArgumentException.class, () -> new Datum((byte[]) null));
    }

    @Test
    public void testEquals() {
        DatumBase datum1 = new Datum(42);
        DatumBase datum2 = new Datum(42);
        DatumBase datum3 = new Datum(43);

        assertEquals(datum1, datum2);
        assertNotEquals(datum1, datum3);
        assertNotEquals(datum1, new Datum("42"));
    }

    @Test
    public void testHashCode() {
        DatumBase datum1 = new Datum(42);
        DatumBase datum2 = new Datum(42);

        assertEquals(datum1.hashCode(), datum2.hashCode());
    }

    @Test
    public void testCompareTo() {
        DatumBase datum1 = new Datum(42);
        DatumBase datum2 = new Datum(43);
        DatumBase datum3 = new Datum(42);

        assertTrue(datum1.compareTo(datum2) < 0);
        assertTrue(datum2.compareTo(datum1) > 0);
        assertEquals(0, datum1.compareTo(datum3));
    }

    @Test
    public void testCompareToWithDifferentTypes() {
        DatumBase intDatum = new Datum(42);
        DatumBase strDatum = new Datum("42");

        assertThrows(ClassCastException.class, () -> intDatum.compareTo(strDatum));
    }

    @Test
    public void testCompareToNull() {
        DatumBase datum = new Datum(42);
        assertThrows(NullPointerException.class, () -> datum.compareTo(null));
    }

    @Test
    public void testStringComparison() {
        DatumBase datum1 = new Datum("apple");
        DatumBase datum2 = new Datum("banana");
        DatumBase datum3 = new Datum("apple");

        assertTrue(datum1.compareTo(datum2) < 0);
        assertTrue(datum2.compareTo(datum1) > 0);
        assertEquals(0, datum1.compareTo(datum3));
    }

    @Test
    public void testBooleanComparison() {
        DatumBase datum1 = new Datum(false);
        DatumBase datum2 = new Datum(true);
        DatumBase datum3 = new Datum(false);

        assertTrue(datum1.compareTo(datum2) < 0);
        assertTrue(datum2.compareTo(datum1) > 0);
        assertEquals(0, datum1.compareTo(datum3));
    }

    @Test
    public void testDoubleComparison() {
        DatumBase datum1 = new Datum(3.14);
        DatumBase datum2 = new Datum(3.15);
        DatumBase datum3 = new Datum(3.14);

        assertTrue(datum1.compareTo(datum2) < 0);
        assertTrue(datum2.compareTo(datum1) > 0);
        assertEquals(0, datum1.compareTo(datum3));
    }

    @Test
    public void testBinaryArrayComparison() {
        byte[] data1 = {1, 2, 3};
        byte[] data2 = {1, 2, 4};
        byte[] data3 = {1, 2, 3};

        DatumBase datum1 = new Datum(data1);
        DatumBase datum2 = new Datum(data2);
        DatumBase datum3 = new Datum(data3);

        assertTrue(datum1.compareTo(datum2) < 0);
        assertTrue(datum2.compareTo(datum1) > 0);
        assertEquals(0, datum1.compareTo(datum3));
    }

    @Test
    public void testEmptyString() {
        DatumBase datum = new Datum("");
        assertEquals("", datum.asString());
        assertEquals(Types.VARCHAR, datum.getSQLType());
    }

    @Test
    public void testZeroValues() {
        DatumBase intDatum = new Datum(0);
        DatumBase doubleDatum = new Datum(0.0);

        assertEquals(0, intDatum.asInt());
        assertEquals(0.0, doubleDatum.asDouble(), 0.001);
    }
}

