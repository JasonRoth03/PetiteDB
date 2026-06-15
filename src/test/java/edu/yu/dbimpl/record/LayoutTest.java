package edu.yu.dbimpl.record;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

import java.sql.Types;
import java.util.HashMap;
import java.util.Map;

/** Test class for Layout implementation.
 *
 * @author Jason Roth
 */
public class LayoutTest {

    @Test
    public void testConstructorWithSchema() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);

        LayoutBase layout = new Layout(schema);

        assertNotNull(layout);
        assertEquals(schema, layout.schema());
    }

    @Test
    public void testNullSchema() {
        assertThrows(IllegalArgumentException.class, () -> new Layout(null));
    }

    @Test
    public void testOffsetCalculation() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        schema.addBooleanField("active");

        LayoutBase layout = new Layout(schema);

        // First byte is for in-use flag
        // Then id (4 bytes)
        // Then name (4 + 20 = 24 bytes for VARCHAR(20))
        // Then active (1 byte)

        assertTrue(layout.offset("id") > 0);
        assertTrue(layout.offset("name") > layout.offset("id"));
        assertTrue(layout.offset("active") > layout.offset("name"));
    }

    @Test
    public void testOffsetNonExistentField() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        LayoutBase layout = new Layout(schema);

        assertThrows(IllegalArgumentException.class, () -> layout.offset("nonexistent"));
    }

    @Test
    public void testSlotSize() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 10);
        schema.addBooleanField("active");

        LayoutBase layout = new Layout(schema);

        int expectedSize = 1 + // in-use flag
                          Integer.BYTES + // id
                          (Integer.BYTES + 10) + // name (VARCHAR(10))
                          1; // active

        assertEquals(expectedSize, layout.slotSize());
    }

    @Test
    public void testConstructorWithPreCalculatedOffsets() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);

        Map<String, Integer> offsets = new HashMap<>();
        offsets.put("id", 1);
        offsets.put("name", 5);
        int slotSize = 50;

        LayoutBase layout = new Layout(schema, offsets, slotSize);

        assertEquals(1, layout.offset("id"));
        assertEquals(5, layout.offset("name"));
        assertEquals(50, layout.slotSize());
    }

    @Test
    public void testConstructorWithNullOffsets() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        assertThrows(IllegalArgumentException.class,
            () -> new Layout(schema, null, 10));
    }

    @Test
    public void testConstructorWithInvalidSlotSize() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        Map<String, Integer> offsets = new HashMap<>();
        offsets.put("id", 1);

        assertThrows(IllegalArgumentException.class,
            () -> new Layout(schema, offsets, 0));
        assertThrows(IllegalArgumentException.class,
            () -> new Layout(schema, offsets, -1));
    }

    @Test
    public void testSchemaReturnsSameInstance() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        LayoutBase layout = new Layout(schema);

        assertSame(schema, layout.schema());
    }

    @Test
    public void testMultipleFieldTypes() {
        SchemaBase schema = new Schema();
        schema.addIntField("intField");
        schema.addDoubleField("doubleField");
        schema.addBooleanField("boolField");
        schema.addStringField("strField", 15);

        LayoutBase layout = new Layout(schema);

        // Verify all fields have offsets
        assertDoesNotThrow(() -> layout.offset("intField"));
        assertDoesNotThrow(() -> layout.offset("doubleField"));
        assertDoesNotThrow(() -> layout.offset("boolField"));
        assertDoesNotThrow(() -> layout.offset("strField"));

        // Verify offsets are in order
        assertTrue(layout.offset("intField") < layout.offset("doubleField"));
        assertTrue(layout.offset("doubleField") < layout.offset("boolField"));
        assertTrue(layout.offset("boolField") < layout.offset("strField"));
    }

    @Test
    public void testEmptySchema() {
        SchemaBase schema = new Schema();
        LayoutBase layout = new Layout(schema);

        // Should just have the in-use flag
        assertEquals(1, layout.slotSize());
    }

    @Test
    public void testSingleIntField() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        LayoutBase layout = new Layout(schema);

        // 1 byte for flag + 4 bytes for int
        assertEquals(1 + Integer.BYTES, layout.slotSize());
    }

    @Test
    public void testSingleBooleanField() {
        SchemaBase schema = new Schema();
        schema.addBooleanField("flag");

        LayoutBase layout = new Layout(schema);

        // 1 byte for in-use flag + 1 byte for boolean
        assertEquals(2, layout.slotSize());
    }

    @Test
    public void testSingleDoubleField() {
        SchemaBase schema = new Schema();
        schema.addDoubleField("value");

        LayoutBase layout = new Layout(schema);

        // 1 byte for flag + 8 bytes for double
        assertEquals(1 + Double.BYTES, layout.slotSize());
    }

    @Test
    public void testSingleStringField() {
        SchemaBase schema = new Schema();
        schema.addStringField("name", 30);

        LayoutBase layout = new Layout(schema);

        // 1 byte for flag + (4 + 30) for VARCHAR(30)
        assertEquals(1 + Integer.BYTES + 30, layout.slotSize());
    }

    @Test
    public void testFieldOrderPreservation() {
        SchemaBase schema = new Schema();
        schema.addIntField("first");
        schema.addIntField("second");
        schema.addIntField("third");

        LayoutBase layout = new Layout(schema);

        int offset1 = layout.offset("first");
        int offset2 = layout.offset("second");
        int offset3 = layout.offset("third");

        assertTrue(offset1 < offset2);
        assertTrue(offset2 < offset3);

        // Each int field should be exactly Integer.BYTES apart
        assertEquals(Integer.BYTES, offset2 - offset1);
        assertEquals(Integer.BYTES, offset3 - offset2);
    }

    @Test
    public void testLargeSchema() {
        SchemaBase schema = new Schema();
        for (int i = 0; i < 20; i++) {
            schema.addIntField("field" + i);
        }

        LayoutBase layout = new Layout(schema);

        // Should have 1 byte for flag + 20 * 4 bytes for ints
        assertEquals(1 + 20 * Integer.BYTES, layout.slotSize());
    }

    @Test
    public void testPreCalculatedOffsetsAreUsed() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addIntField("value");

        Map<String, Integer> customOffsets = new HashMap<>();
        customOffsets.put("id", 10);
        customOffsets.put("value", 20);
        int customSlotSize = 100;

        LayoutBase layout = new Layout(schema, customOffsets, customSlotSize);

        assertEquals(10, layout.offset("id"));
        assertEquals(20, layout.offset("value"));
        assertEquals(100, layout.slotSize());
    }

    @Test
    public void testLengthAndOffsetCalculations(){
        final SchemaBase schema = new Schema();
        final String fieldA = "A";
        final String fieldB = "B";
        final int logicalLengthOfFieldB = 9;
        schema.addIntField(fieldA);
        schema.addStringField(fieldB, logicalLengthOfFieldB);

        final LayoutBase layout = new Layout(schema);
        System.out.println(layout);

        assertEquals(18, layout.slotSize());
        assertEquals(Types.INTEGER, schema.type(fieldA));
        assertEquals(Types.VARCHAR, schema.type(fieldB));
        assertEquals(logicalLengthOfFieldB, schema.length(fieldB));
        assertEquals(1, layout.offset(fieldA)); // 1 byte for in-use flag
        assertEquals(5, layout.offset(fieldB)); // 1 + 4 bytes for
    }
}

