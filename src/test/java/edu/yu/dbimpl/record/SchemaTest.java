package edu.yu.dbimpl.record;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

import java.sql.Types;
import java.util.List;

/** Test class for Schema implementation.
 *
 * @author Jason Roth
 */
public class SchemaTest {

    @Test
    public void testNoArgConstructor() {
        SchemaBase schema = new Schema();
        assertNotNull(schema);
        assertTrue(schema.fields().isEmpty());
    }

    @Test
    public void testAddIntField() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        assertTrue(schema.hasField("id"));
        assertEquals(Types.INTEGER, schema.type("id"));
        assertEquals(Integer.BYTES, schema.length("id"));
    }

    @Test
    public void testAddBooleanField() {
        SchemaBase schema = new Schema();
        schema.addBooleanField("active");

        assertTrue(schema.hasField("active"));
        assertEquals(Types.BOOLEAN, schema.type("active"));
        assertEquals(1, schema.length("active"));
    }

    @Test
    public void testAddDoubleField() {
        SchemaBase schema = new Schema();
        schema.addDoubleField("price");

        assertTrue(schema.hasField("price"));
        assertEquals(Types.DOUBLE, schema.type("price"));
        assertEquals(Double.BYTES, schema.length("price"));
    }

    @Test
    public void testAddStringField() {
        SchemaBase schema = new Schema();
        schema.addStringField("name", 50);

        assertTrue(schema.hasField("name"));
        assertEquals(Types.VARCHAR, schema.type("name"));
        assertEquals(50, schema.length("name"));
    }

    @Test
    public void testAddField() {
        SchemaBase schema = new Schema();
        schema.addField("custom", Types.INTEGER, 0);

        assertTrue(schema.hasField("custom"));
        assertEquals(Types.INTEGER, schema.type("custom"));
    }

    @Test
    public void testAddFieldInvalidName() {
        SchemaBase schema = new Schema();
        assertThrows(IllegalArgumentException.class, () -> schema.addField(null, Types.INTEGER, 0));
        assertThrows(IllegalArgumentException.class, () -> schema.addField("", Types.INTEGER, 0));
        assertThrows(IllegalArgumentException.class, () -> schema.addField("  ", Types.INTEGER, 0));
    }

    @Test
    public void testAddStringFieldInvalidLength() {
        SchemaBase schema = new Schema();
        assertThrows(IllegalArgumentException.class, () -> schema.addStringField("name", 0));
        assertThrows(IllegalArgumentException.class, () -> schema.addStringField("name", -1));
    }

    @Test
    public void testFieldsInOrder() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 50);
        schema.addBooleanField("active");

        List<String> fields = schema.fields();
        assertEquals(3, fields.size());
        assertEquals("id", fields.get(0));
        assertEquals("name", fields.get(1));
        assertEquals("active", fields.get(2));
    }

    @Test
    public void testHasField() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        assertTrue(schema.hasField("id"));
        assertFalse(schema.hasField("name"));
        assertFalse(schema.hasField(null));
    }

    @Test
    public void testTypeOnNonExistentField() {
        SchemaBase schema = new Schema();
        assertThrows(IllegalArgumentException.class, () -> schema.type("nonexistent"));
    }

    @Test
    public void testLengthOnNonExistentField() {
        SchemaBase schema = new Schema();
        assertThrows(IllegalArgumentException.class, () -> schema.length("nonexistent"));
    }

    @Test
    public void testAddFromOtherSchema() {
        SchemaBase schema1 = new Schema();
        schema1.addIntField("id");
        schema1.addStringField("name", 50);

        SchemaBase schema2 = new Schema();
        schema2.add("id", schema1);

        assertTrue(schema2.hasField("id"));
        assertEquals(Types.INTEGER, schema2.type("id"));
    }

    @Test
    public void testAddFromOtherSchemaInvalidField() {
        SchemaBase schema1 = new Schema();
        schema1.addIntField("id");

        SchemaBase schema2 = new Schema();
        assertThrows(IllegalArgumentException.class, () -> schema2.add("name", schema1));
    }

    @Test
    public void testAddAll() {
        SchemaBase schema1 = new Schema();
        schema1.addIntField("id");
        schema1.addStringField("name", 50);
        schema1.addBooleanField("active");

        SchemaBase schema2 = new Schema();
        schema2.addAll(schema1);

        assertEquals(3, schema2.fields().size());
        assertTrue(schema2.hasField("id"));
        assertTrue(schema2.hasField("name"));
        assertTrue(schema2.hasField("active"));
    }

    @Test
    public void testAddAllNull() {
        SchemaBase schema = new Schema();
        assertThrows(IllegalArgumentException.class, () -> schema.addAll(null));
    }

    @Test
    public void testOverwriteField() {
        SchemaBase schema = new Schema();
        schema.addIntField("value");
        assertEquals(Types.INTEGER, schema.type("value"));

        // Override with different type
        schema.addStringField("value", 20);
        assertEquals(Types.VARCHAR, schema.type("value"));
        assertEquals(20, schema.length("value"));

        // Should still have only one field named "value"
        List<String> fields = schema.fields();
        long count = fields.stream().filter(f -> f.equals("value")).count();
        assertEquals(1, count);
    }

    @Test
    public void testFieldsReturnsCopy() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");

        List<String> fields1 = schema.fields();
        List<String> fields2 = schema.fields();

        assertNotSame(fields1, fields2);
        assertEquals(fields1, fields2);
    }

    @Test
    public void testComplexSchema() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("firstName", 30);
        schema.addStringField("lastName", 30);
        schema.addIntField("age");
        schema.addDoubleField("salary");
        schema.addBooleanField("active");

        assertEquals(6, schema.fields().size());
        assertEquals(Types.INTEGER, schema.type("id"));
        assertEquals(Types.VARCHAR, schema.type("firstName"));
        assertEquals(30, schema.length("firstName"));
        assertEquals(Types.DOUBLE, schema.type("salary"));
        assertEquals(Types.BOOLEAN, schema.type("active"));
    }

    @Test
    public void testMergeSchemas() {
        SchemaBase schema1 = new Schema();
        schema1.addIntField("id");
        schema1.addStringField("name", 50);

        SchemaBase schema2 = new Schema();
        schema2.addDoubleField("price");
        schema2.addBooleanField("inStock");

        SchemaBase combined = new Schema();
        combined.addAll(schema1);
        combined.addAll(schema2);

        assertEquals(4, combined.fields().size());
        assertTrue(combined.hasField("id"));
        assertTrue(combined.hasField("name"));
        assertTrue(combined.hasField("price"));
        assertTrue(combined.hasField("inStock"));
    }
}

