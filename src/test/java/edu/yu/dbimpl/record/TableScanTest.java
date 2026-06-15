package edu.yu.dbimpl.record;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import edu.yu.dbimpl.file.*;
import edu.yu.dbimpl.tx.*;
import edu.yu.dbimpl.log.*;
import edu.yu.dbimpl.buffer.*;
import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.query.*;

import java.io.File;
import java.sql.Types;
import java.util.Properties;

/** Test class for TableScan implementation.
 *
 * @author Jason Roth
 */
public class TableScanTest {

    @TempDir
    File tempDir;

    private FileMgr fm;
    private LogMgr lm;
    private BufferMgr bm;
    private TxMgr txMgr;

    @BeforeEach
    public void setUp() {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "false");
        DBConfiguration.INSTANCE.setConfiguration(props);

        fm = new FileMgr(tempDir, 400);
        lm = new LogMgr(fm, "testlog");
        bm = new BufferMgr(fm, lm, 8, 10000);
        txMgr = new TxMgr(fm, lm, bm, 10000);
    }

    @AfterEach
    public void tearDown() {
        // No shutdown method needed
    }

    @Test
    public void testConstructor() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        assertNotNull(ts);
        assertTrue(ts.getTableFileName().endsWith(".tbl"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testConstructorWithNullParameters() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();

        assertThrows(IllegalArgumentException.class, () -> new TableScan(null, "test", layout));
        assertThrows(IllegalArgumentException.class, () -> new TableScan(tx, null, layout));
        assertThrows(IllegalArgumentException.class, () -> new TableScan(tx, "", layout));
        assertThrows(IllegalArgumentException.class, () -> new TableScan(tx, "test", null));

        tx.commit();
    }

    @Test
    public void testBeforeFirstAndNext() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.beforeFirst();
        assertFalse(ts.next()); // Empty table

        ts.close();
        tx.commit();
    }

    @Test
    public void testInsertAndRetrieve() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("id", 1);
        ts.setString("name", "Alice");

        ts.beforeFirst();
        assertTrue(ts.next());
        assertEquals(1, ts.getInt("id"));
        assertEquals("Alice", ts.getString("name"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testMultipleInserts() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        for (int i = 1; i <= 5; i++) {
            ts.insert();
            ts.setInt("id", i);
        }

        ts.beforeFirst();
        int count = 0;
        while (ts.next()) {
            count++;
        }
        assertEquals(5, count);

        ts.close();
        tx.commit();
    }

    @Test
    public void testGetVal() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("id", 42);
        ts.setString("name", "Test");

        DatumBase idVal = ts.getVal("id");
        DatumBase nameVal = ts.getVal("name");

        assertEquals(42, idVal.asInt());
        assertEquals("Test", nameVal.asString());
        assertEquals(Types.INTEGER, idVal.getSQLType());
        assertEquals(Types.VARCHAR, nameVal.getSQLType());

        ts.close();
        tx.commit();
    }

    @Test
    public void testSetVal() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setVal("id", new Datum(100));
        ts.setVal("name", new Datum("Value"));

        assertEquals(100, ts.getInt("id"));
        assertEquals("Value", ts.getString("name"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testDelete() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("id", 1);
        ts.insert();
        ts.setInt("id", 2);

        ts.beforeFirst();
        assertTrue(ts.next());
        ts.delete();

        ts.beforeFirst();
        int count = 0;
        while (ts.next()) {
            count++;
        }
        assertEquals(1, count);

        ts.close();
        tx.commit();
    }

    @Test
    public void testGetRid() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("id", 42);

        RID rid = ts.getRid();
        assertNotNull(rid);
        assertTrue(rid.blockNumber() >= 0);
        assertTrue(rid.slot() >= 0);

        ts.close();
        tx.commit();
    }

    @Test
    public void testMoveToRid() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("id", 1);
        RID rid1 = ts.getRid();

        ts.insert();
        ts.setInt("id", 2);

        ts.moveToRid(rid1);
        assertEquals(1, ts.getInt("id"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testHasField() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        assertTrue(ts.hasField("id"));
        assertTrue(ts.hasField("name"));
        assertFalse(ts.hasField("nonexistent"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testGetType() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        schema.addBooleanField("active");
        schema.addDoubleField("price");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        assertEquals(Types.INTEGER, ts.getType("id"));
        assertEquals(Types.VARCHAR, ts.getType("name"));
        assertEquals(Types.BOOLEAN, ts.getType("active"));
        assertEquals(Types.DOUBLE, ts.getType("price"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testGetOnInvalidPositionThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        assertThrows(IllegalStateException.class, () -> ts.getInt("id"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testSetOnInvalidPositionThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        assertThrows(IllegalStateException.class, () -> ts.setInt("id", 42));

        ts.close();
        tx.commit();
    }

    @Test
    public void testAllDataTypes() {
        SchemaBase schema = new Schema();
        schema.addIntField("intVal");
        schema.addStringField("strVal", 30);
        schema.addBooleanField("boolVal");
        schema.addDoubleField("dblVal");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("intVal", 123);
        ts.setString("strVal", "Hello");
        ts.setBoolean("boolVal", true);
        ts.setDouble("dblVal", 45.67);

        ts.beforeFirst();
        assertTrue(ts.next());
        assertEquals(123, ts.getInt("intVal"));
        assertEquals("Hello", ts.getString("strVal"));
        assertTrue(ts.getBoolean("boolVal"));
        assertEquals(45.67, ts.getDouble("dblVal"), 0.001);

        ts.close();
        tx.commit();
    }

    @Test
    public void testUpdateRecord() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();
        ts.setInt("id", 1);
        ts.setString("name", "Original");

        ts.beforeFirst();
        assertTrue(ts.next());
        ts.setString("name", "Updated");

        ts.beforeFirst();
        assertTrue(ts.next());
        assertEquals("Updated", ts.getString("name"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testScanMultipleRecords() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        String[] names = {"Alice", "Bob", "Charlie", "David", "Eve"};
        for (int i = 0; i < names.length; i++) {
            ts.insert();
            ts.setInt("id", i + 1);
            ts.setString("name", names[i]);
        }

        ts.beforeFirst();
        int count = 0;
        while (ts.next()) {
            count++;
            assertTrue(ts.getInt("id") >= 1 && ts.getInt("id") <= 5);
        }
        assertEquals(5, count);

        ts.close();
        tx.commit();
    }

    @Test
    public void testMoveToRidNullThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        assertThrows(IllegalArgumentException.class, () -> ts.moveToRid(null));

        ts.close();
        tx.commit();
    }

    @Test
    public void testSetValWithWrongTypeThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "test_table", layout);

        ts.insert();

        assertThrows(IllegalArgumentException.class, () -> ts.setVal("id", new Datum("not an int")));
        assertThrows(IllegalArgumentException.class, () -> ts.setVal("name", new Datum(42)));

        ts.close();
        tx.commit();
    }

    @Test
    public void testMultipleScansOnSameTable() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx1 = txMgr.newTx();
        TableScanBase ts1 = new TableScan(tx1, "test_table", layout);

        ts1.insert();
        ts1.setInt("id", 1);
        ts1.close();
        tx1.commit();

        TxBase tx2 = txMgr.newTx();
        TableScanBase ts2 = new TableScan(tx2, "test_table", layout);

        ts2.beforeFirst();
        assertTrue(ts2.next());
        assertEquals(1, ts2.getInt("id"));

        ts2.close();
        tx2.commit();
    }

    @Test
    public void testTableFileName() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts = new TableScan(tx, "my_table", layout);

        String fileName = ts.getTableFileName();
        assertTrue(fileName.contains("my_table"));
        assertTrue(fileName.endsWith(".tbl"));

        ts.close();
        tx.commit();
    }

    @Test
    public void testTwoTableScansSameTxUnpinThrows() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        TableScanBase ts1 = new TableScan(tx, "shared_table", layout);
        TableScanBase ts2 = new TableScan(tx, "shared_table", layout);

        // With idempotent pin/unpin semantics, both closes should succeed
        assertDoesNotThrow(() -> {
            ts1.close();
            ts2.close();
        });

        tx.commit();
    }
}
