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

import java.io.File;
import java.sql.Types;
import java.util.Properties;

/** Test class for RecordPage implementation.
 *
 * @author Jason Roth
 */
public class RecordPageTest {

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
        BlockIdBase blk = tx.append("testfile");

        RecordPageBase rp = new RecordPage(tx, blk, layout);
        assertNotNull(rp);
        assertEquals(blk, rp.block());

        tx.commit();
    }

    @Test
    public void testConstructorWithNullParameters() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");

        assertThrows(IllegalArgumentException.class, () -> new RecordPage(null, blk, layout));
        assertThrows(IllegalArgumentException.class, () -> new RecordPage(tx, null, layout));
        assertThrows(IllegalArgumentException.class, () -> new RecordPage(tx, blk, null));

        tx.commit();
    }

    @Test
    public void testFormat() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 10);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);

        rp.format();

        // After format, all slots should be empty
        assertEquals(-1, rp.nextAfter(RecordPageBase.BEFORE_FIRST_SLOT));

        tx.commit();
    }

    @Test
    public void testInsertAfter() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        assertTrue(slot >= 0);

        tx.commit();
    }

    @Test
    public void testSetAndGetInt() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        rp.setInt(slot, "id", 42);
        assertEquals(42, rp.getInt(slot, "id"));

        tx.commit();
    }

    @Test
    public void testSetAndGetString() {
        SchemaBase schema = new Schema();
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        rp.setString(slot, "name", "John");
        assertEquals("John", rp.getString(slot, "name"));

        tx.commit();
    }

    @Test
    public void testSetAndGetBoolean() {
        SchemaBase schema = new Schema();
        schema.addBooleanField("active");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        rp.setBoolean(slot, "active", true);
        assertTrue(rp.getBoolean(slot, "active"));

        tx.commit();
    }

    @Test
    public void testSetAndGetDouble() {
        SchemaBase schema = new Schema();
        schema.addDoubleField("price");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        rp.setDouble(slot, "price", 99.99);
        assertEquals(99.99, rp.getDouble(slot, "price"), 0.001);

        tx.commit();
    }

    @Test
    public void testGetOnEmptySlotThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        assertThrows(IllegalStateException.class, () -> rp.getInt(0, "id"));

        tx.commit();
    }

    @Test
    public void testSetOnEmptySlotThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        assertThrows(IllegalStateException.class, () -> rp.setInt(0, "id", 42));

        tx.commit();
    }

    @Test
    public void testDeleteOnEmptySlotThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        assertThrows(IllegalStateException.class, () -> rp.delete(0));

        tx.commit();
    }

    @Test
    public void testDelete() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        rp.setInt(slot, "id", 42);

        rp.delete(slot);

        // After delete, slot should not be found by nextAfter
        assertEquals(-1, rp.nextAfter(RecordPageBase.BEFORE_FIRST_SLOT));

        tx.commit();
    }

    @Test
    public void testNextAfter() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot1 = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        int slot2 = rp.insertAfter(slot1);

        int found = rp.nextAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        assertEquals(slot1, found);

        found = rp.nextAfter(found);
        assertEquals(slot2, found);

        tx.commit();
    }

    @Test
    public void testMultipleFields() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        schema.addBooleanField("active");
        schema.addDoubleField("price");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        rp.setInt(slot, "id", 1);
        rp.setString(slot, "name", "Test");
        rp.setBoolean(slot, "active", true);
        rp.setDouble(slot, "price", 19.99);

        assertEquals(1, rp.getInt(slot, "id"));
        assertEquals("Test", rp.getString(slot, "name"));
        assertTrue(rp.getBoolean(slot, "active"));
        assertEquals(19.99, rp.getDouble(slot, "price"), 0.001);

        tx.commit();
    }

    @Test
    public void testWrongFieldTypeThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        schema.addStringField("name", 20);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);

        assertThrows(IllegalArgumentException.class, () -> rp.getInt(slot, "name"));
        assertThrows(IllegalArgumentException.class, () -> rp.getString(slot, "id"));

        tx.commit();
    }

    @Test
    public void testNonExistentFieldThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);

        assertThrows(IllegalArgumentException.class, () -> rp.getInt(slot, "nonexistent"));

        tx.commit();
    }

    @Test
    public void testNegativeSlotThrowsException() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        assertThrows(IllegalArgumentException.class, () -> rp.getInt(-1, "id"));
        assertThrows(IllegalArgumentException.class, () -> rp.setInt(-1, "id", 42));
        assertThrows(IllegalArgumentException.class, () -> rp.delete(-1));

        tx.commit();
    }

    @Test
    public void testStringTooLongThrowsException() {
        SchemaBase schema = new Schema();
        schema.addStringField("name", 5);
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);

        assertThrows(IllegalArgumentException.class, () -> rp.setString(slot, "name", "TooLongString"));

        tx.commit();
    }

    @Test
    public void testMultipleSlots() {
        SchemaBase schema = new Schema();
        schema.addIntField("id");
        LayoutBase layout = new Layout(schema);

        TxBase tx = txMgr.newTx();
        BlockIdBase blk = tx.append("testfile");
        RecordPageBase rp = new RecordPage(tx, blk, layout);
        rp.format();

        int slot1 = rp.insertAfter(RecordPageBase.BEFORE_FIRST_SLOT);
        int slot2 = rp.insertAfter(slot1);
        int slot3 = rp.insertAfter(slot2);

        rp.setInt(slot1, "id", 1);
        rp.setInt(slot2, "id", 2);
        rp.setInt(slot3, "id", 3);

        assertEquals(1, rp.getInt(slot1, "id"));
        assertEquals(2, rp.getInt(slot2, "id"));
        assertEquals(3, rp.getInt(slot3, "id"));

        tx.commit();
    }
}

