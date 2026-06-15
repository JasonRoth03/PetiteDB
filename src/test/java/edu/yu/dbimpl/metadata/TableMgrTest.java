package edu.yu.dbimpl.metadata;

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
import edu.yu.dbimpl.record.*;

import java.io.File;
import java.sql.Types;
import java.util.Properties;

public class TableMgrTest {

    @TempDir
    File tempDir;

    private FileMgr fm;
    private LogMgr lm;
    private BufferMgr bm;
    private TxMgr txMgr;

    @BeforeEach
    public void setUp() {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.setConfiguration(props);

        fm = new FileMgr(tempDir, 400);
        lm = new LogMgr(fm, "testlog");
        bm = new BufferMgr(fm, lm, 8, 10000);
        txMgr = new TxMgr(fm, lm, bm, 10000);
    }

    @Test
    public void testCreateTableAndGetLayout() {
        TxBase tx = txMgr.newTx();
        TableMgr tm = new TableMgr(tx);

        SchemaBase schema = new Schema();
        schema.addIntField("A");
        schema.addStringField("B", 9);

        tm.createTable("MyTable", schema, tx);

        LayoutBase layout = tm.getLayout("MyTable", tx);
        assertNotNull(layout);
        assertEquals(2, layout.schema().fields().size());
        assertEquals(1, layout.offset("A")); // 1 byte for flag
        // int is 4 bytes.
        // B offset should be 1 + 4 = 5?
        // Wait, Layout implementation details.
        // Layout:
        // offset = 1
        // A: offset 1, length 4. next offset 5.
        // B: offset 5.

        assertEquals(5, layout.offset("B"));

        tx.commit();
    }

    @Test
    public void testCatalogTables() {
        TxBase tx = txMgr.newTx();
        TableMgr tm = new TableMgr(tx);

        LayoutBase tcatLayout = tm.getLayout("tblcat", tx);
        assertNotNull(tcatLayout);
        assertTrue(tcatLayout.schema().hasField("tblname"));
        assertTrue(tcatLayout.schema().hasField("slotsize"));

        LayoutBase fcatLayout = tm.getLayout("fldcat", tx);
        assertNotNull(fcatLayout);
        assertTrue(fcatLayout.schema().hasField("tblname"));
        assertTrue(fcatLayout.schema().hasField("fldname"));

        tx.commit();
    }

    @Test
    public void testReplace() {
        TxBase tx = txMgr.newTx();
        TableMgr tm = new TableMgr(tx);

        SchemaBase schema = new Schema();
        schema.addIntField("A");
        tm.createTable("MyTable", schema, tx);

        SchemaBase newSchema = new Schema();
        newSchema.addIntField("B");
        tm.replace("MyTable", newSchema, tx);

        LayoutBase layout = tm.getLayout("MyTable", tx);
        assertNotNull(layout);
        assertTrue(layout.schema().hasField("B"));
        assertFalse(layout.schema().hasField("A"));

        tx.commit();
    }
}
