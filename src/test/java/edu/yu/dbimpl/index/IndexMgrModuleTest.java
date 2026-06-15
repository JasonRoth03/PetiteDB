package edu.yu.dbimpl.index;

import edu.yu.dbimpl.buffer.BufferMgr;
import edu.yu.dbimpl.buffer.BufferMgrBase;
import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.file.FileMgr;
import edu.yu.dbimpl.file.FileMgrBase;
import edu.yu.dbimpl.log.LogMgr;
import edu.yu.dbimpl.log.LogMgrBase;
import edu.yu.dbimpl.metadata.TableMgr;
import edu.yu.dbimpl.metadata.TableMgrBase;
import edu.yu.dbimpl.query.Datum;
import edu.yu.dbimpl.query.DatumBase;
import edu.yu.dbimpl.record.LayoutBase;
import edu.yu.dbimpl.record.RID;
import edu.yu.dbimpl.record.Schema;
import edu.yu.dbimpl.record.SchemaBase;
import edu.yu.dbimpl.record.TableScan;
import edu.yu.dbimpl.record.TableScanBase;
import edu.yu.dbimpl.tx.TxBase;
import edu.yu.dbimpl.tx.TxMgr;
import edu.yu.dbimpl.tx.TxMgrBase;
import edu.yu.dbimpl.tx.concurrency.LockTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;
import static edu.yu.dbimpl.index.IndexMgrBase.IndexType.STATIC_HASH;

/** Integration tests for IndexMgr and StaticHashIndex. */
public class IndexMgrModuleTest {

    @TempDir
    File tempDir;

    private static final int BLOCK_SIZE = 400;
    private static final int BUFFER_SIZE = 32;
    private static final int MAX_WAIT = 10_000;

    private FileMgrBase fm;
    private LogMgrBase lm;
    private BufferMgrBase bm;
    private TxMgrBase txMgr;

    @BeforeEach
    public void setUp() {
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);
        // ensure clean global lock table for each test run
        LockTable.getInstance().reset();

        fm = new FileMgr(tempDir, BLOCK_SIZE);
        lm = new LogMgr(fm, "testlog");
        bm = new BufferMgr(fm, lm, BUFFER_SIZE, MAX_WAIT);
        txMgr = new TxMgr(fm, lm, bm, MAX_WAIT);
    }

    @AfterEach
    public void tearDown() {
        // ensure any lingering locks from test threads are cleared
        if (txMgr != null) {
            txMgr.resetAllLockState();
        }
    }

    @Test
    public void metadataPersistsAcrossRestart() {
        TxBase tx = txMgr.newTx();
        TableMgrBase tableMgr = new TableMgr(tx);
        IndexMgr indexMgr = new IndexMgr(tx, tableMgr);

        SchemaBase schema = new Schema();
        schema.addStringField("name", 20);
        schema.addDoubleField("gpa");
        LayoutBase layout = tableMgr.createTable("students", schema, tx);

        int id = indexMgr.persistIndexDescriptor(tx, "students", "name", STATIC_HASH);
        assertEquals(Set.of(id), indexMgr.indexIds(tx, "students"));
        assertNotNull(indexMgr.get(tx, id));
        tx.commit();

        // reopen with startup=false to simulate restart without wiping files
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "false");
        DBConfiguration.INSTANCE.get().setConfiguration(props);
        FileMgrBase fm2 = new FileMgr(tempDir, BLOCK_SIZE);
        LogMgrBase lm2 = new LogMgr(fm2, "testlog");
        BufferMgrBase bm2 = new BufferMgr(fm2, lm2, BUFFER_SIZE, MAX_WAIT);
        TxMgrBase txMgr2 = new TxMgr(fm2, lm2, bm2, MAX_WAIT);

        TxBase tx2 = txMgr2.newTx();
        TableMgrBase tableMgr2 = new TableMgr(tx2);
        IndexMgr indexMgr2 = new IndexMgr(tx2, tableMgr2);
        assertEquals(Set.of(id), indexMgr2.indexIds(tx2, "students"));
        IndexDescriptorBase descriptor = indexMgr2.get(tx2, id);
        assertNotNull(descriptor);
        assertEquals("students", descriptor.getTableName());
        assertEquals("name", descriptor.getFieldName());
        tx2.commit();
    }

    @Test
    public void crudIntegrationWithIndex() {
        TxBase tx = txMgr.newTx();
        TableMgrBase tableMgr = new TableMgr(tx);
        IndexMgr indexMgr = new IndexMgr(tx, tableMgr);

        SchemaBase schema = new Schema();
        schema.addStringField("name", 20);
        schema.addDoubleField("gpa");
        LayoutBase layout = tableMgr.createTable("students", schema, tx);
        int id = indexMgr.persistIndexDescriptor(tx, "students", "name", STATIC_HASH);
        IndexBase index = indexMgr.instantiate(tx, id);
        TableScanBase ts = new TableScan(tx, "students", layout);

        // insert two rows and index them
        insert(ts, index, "alice", 3.7);
        insert(ts, index, "bob", 3.1);
        ts.close();
        index.close();
        tx.commit();

        // new tx, query via index
        TxBase tx2 = txMgr.newTx();
        TableScanBase ts2 = new TableScan(tx2, "students", layout);
        IndexBase index2 = indexMgr.instantiate(tx2, id);

        DatumBase key = new Datum("alice");
        index2.beforeFirst(key);
        assertTrue(index2.next());
        RID rid = index2.getRID();
        ts2.moveToRid(rid);
        assertEquals(3.7, ts2.getDouble("gpa"), 0.0001);
        assertFalse(index2.next());

        ts2.close();
        index2.close();
        tx2.commit();
    }

    @Test
    public void persistIndexDescriptorIsThreadSafe() throws Exception {
        TxBase tx = txMgr.newTx();
        TableMgrBase tableMgr = new TableMgr(tx);
        IndexMgr indexMgr = new IndexMgr(tx, tableMgr);

        SchemaBase schema = new Schema();
        schema.addStringField("name", 20);
        LayoutBase layout = tableMgr.createTable("students", schema, tx);
        tx.commit();

        ExecutorService pool = Executors.newFixedThreadPool(4);
        CountDownLatch start = new CountDownLatch(1);
        Set<Future<Integer>> futures = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                TxBase t = txMgr.newTx();
                try {
                    int res = indexMgr.persistIndexDescriptor(t, "students", "name", STATIC_HASH);
                    t.commit();
                    return res;
                } finally {
                    // rollback if not already committed due to exception
                    if (t.getStatus() == TxBase.Status.ACTIVE) {
                        t.rollback();
                    }
                }
            }));
        }
        start.countDown();
        Set<Integer> ids = new HashSet<>();
        for (Future<Integer> f : futures) {
            ids.add(f.get());
        }
        pool.shutdown();

        TxBase checkTx = txMgr.newTx();
        Set<Integer> catalogIds = indexMgr.indexIds(checkTx, "students");
        checkTx.commit();

        assertEquals(1, ids.size(), "all threads should see the same id");
        assertEquals(1, catalogIds.size(), "catalog should contain one row");
    }

    private void insert(TableScanBase ts, IndexBase index, String name, double gpa) {
        ts.insert();
        ts.setString("name", name);
        ts.setDouble("gpa", gpa);
        RID rid = ts.getRid();
        index.insert(new Datum(name), rid);
    }
}

