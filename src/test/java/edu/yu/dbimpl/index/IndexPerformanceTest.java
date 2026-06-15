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
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;

import static edu.yu.dbimpl.index.IndexMgrBase.IndexType.STATIC_HASH;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Micro-benchmark style test to compare indexed vs non-indexed performance. */
public class IndexPerformanceTest {

    @TempDir
    File tempDir;

    private static final int BLOCK_SIZE = 400;
    private static final int BUFFER_SIZE = 64;
    private static final int MAX_WAIT = 10_000;

    @Test
    public void indexGreatlySpeedsLookupsEvenIfInsertsCostMore() {
        // reduce noise and speed up: quieter logging and fewer rows
        quietFileLogging();

        SchemaBase schema = new Schema();
        schema.addStringField("name", 40);
        schema.addStringField("bio", 200);
        schema.addDoubleField("gpa");

        int recordCount = 1333;
        int lookupCount = 1000;

        // Non-index environment
        PerfRun nonIndexed = runScenario("nonindexed", schema, recordCount, lookupCount, false);

        // Indexed environment
        PerfRun indexed = runScenario("indexed", schema, recordCount, lookupCount, true);

        // Expect inserts with index to cost noticeably more (index maintenance)
        assertTrue(indexed.insertNanos > nonIndexed.insertNanos * 1.4,
            "Insert with index should be slower due to index maintenance");

        // Expect lookups with index to be significantly faster than full scans
        assertTrue(indexed.lookupNanos < nonIndexed.lookupNanos * 0.6,
            "Indexed lookups should be much faster than table scans");
    }

    private void quietFileLogging() {
        Configurator.setLevel("edu.yu.dbimpl.file.FileMgr", Level.WARN);
        Configurator.setLevel("edu.yu.dbimpl.tx.Tx", Level.WARN);
    }

    private PerfRun runScenario(String label, SchemaBase schema, int recordCount, int lookupCount, boolean withIndex) {
        // fresh DB per scenario to avoid cross-contamination
        Properties props = new Properties();
        props.setProperty(DBConfiguration.DB_STARTUP, "true");
        DBConfiguration.INSTANCE.get().setConfiguration(props);
        LockTable.getInstance().reset();

        File dbDir = new File(tempDir, label);
        FileMgrBase fm = new FileMgr(dbDir, BLOCK_SIZE);
        LogMgrBase lm = new LogMgr(fm, "testlog");
        BufferMgrBase bm = new BufferMgr(fm, lm, BUFFER_SIZE, MAX_WAIT);
        TxMgrBase txMgr = new TxMgr(fm, lm, bm, MAX_WAIT);

        TxBase tx = txMgr.newTx();
        TableMgrBase tableMgr = new TableMgr(tx);
        LayoutBase layout = tableMgr.createTable("students", schema, tx);

        IndexMgr indexMgr = new IndexMgr(tx, tableMgr);
        IndexBase index = null;
        int indexId = -1;
        if (withIndex) {
            indexId = indexMgr.persistIndexDescriptor(tx, "students", "name", STATIC_HASH);
            index = indexMgr.instantiate(tx, indexId);
        }

        TableScanBase ts = new TableScan(tx, "students", layout);

        List<String> names = new ArrayList<>(recordCount);
        for (int i = 0; i < recordCount; i++) {
            names.add("name_" + i);
        }

        long insertStart = System.nanoTime();
        for (int i = 0; i < recordCount; i++) {
            ts.insert();
            ts.setString("name", names.get(i));
            ts.setString("bio", randomBio());
            ts.setDouble("gpa", 2.0 + (i % 30) * 0.1);
            RID rid = ts.getRid();
            if (withIndex) {
                index.insert(new Datum(names.get(i)), rid);
            }
        }
        long insertNanos = System.nanoTime() - insertStart;

        ts.close();
        if (index != null) {
            index.close();
        }
        tx.commit();

        // New tx for lookup phase to avoid buffering bias
        TxBase readTx = txMgr.newTx();
        TableScanBase readScan = new TableScan(readTx, "students", layout);
        IndexBase readIndex = null;
        if (withIndex) {
            readIndex = indexMgr.instantiate(readTx, indexId);
        }

        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        long lookupStart = System.nanoTime();
        for (int i = 0; i < lookupCount; i++) {
            String target = names.get(rnd.nextInt(recordCount));
            if (withIndex) {
                DatumBase key = new Datum(target);
                readIndex.beforeFirst(key);
                if (readIndex.next()) {
                    RID rid = readIndex.getRID();
                    readScan.moveToRid(rid);
                    readScan.getString("bio"); // touch payload
                }
            } else {
                readScan.beforeFirst();
                while (readScan.next()) {
                    if (target.equals(readScan.getString("name"))) {
                        readScan.getString("bio");
                        break;
                    }
                }
            }
        }
        long lookupNanos = System.nanoTime() - lookupStart;

        readScan.close();
        if (readIndex != null) {
            readIndex.close();
        }
        readTx.commit();

        return new PerfRun(insertNanos, lookupNanos);
    }

    private String randomBio() {
        // produce ~100-150 chars to inflate record size
        String alphabet = "abcdefghijklmnopqrstuvwxyz";
        StringBuilder sb = new StringBuilder();
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        int len = 120 + rnd.nextInt(40);
        for (int i = 0; i < len; i++) {
            sb.append(alphabet.charAt(rnd.nextInt(alphabet.length())));
        }
        return sb.toString();
    }

    private record PerfRun(long insertNanos, long lookupNanos) {}
}
