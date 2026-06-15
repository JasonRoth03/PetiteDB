package edu.yu.dbimpl.index;

import static edu.yu.dbimpl.index.IndexMgrBase.IndexType.STATIC_HASH;
import static org.junit.jupiter.api.Assertions.*;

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
import java.io.File;
import java.util.Properties;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Correctness tests for StaticHashIndex. */
class StaticHashIndexCorrectnessTest {

  @TempDir
  File tempDir;

  private static final int BLOCK_SIZE = 400;
  private static final int BUFFER_SIZE = 32;
  private static final int MAX_WAIT = 10_000;
  private static final int BUCKETS = 5;

  private TxMgrBase txMgr;

  @BeforeEach
  void setUp() {
    Properties props = new Properties();
    props.setProperty(DBConfiguration.DB_STARTUP, "true");
    props.setProperty(DBConfiguration.N_STATIC_HASH_BUCKETS, String.valueOf(BUCKETS));
    DBConfiguration.INSTANCE.get().setConfiguration(props);
    LockTable.getInstance().reset();

    FileMgrBase fm = new FileMgr(tempDir, BLOCK_SIZE);
    LogMgrBase lm = new LogMgr(fm, "testlog");
    BufferMgrBase bm = new BufferMgr(fm, lm, BUFFER_SIZE, MAX_WAIT);
    txMgr = new TxMgr(fm, lm, bm, MAX_WAIT);
  }

  @AfterEach
  void tearDown() {
    if (txMgr != null) {
      txMgr.resetAllLockState();
    }
  }

  @Test
  void requiresBeforeFirstKey() {
    TestEnv env = env();
    assertThrows(IllegalStateException.class, env.index::next);
    assertThrows(IllegalArgumentException.class, () -> env.index.beforeFirst(null));
    env.closeAll();
  }

  @Test
  void insertAndLookupSingle() {
    TestEnv env = env();
    RID rid = env.insertRow(new Datum(7));

    env.index.beforeFirst(new Datum(7));
    assertTrue(env.index.next());
    assertEquals(rid, env.index.getRID());
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void multipleMatchesIterateAll() {
    TestEnv env = env();
    RID rid1 = env.insertRow(new Datum(10));
    RID rid2 = env.insertRow(new Datum(10));

    env.index.beforeFirst(new Datum(10));
    assertTrue(env.index.next());
    RID first = env.index.getRID();
    assertTrue(env.index.next());
    RID second = env.index.getRID();
    assertFalse(env.index.next());
    assertTrue(Set.of(first, second).contains(rid1));
    assertTrue(Set.of(first, second).contains(rid2));

    env.closeAll();
  }

  @Test
  void switchingSearchKeysResetsCursor() {
    TestEnv env = env();
    RID rid1 = env.insertRow(new Datum(1));
    RID rid2 = env.insertRow(new Datum(2));

    env.index.beforeFirst(new Datum(1));
    assertTrue(env.index.next());
    assertEquals(rid1, env.index.getRID());

    env.index.beforeFirst(new Datum(2));
    assertTrue(env.index.next());
    assertEquals(rid2, env.index.getRID());

    env.closeAll();
  }

  @Test
  void collisionBucketReturnsOnlyMatchingKey() {
    TestEnv env = env();
    // 1 and 4 hash to same bucket when bucketCount=5
    RID rid1 = env.insertRow(new Datum(1));
    env.insertRow(new Datum(4));

    env.index.beforeFirst(new Datum(1));
    assertTrue(env.index.next());
    assertEquals(rid1, env.index.getRID());
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void repeatedBeforeFirstRestartsIteration() {
    TestEnv env = env();
    env.insertRow(new Datum(8));

    env.index.beforeFirst(new Datum(8));
    assertTrue(env.index.next());
    assertFalse(env.index.next());

    env.index.beforeFirst(new Datum(8));
    assertTrue(env.index.next());
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void deleteRemovesOnlySpecifiedRid() {
    TestEnv env = env();
    DatumBase key = new Datum(3);
    RID rid1 = env.insertRow(key);
    RID rid2 = env.insertRow(key);

    env.index.delete(key, rid1);

    env.index.beforeFirst(key);
    assertTrue(env.index.next());
    assertEquals(rid2, env.index.getRID());
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void deleteAllClearsAcrossBuckets() {
    TestEnv env = env();
    env.insertRow(new Datum(1));
    env.insertRow(new Datum(2));

    env.index.deleteAll();

    env.index.beforeFirst(new Datum(1));
    assertFalse(env.index.next());
    env.index.beforeFirst(new Datum(2));
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void varcharLengthValidation() {
    TestEnv env = envWithVarchar();
    assertThrows(IllegalArgumentException.class, () -> env.index.beforeFirst(new Datum("toolong")));
    assertThrows(IllegalArgumentException.class, () -> env.index.insert(new Datum("toolong"), new RID(0, 0)));
    env.closeAll();
  }

  @Test
  void negativeHashKeyHandled() {
    TestEnv env = env();
    DatumBase key = new Datum(-7);
    RID rid = env.insertRow(key);

    env.index.beforeFirst(key);
    assertTrue(env.index.next());
    assertEquals(rid, env.index.getRID());
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void getRidAfterExhaustionThrows() {
    TestEnv env = env();
    env.insertRow(new Datum(1));

    env.index.beforeFirst(new Datum(1));
    assertTrue(env.index.next());
    assertFalse(env.index.next());
    assertThrows(IllegalStateException.class, env.index::getRID);

    env.closeAll();
  }

  @Test
  void deleteDuringScanLeavesOtherMatches() {
    TestEnv env = env();
    DatumBase key = new Datum(3);
    RID ridToDelete = env.insertRow(key);
    RID ridToKeep = env.insertRow(key);

    env.index.beforeFirst(key);
    assertTrue(env.index.next());
    env.index.delete(key, ridToDelete);

    assertTrue(env.index.next());
    assertEquals(ridToKeep, env.index.getRID());
    assertFalse(env.index.next());

    env.closeAll();
  }

  @Test
  void closeReopenStillOperates() {
    TestEnv env = env();
    RID rid = env.insertRow(new Datum(11));

    env.index.close();

    env.index.beforeFirst(new Datum(11));
    assertTrue(env.index.next());
    assertEquals(rid, env.index.getRID());

    env.closeAll();
  }

  private TestEnv env() {
    TxBase tx = txMgr.newTx();
    TableMgrBase tableMgr = new TableMgr(tx);
    IndexMgr indexMgr = new IndexMgr(tx, tableMgr);

    SchemaBase schema = new Schema();
    schema.addIntField("id");
    LayoutBase layout = tableMgr.createTable("users", schema, tx);
    int id = indexMgr.persistIndexDescriptor(tx, "users", "id", STATIC_HASH);
    IndexBase index = indexMgr.instantiate(tx, id);
    TableScanBase scan = new TableScan(tx, "users", layout);
    return new TestEnv(tx, scan, index);
  }

  private TestEnv envWithVarchar() {
    TxBase tx = txMgr.newTx();
    TableMgrBase tableMgr = new TableMgr(tx);
    IndexMgr indexMgr = new IndexMgr(tx, tableMgr);

    SchemaBase schema = new Schema();
    schema.addStringField("name", 5);
    LayoutBase layout = tableMgr.createTable("names", schema, tx);
    int id = indexMgr.persistIndexDescriptor(tx, "names", "name", STATIC_HASH);
    IndexBase index = indexMgr.instantiate(tx, id);
    TableScanBase scan = new TableScan(tx, "names", layout);
    return new TestEnv(tx, scan, index);
  }

  private static final class TestEnv {
    private final TxBase tx;
    private final TableScanBase scan;
    private final IndexBase index;

    TestEnv(TxBase tx, TableScanBase scan, IndexBase index) {
      this.tx = tx;
      this.scan = scan;
      this.index = index;
    }

    RID insertRow(DatumBase key) {
      scan.insert();
      if (scan.hasField("id")) {
        scan.setVal("id", key);
      } else if (scan.hasField("name")) {
        scan.setVal("name", key);
      }
      RID rid = scan.getRid();
      index.insert(key, rid);
      return rid;
    }

    void closeAll() {
      scan.close();
      index.close();
      tx.commit();
    }
  }
}

