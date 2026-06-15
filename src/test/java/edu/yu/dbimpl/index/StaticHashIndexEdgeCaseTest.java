package edu.yu.dbimpl.index;

import static edu.yu.dbimpl.index.IndexMgrBase.IndexType.STATIC_HASH;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;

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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Edge-case coverage for Index/StaticHashIndex behavior. */
class StaticHashIndexEdgeCaseTest {

  @TempDir
  File tempDir;

  private static final int BLOCK_SIZE = 400;
  private static final int BUFFER_SIZE = 16;
  private static final int MAX_WAIT = 10_000;

  private TxMgrBase txMgr;

  @BeforeEach
  void setUp() {
    Properties props = new Properties();
    props.setProperty(DBConfiguration.DB_STARTUP, "true");
    props.setProperty(DBConfiguration.N_STATIC_HASH_BUCKETS, "5");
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
  void beforeFirstRejectsWrongType() {
    TestEnv env = envWithIntKey();
    assertThrows(IllegalArgumentException.class, () -> env.index.beforeFirst(new Datum("bad")));
    env.closeAll();
  }

  @Test
  void insertRejectsWrongTypeOrNullRid() {
    TestEnv env = envWithIntKey();
    assertThrows(IllegalArgumentException.class, () -> env.index.insert(new Datum("bad"), new RID(0, 0)));
    assertThrows(IllegalArgumentException.class, () -> env.index.insert(new Datum(1), null));
    env.closeAll();
  }

  @Test
  void deleteRejectsWrongTypeOrNullRid() {
    TestEnv env = envWithIntKey();
    assertThrows(IllegalArgumentException.class, () -> env.index.delete(new Datum("bad"), new RID(0, 0)));
    assertThrows(IllegalArgumentException.class, () -> env.index.delete(new Datum(1), null));
    env.closeAll();
  }

  @Test
  void getRidWithoutPositionThrows() {
    TestEnv env = envWithIntKey();
    env.index.beforeFirst(new Datum(1));
    assertThrows(IllegalStateException.class, env.index::getRID);
    env.closeAll();
  }

  @Test
  void deleteRemovesOnlyMatchingBucketEntry() {
    TestEnv env = envWithIntKey();
    DatumBase keepKey = new Datum(2);
    DatumBase deleteKey = new Datum(7);
    RID ridKeep = env.insertRow(keepKey);
    RID ridDelete = env.insertRow(deleteKey);

    env.index.delete(deleteKey, ridDelete);

    env.index.beforeFirst(deleteKey);
    assertFalse(env.index.next());

    env.index.beforeFirst(keepKey);
    assertTrue(env.index.next());
    assertEquals(ridKeep, env.index.getRID());
    env.closeAll();
  }

  @Test
  void indexMgrIndexIdsThrowsWhenNoneDefined() {
    TxBase tx = txMgr.newTx();
    TableMgrBase tableMgr = new TableMgr(tx);
    tableMgr.createTable("t", new Schema(), tx);
    IndexMgr indexMgr = new IndexMgr(tx, tableMgr);
    assertThrows(IllegalArgumentException.class, () -> indexMgr.indexIds(tx, "t"));
    tx.rollback();
  }

  @Test
  void instantiateRejectsUnknownId() {
    TxBase tx = txMgr.newTx();
    TableMgrBase tableMgr = new TableMgr(tx);
    tableMgr.createTable("t", new Schema(), tx);
    IndexMgr indexMgr = new IndexMgr(tx, tableMgr);
    assertThrows(IllegalArgumentException.class, () -> indexMgr.instantiate(tx, 42));
    tx.rollback();
  }

  @Test
  void beforeFirstRejectsNullKey() {
    TestEnv env = envWithIntKey();
    assertThrows(IllegalArgumentException.class, () -> env.index.beforeFirst(null));
    env.closeAll();
  }

  @Test
  void insertRejectsNullKey() {
    TestEnv env = envWithIntKey();
    assertThrows(IllegalArgumentException.class, () -> env.index.insert(null, new RID(0, 0)));
    env.closeAll();
  }

  @Test
  void deleteAllOnEmptyIndexNoop() {
    TestEnv env = envWithIntKey();
    env.index.deleteAll();
    env.index.beforeFirst(new Datum(1));
    assertFalse(env.index.next());
    env.closeAll();
  }

  @Test
  void deletingNonexistentEntryDoesNotAffectOthers() {
    TestEnv env = envWithIntKey();
    DatumBase keepKey = new Datum(5);
    DatumBase missingKey = new Datum(6);
    RID ridKeep = env.insertRow(keepKey);

    env.index.delete(missingKey, new RID(99, 99));

    env.index.beforeFirst(keepKey);
    assertTrue(env.index.next());
    assertEquals(ridKeep, env.index.getRID());
    env.closeAll();
  }

  @Test
  void persistDescriptorRejectsUnknownTableOrField() {
    TxBase tx = txMgr.newTx();
    TableMgrBase tableMgr = new TableMgr(tx);
    IndexMgr indexMgr = new IndexMgr(tx, tableMgr);
    assertThrows(IllegalArgumentException.class, () -> indexMgr.persistIndexDescriptor(tx, "missing", "id", STATIC_HASH));

    SchemaBase schema = new Schema();
    schema.addIntField("id");
    tableMgr.createTable("users", schema, tx);
    assertThrows(IllegalArgumentException.class, () -> indexMgr.persistIndexDescriptor(tx, "users", "notafield", STATIC_HASH));
    tx.rollback();
  }

  @Test
  void indexIdsRejectsNullTx() {
    TxBase tx = txMgr.newTx();
    TableMgrBase tableMgr = new TableMgr(tx);
    IndexMgr indexMgr = new IndexMgr(tx, tableMgr);
    assertThrows(IllegalArgumentException.class, () -> indexMgr.indexIds(null, "t"));
    tx.rollback();
  }

  private TestEnv envWithIntKey() {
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
      scan.setVal("id", key);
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

