package edu.yu.dbimpl.index;

import edu.yu.dbimpl.metadata.TableMgrBase;
import edu.yu.dbimpl.record.Layout;
import edu.yu.dbimpl.record.LayoutBase;
import edu.yu.dbimpl.record.Schema;
import edu.yu.dbimpl.record.SchemaBase;
import edu.yu.dbimpl.record.TableScan;
import edu.yu.dbimpl.tx.TxBase;
import java.util.HashSet;
import java.util.Set;

/** Index manager persisting index metadata in catalog tables. */
public class IndexMgr extends IndexMgrBase {
    private static final String INDEX_CATALOG = "idxcat";
    private static final String IDX_TABLE = "tablename";
    private static final String IDX_NAME = "idxname";
    private static final String IDX_FIELD = "fldname";
    private static final String IDX_TYPE = "idxtype";

    private final TableMgrBase tableMgr;
    private final LayoutBase catalogLayout;

    public IndexMgr(TxBase tx, TableMgrBase tableMgr) {
        super(tx, tableMgr);
        if (tx == null || tableMgr == null) {
            throw new IllegalArgumentException("tx and tableMgr cannot be null");
        }
        this.tableMgr = tableMgr;
        this.catalogLayout = ensureCatalog(tx);
    }

    @Override
    public int persistIndexDescriptor(TxBase tx, String tableName, String fieldName, IndexType indexType) {
        if (tx == null || tableName == null || fieldName == null || indexType == null) {
            throw new IllegalArgumentException("Arguments cannot be null");
        }
        LayoutBase tableLayout = tableMgr.getLayout(tableName, tx);
        if (tableLayout == null) {
            throw new IllegalArgumentException("Table not found: " + tableName);
        }
        if (!tableLayout.schema().hasField(fieldName)) {
            throw new IllegalArgumentException("Field not found: " + fieldName);
        }
        // remove unused variable
        new IndexDescriptor(tableName, tableLayout.schema(), fieldName, fieldName, indexType);
        synchronized (this) {
            int existingId = findId(tx, tableName, fieldName);
            if (existingId >= 0) {
                return existingId;
            }
            int newId = nextId(tx);
            TableScan ts = new TableScan(tx, INDEX_CATALOG, catalogLayout);
            try {
                ts.insert();
                ts.setInt("id", newId);
                ts.setString(IDX_TABLE, tableName);
                ts.setString(IDX_NAME, fieldName);
                ts.setString(IDX_FIELD, fieldName);
                ts.setInt(IDX_TYPE, indexType.ordinal());
            } finally {
                ts.close();
            }
            return newId;
        }
    }

    @Override
    public Set<Integer> indexIds(TxBase tx, String tableName) {
        if (tx == null || tableName == null) {
            throw new IllegalArgumentException("Arguments cannot be null");
        }
        if (tableMgr.getLayout(tableName, tx) == null) {
            throw new IllegalArgumentException("Table not found: " + tableName);
        }
        Set<Integer> ids = new HashSet<>();
        TableScan ts = new TableScan(tx, INDEX_CATALOG, catalogLayout);
        try {
            while (ts.next()) {
                if (tableName.equals(ts.getString(IDX_TABLE))) {
                    ids.add(ts.getInt("id"));
                }
            }
        } finally {
            ts.close();
        }
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("No index descriptors for table: " + tableName);
        }
        return ids;
    }

    @Override
    public IndexDescriptorBase get(TxBase tx, int indexId) {
        if (tx == null) {
            throw new IllegalArgumentException("tx cannot be null");
        }
        TableScan ts = new TableScan(tx, INDEX_CATALOG, catalogLayout);
        try {
            while (ts.next()) {
                if (ts.getInt("id") == indexId) {
                    String table = ts.getString(IDX_TABLE);
                    String fld = ts.getString(IDX_FIELD);
                    IndexType type = IndexType.values()[ts.getInt(IDX_TYPE)];
                    SchemaBase schema = tableMgr.getLayout(table, tx).schema();
                    return new IndexDescriptor(table, schema, fld, fld, type);
                }
            }
        } finally {
            ts.close();
        }
        return null;
    }

    @Override
    public IndexBase instantiate(TxBase tx, int indexDescriptorId) {
        IndexDescriptor descriptor = (IndexDescriptor) get(tx, indexDescriptorId);
        if (descriptor == null) {
            throw new IllegalArgumentException("Index id not found: " + indexDescriptorId);
        }
        ensureIndexTable(tx, descriptor);
        return new StaticHashIndex(tx, descriptor);
    }

    @Override
    public void deleteAll(TxBase tx, String tableName) {
        if (tx == null || tableName == null) {
            throw new IllegalArgumentException("Arguments cannot be null");
        }
        TableScan ts = new TableScan(tx, INDEX_CATALOG, catalogLayout);
        try {
            while (ts.next()) {
                if (tableName.equals(ts.getString(IDX_TABLE))) {
                    ts.delete();
                }
            }
        } finally {
            ts.close();
        }
    }

    private LayoutBase ensureCatalog(TxBase tx) {
        LayoutBase layout = tableMgr.getLayout(INDEX_CATALOG, tx);
        if (layout != null) {
            return layout;
        }
        Schema schema = new Schema();
        schema.addIntField("id");
        schema.addStringField(IDX_TABLE, TableMgrBase.MAX_LENGTH_PER_NAME);
        schema.addStringField(IDX_NAME, TableMgrBase.MAX_LENGTH_PER_NAME);
        schema.addStringField(IDX_FIELD, TableMgrBase.MAX_LENGTH_PER_NAME);
        schema.addIntField(IDX_TYPE);
        return tableMgr.createTable(INDEX_CATALOG, schema, tx);
    }

    private int nextId(TxBase tx) {
        int max = 0;
        TableScan ts = new TableScan(tx, INDEX_CATALOG, catalogLayout);
        try {
            while (ts.next()) {
                max = Math.max(max, ts.getInt("id"));
            }
        } finally {
            ts.close();
        }
        return max + 1;
    }

    private int findId(TxBase tx, String tableName, String fieldName) {
        TableScan ts = new TableScan(tx, INDEX_CATALOG, catalogLayout);
        try {
            while (ts.next()) {
                if (tableName.equals(ts.getString(IDX_TABLE)) && fieldName.equals(ts.getString(IDX_FIELD))) {
                    return ts.getInt("id");
                }
            }
        } finally {
            ts.close();
        }
        return -1;
    }

    private void ensureIndexTable(TxBase tx, IndexDescriptor descriptor) {
        String table = StaticHashIndex.class.getSimpleName();
        LayoutBase layout = tableMgr.getLayout(table, tx);
        if (layout == null) {
            Schema schema = new Schema();
            schema.addField("val", descriptor.getIndexedTableSchema().type(descriptor.getFieldName()), descriptor.getIndexedTableSchema().length(descriptor.getFieldName()));
            schema.addIntField("bucket");
            schema.addIntField("block");
            schema.addIntField("slot");
            tableMgr.createTable(table, schema, tx);
        }
    }
}
