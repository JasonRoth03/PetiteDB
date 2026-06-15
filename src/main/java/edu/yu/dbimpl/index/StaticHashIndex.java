package edu.yu.dbimpl.index;

import edu.yu.dbimpl.config.DBConfiguration;
import edu.yu.dbimpl.query.DatumBase;
import edu.yu.dbimpl.record.Layout;
import edu.yu.dbimpl.record.LayoutBase;
import edu.yu.dbimpl.record.RID;
import edu.yu.dbimpl.record.Schema;
import edu.yu.dbimpl.record.SchemaBase;
import edu.yu.dbimpl.record.TableScan;
import edu.yu.dbimpl.tx.TxBase;
import java.sql.Types;
import java.util.Objects;

/** Static-hash Index implementation backed by a simple heap-organized file. */
public class StaticHashIndex implements IndexBase {
    private final TxBase tx;
    private final IndexDescriptor descriptor;
    private final LayoutBase layout;
    private final String indexBaseName;
    private final int bucketCount;

    private TableScan scan;
    private DatumBase searchKey;
    private int searchBucket;
    private boolean positioned;
    private RID currentRid;

    public StaticHashIndex(TxBase tx, IndexDescriptor descriptor) {
        if (tx == null) {
            throw new IllegalArgumentException("Transaction cannot be null");
        }
        if (descriptor == null) {
            throw new IllegalArgumentException("Descriptor cannot be null");
        }
        this.tx = tx;
        this.descriptor = descriptor;
        this.bucketCount = DBConfiguration.INSTANCE.nStaticHashBuckets();
        this.layout = buildLayout(descriptor);
        this.indexBaseName = buildIndexTableName(descriptor.getTableName(), descriptor.getFieldName());
    }

    private static LayoutBase buildLayout(IndexDescriptor descriptor) {
        SchemaBase tableSchema = descriptor.getIndexedTableSchema();
        String fld = descriptor.getFieldName();
        int type = tableSchema.type(fld);
        int length = tableSchema.length(fld);

        Schema schema = new Schema();
        switch (type) {
            case Types.INTEGER:
                schema.addIntField("val");
                break;
            case Types.BOOLEAN:
                schema.addBooleanField("val");
                break;
            case Types.DOUBLE:
                schema.addDoubleField("val");
                break;
            case Types.VARCHAR:
                schema.addStringField("val", length);
                break;
            case Types.VARBINARY:
                schema.addField("val", Types.VARBINARY, length);
                break;
            default:
                throw new IllegalArgumentException("Unsupported index field type: " + type);
        }
        schema.addIntField("bucket");
        schema.addIntField("block");
        schema.addIntField("slot");
        return new Layout(schema);
    }

    private static String buildIndexTableName(String tableName, String fieldName) {
        return "idx_" + tableName + "_" + fieldName;
    }

    private String bucketTableName(int bucket) {
        return indexBaseName + "_b" + bucket;
    }

    @Override
    public void beforeFirst(DatumBase searchKey) {
        validateValue(searchKey);
        this.searchKey = searchKey;
        this.searchBucket = bucketFor(searchKey);
        this.positioned = false;
        reopenScan();
        scan.beforeFirst();
    }

    @Override
    public boolean next() {
        if (searchKey == null) {
            throw new IllegalStateException("Must call beforeFirst with a search key first");
        }
        ensureScan();
        while (scan.next()) {
            DatumBase val = scan.getVal("val");
            if (Objects.equals(val, searchKey)) {
                int blk = scan.getInt("block");
                int slot = scan.getInt("slot");
                currentRid = new RID(blk, slot);
                positioned = true;
                return true;
            }
        }
        positioned = false;
        currentRid = null;
        return false;
    }

    @Override
    public RID getRID() {
        if (!positioned || currentRid == null) {
            throw new IllegalStateException("Index not positioned on a record");
        }
        return currentRid;
    }

    @Override
    public void insert(DatumBase value, RID rid) {
        validateValue(value);
        if (rid == null) {
            throw new IllegalArgumentException("RID cannot be null");
        }
        int bucket = bucketFor(value);
        TableScan ts = new TableScan(tx, bucketTableName(bucket), layout);
        try {
            ts.insert();
            ts.setInt("bucket", bucket);
            ts.setVal("val", value);
            ts.setInt("block", rid.blockNumber());
            ts.setInt("slot", rid.slot());
        } finally {
            ts.close();
        }
    }

    @Override
    public void delete(DatumBase value, RID rid) {
        validateValue(value);
        if (rid == null) {
            throw new IllegalArgumentException("RID cannot be null");
        }
        int bucket = bucketFor(value);
        TableScan ts = new TableScan(tx, bucketTableName(bucket), layout);
        try {
            while (ts.next()) {
                if (!Objects.equals(ts.getVal("val"), value)) {
                    continue;
                }
                if (ts.getInt("block") == rid.blockNumber() && ts.getInt("slot") == rid.slot()) {
                    ts.delete();
                    break;
                }
            }
        } finally {
            ts.close();
        }
    }

    @Override
    public void deleteAll() {
        close();
        for (int b = 0; b < bucketCount; b++) {
            TableScan ts = new TableScan(tx, bucketTableName(b), layout);
            try {
                while (ts.next()) {
                    ts.delete();
                }
            } finally {
                ts.close();
            }
        }
    }

    @Override
    public void close() {
        if (scan != null) {
            scan.close();
            scan = null;
        }
    }

    private void reopenScan() {
        close();
        scan = new TableScan(tx, bucketTableName(searchBucket), layout);
    }

    private void ensureScan() {
        if (scan == null) {
            scan = new TableScan(tx, bucketTableName(searchBucket), layout);
            if (searchKey != null) {
                scan.beforeFirst();
            }
        }
    }

    private int bucketFor(DatumBase value) {
        return Math.floorMod(value.hashCode(), bucketCount);
    }

    private void validateValue(DatumBase value) {
        if (value == null) {
            throw new IllegalArgumentException("Value cannot be null");
        }
        int expected = descriptor.getIndexedTableSchema().type(descriptor.getFieldName());
        int actual = value.getSQLType();
        if (expected != actual) {
            throw new IllegalArgumentException("Value type mismatch: expected " + expected + " got " + actual);
        }
        if (expected == Types.VARCHAR) {
            int max = descriptor.getIndexedTableSchema().length(descriptor.getFieldName());
            if (value.asString().length() > max) {
                throw new IllegalArgumentException("String length exceeds indexed column length");
            }
        }
    }
}

