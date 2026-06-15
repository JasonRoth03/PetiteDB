package edu.yu.dbimpl.index;

import edu.yu.dbimpl.metadata.TableMgrBase;
import edu.yu.dbimpl.index.IndexMgrBase.IndexType;
import edu.yu.dbimpl.record.SchemaBase;
import edu.yu.dbimpl.record.Schema;
import java.util.Objects;

/** Concrete IndexDescriptor implementation. */
public class IndexDescriptor extends IndexDescriptorBase {
    private final String tableName;
    private final SchemaBase indexedTableSchema;
    private final String indexName;
    private final String fieldName;
    private final IndexType indexType;

    public IndexDescriptor(String tableName, SchemaBase indexedTableSchema,
                           String indexName, String fieldName, IndexType indexType) {
        super(tableName, indexedTableSchema, indexName, fieldName, indexType);
        if (tableName == null || tableName.trim().isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        if (indexedTableSchema == null) {
            throw new IllegalArgumentException("Schema cannot be null");
        }
        if (indexName == null || indexName.trim().isEmpty()) {
            throw new IllegalArgumentException("Index name cannot be null or empty");
        }
        if (fieldName == null || fieldName.trim().isEmpty()) {
            throw new IllegalArgumentException("Field name cannot be null or empty");
        }
        if (tableName.length() > TableMgrBase.MAX_LENGTH_PER_NAME ||
            indexName.length() > TableMgrBase.MAX_LENGTH_PER_NAME ||
            fieldName.length() > TableMgrBase.MAX_LENGTH_PER_NAME) {
            throw new IllegalArgumentException("Names cannot exceed max length " + TableMgrBase.MAX_LENGTH_PER_NAME);
        }
        if (!indexedTableSchema.hasField(fieldName)) {
            throw new IllegalArgumentException("Field " + fieldName + " not found in schema");
        }
        if (indexType == null) {
            throw new IllegalArgumentException("Index type cannot be null");
        }
        this.tableName = tableName;
        Schema copy = new Schema();
        copy.addAll(indexedTableSchema);
        this.indexedTableSchema = copy;
        this.indexName = indexName;
        this.fieldName = fieldName;
        this.indexType = indexType;
    }

    @Override
    public String getTableName() {
        return tableName;
    }

    @Override
    public SchemaBase getIndexedTableSchema() {
        Schema copy = new Schema();
        copy.addAll(indexedTableSchema);
        return copy;
    }

    @Override
    public String getIndexName() {
        return indexName;
    }

    @Override
    public String getFieldName() {
        return fieldName;
    }

    @Override
    public IndexType getIndexType() {
        return indexType;
    }

    public int getSQLType() {
        return indexedTableSchema.type(fieldName);
    }

    public int getLength() {
        return indexedTableSchema.length(fieldName);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof IndexDescriptor)) return false;
        IndexDescriptor that = (IndexDescriptor) o;
        return tableName.equals(that.tableName) &&
                indexedTableSchema.equals(that.indexedTableSchema) &&
                indexName.equals(that.indexName) &&
                fieldName.equals(that.fieldName) &&
                indexType == that.indexType;
    }

    @Override
    public int hashCode() {
        return Objects.hash(tableName, indexedTableSchema, indexName, fieldName, indexType);
    }

    @Override
    public String toString() {
        return "table name=" + tableName +
               ", index name=" + indexName +
               ", field name=" + fieldName +
               ", index type=" + indexType +
               ", indexed table schema=" + indexedTableSchema;
    }
}
