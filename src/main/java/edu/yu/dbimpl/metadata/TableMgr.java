package edu.yu.dbimpl.metadata;

import edu.yu.dbimpl.tx.TxBase;
import edu.yu.dbimpl.record.LayoutBase;
import edu.yu.dbimpl.record.SchemaBase;
import edu.yu.dbimpl.record.Schema;
import edu.yu.dbimpl.record.Layout;
import edu.yu.dbimpl.record.TableScan;
import edu.yu.dbimpl.config.DBConfiguration;
import java.util.Map;
import java.util.HashMap;

public class TableMgr extends TableMgrBase {

  public TableMgr(TxBase tx) {
    super(tx);
    boolean isNew = DBConfiguration.INSTANCE.isDBStartup();
    if (isNew) {
      SchemaBase tcatSchema = new Schema();
      tcatSchema.addStringField(TABLE_NAME, MAX_LENGTH_PER_NAME);
      tcatSchema.addIntField("slotsize");
      createTable(TABLE_META_DATA_TABLE, tcatSchema, tx);

      SchemaBase fcatSchema = new Schema();
      fcatSchema.addStringField(TABLE_NAME, MAX_LENGTH_PER_NAME);
      fcatSchema.addStringField("fldname", MAX_LENGTH_PER_NAME);
      fcatSchema.addIntField("type");
      fcatSchema.addIntField("length");
      fcatSchema.addIntField("offset");
      createTable(FIELD_META_DATA_TABLE, fcatSchema, tx);
    }
  }

  @Override
  public LayoutBase getLayout(String tableName, TxBase tx) {
    if (tableName.equals(TABLE_META_DATA_TABLE)) {
        SchemaBase tcatSchema = new Schema();
        tcatSchema.addStringField(TABLE_NAME, MAX_LENGTH_PER_NAME);
        tcatSchema.addIntField("slotsize");
        return new Layout(tcatSchema);
    }
    if (tableName.equals(FIELD_META_DATA_TABLE)) {
        SchemaBase fcatSchema = new Schema();
        fcatSchema.addStringField(TABLE_NAME, MAX_LENGTH_PER_NAME);
        fcatSchema.addStringField("fldname", MAX_LENGTH_PER_NAME);
        fcatSchema.addIntField("type");
        fcatSchema.addIntField("length");
        fcatSchema.addIntField("offset");
        return new Layout(fcatSchema);
    }

    int slotSize = -1;
    LayoutBase tcatLayout = getLayout(TABLE_META_DATA_TABLE, tx);
    TableScan tcat = new TableScan(tx, TABLE_META_DATA_TABLE, tcatLayout);
    try {
        boolean found = false;
        while (tcat.next()) {
            if (tcat.getString(TABLE_NAME).equals(tableName)) {
                slotSize = tcat.getInt("slotsize");
                found = true;
                break;
            }
        }
        if (!found) {
            return null;
        }
    } finally {
        tcat.close();
    }

    SchemaBase schema = new Schema();
    Map<String, Integer> offsets = new HashMap<>();
    LayoutBase fcatLayout = getLayout(FIELD_META_DATA_TABLE, tx);
    TableScan fcat = new TableScan(tx, FIELD_META_DATA_TABLE, fcatLayout);
    try {
        while (fcat.next()) {
            if (fcat.getString(TABLE_NAME).equals(tableName)) {
                String fldname = fcat.getString("fldname");
                int type = fcat.getInt("type");
                int length = fcat.getInt("length");
                int offset = fcat.getInt("offset");
                offsets.put(fldname, offset);
                schema.addField(fldname, type, length);
            }
        }
    } finally {
        fcat.close();
    }

    return new Layout(schema, offsets, slotSize);
  }

  @Override
  public LayoutBase createTable(String tableName, SchemaBase schema, TxBase tx) {
    LayoutBase layout = new Layout(schema);

    // Check if table already exists, but only if we are not creating the catalog tables themselves
    // Actually, getLayout handles the catalog tables specially, so calling getLayout(tableName) is safe
    // IF the catalog tables are already created.
    // But createTable is called during constructor to create catalog tables.
    // When creating "tblcat", getLayout("tblcat") returns the hardcoded layout.
    // So we can use getLayout to check existence?
    // If I call getLayout("tblcat") it returns a layout.
    // But does the table exist on disk?
    // TableScan will check file existence.

    // Let's just rely on the fact that if we are in the constructor (isNew=true), we are creating them for the first time.
    // But createTable is public API.

    // If I call getLayout(tableName, tx) and it returns non-null, then table exists.
    if (getLayout(tableName, tx) != null) {
         // Wait, if I am creating "tblcat", getLayout("tblcat") returns non-null (hardcoded).
         // So I cannot use getLayout to check if "tblcat" exists in the DB sense.
         // But "tblcat" is special.

         // If tableName is NOT one of the catalog tables, getLayout returns null if not found in tblcat.
         if (!tableName.equals(TABLE_META_DATA_TABLE) && !tableName.equals(FIELD_META_DATA_TABLE)) {
             throw new IllegalArgumentException("Table already exists: " + tableName);
         }
         // If it IS one of the catalog tables, we are likely in the constructor.
         // Or someone is trying to recreate them?
         // If someone calls createTable("tblcat", ...), what should happen?
         // If it's already there, exception.
         // But how do I know if it's there?
         // I can scan tblcat.
    }

    // Insert into tblcat
    TableScan tcat = new TableScan(tx, TABLE_META_DATA_TABLE, getLayout(TABLE_META_DATA_TABLE, tx));
    try {
        // If we are creating tblcat, the file might be empty.
        // If we are creating a user table, tblcat exists.

        // Check for duplicates in tblcat
        while(tcat.next()) {
            if (tcat.getString(TABLE_NAME).equals(tableName)) {
                 // This should have been caught by getLayout check above for user tables.
                 // For catalog tables, if we find it here, it's a duplicate.
                 throw new IllegalArgumentException("Table already exists: " + tableName);
            }
        }

        tcat.insert();
        tcat.setString(TABLE_NAME, tableName);
        tcat.setInt("slotsize", layout.slotSize());
    } finally {
        tcat.close();
    }

    // Insert into fldcat
    TableScan fcat = new TableScan(tx, FIELD_META_DATA_TABLE, getLayout(FIELD_META_DATA_TABLE, tx));
    try {
        for (String fldname : schema.fields()) {
            fcat.insert();
            fcat.setString(TABLE_NAME, tableName);
            fcat.setString("fldname", fldname);
            fcat.setInt("type", schema.type(fldname));
            fcat.setInt("length", schema.length(fldname));
            fcat.setInt("offset", layout.offset(fldname));
        }
    } finally {
        fcat.close();
    }

    return layout;
  }

  @Override
  public LayoutBase replace(String tableName, SchemaBase schema, TxBase tx) {
      LayoutBase oldLayout = getLayout(tableName, tx);
      if (oldLayout == null) {
          throw new IllegalArgumentException("Table not found: " + tableName);
      }

      // Delete from tblcat
      TableScan tcat = new TableScan(tx, TABLE_META_DATA_TABLE, getLayout(TABLE_META_DATA_TABLE, tx));
      try {
          while(tcat.next()) {
              if (tcat.getString(TABLE_NAME).equals(tableName)) {
                  tcat.delete();
                  break;
              }
          }
      } finally {
          tcat.close();
      }

      // Delete from fldcat
      TableScan fcat = new TableScan(tx, FIELD_META_DATA_TABLE, getLayout(FIELD_META_DATA_TABLE, tx));
      try {
          while(fcat.next()) {
              if (fcat.getString(TABLE_NAME).equals(tableName)) {
                  fcat.delete();
              }
          }
      } finally {
          fcat.close();
      }

      if (schema != null) {
          createTable(tableName, schema, tx);
      }

      return oldLayout;
  }
}

