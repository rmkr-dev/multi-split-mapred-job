package com.mapr.health.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class SchemaUtility {

    // Column Families
    public static final byte[] RAW_PHI_CF = "raw_cf".getBytes(StandardCharsets.UTF_8);
    public static final byte[] ANONYMIZED_CF = "anon_cf".getBytes(StandardCharsets.UTF_8);
    public static final byte[] METADATA_CF = "meta_cf".getBytes(StandardCharsets.UTF_8);

    // Columns
    public static final byte[] PATIENT_NAME_COL = "name".getBytes(StandardCharsets.UTF_8);
    public static final byte[] PATIENT_HASH_COL = "anon_id".getBytes(StandardCharsets.UTF_8);
    public static final byte[] PHI_DATE_COL = "dob".getBytes(StandardCharsets.UTF_8);
    public static final byte[] VISIT_DATE_COL = "visit_dt".getBytes(StandardCharsets.UTF_8);
    public static final byte[] RETENTION_TAG_COL = "retention_tag".getBytes(StandardCharsets.UTF_8);

    // Configuration keys for overriding table names (e.g. MapR-DB path names via -D)
    public static final String RAW_TABLE_CONF_KEY = "phi.pipeline.raw.table";
    public static final String ARCHIVE_TABLE_CONF_KEY = "phi.pipeline.archive.table";

    // Default HBase-compatible table names
    public static final TableName RAW_TABLE = TableName.valueOf("phi_raw_data");
    public static final TableName ARCHIVE_TABLE = TableName.valueOf("phi_archive_data");

    /** Resolves the configured raw input table, defaulting to {@link #RAW_TABLE}. */
    public static TableName rawTable(Configuration conf) {
        return resolveTable(conf, RAW_TABLE_CONF_KEY, RAW_TABLE);
    }

    /** Resolves the configured archival output table, defaulting to {@link #ARCHIVE_TABLE}. */
    public static TableName archiveTable(Configuration conf) {
        return resolveTable(conf, ARCHIVE_TABLE_CONF_KEY, ARCHIVE_TABLE);
    }

    private static TableName resolveTable(Configuration conf, String key, TableName fallback) {
        if (conf != null) {
            String configured = conf.get(key);
            if (configured != null && !configured.trim().isEmpty()) {
                return TableName.valueOf(configured.trim());
            }
        }
        return fallback;
    }

    /**
     * Builds the HBase scan for Job 1, reading only the PHI and metadata columns
     * needed for anonymization.
     */
    public static Scan buildRawScan() {
        Scan scan = new Scan();
        scan.addColumn(RAW_PHI_CF, PATIENT_NAME_COL);
        scan.addColumn(METADATA_CF, VISIT_DATE_COL);
        return scan;
    }

    /**
     * Creates the HBase/MapR-DB tables if they don't exist.
     * @param conf The Hadoop/HBase configuration.
     * @throws IOException on HBase admin communication errors
     */
    public static void createTables(Configuration conf) throws IOException {
        Configuration hbaseConf = HBaseConfiguration.create(conf);
        TableName rawTable = rawTable(conf);
        TableName archiveTable = archiveTable(conf);
        try (Connection connection = ConnectionFactory.createConnection(hbaseConf);
             Admin admin = connection.getAdmin()) {

            // 1. Create RAW_TABLE (Input for Job 1)
            if (!admin.tableExists(rawTable)) {
                TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(rawTable);
                builder.setColumnFamily(ColumnFamilyDescriptorBuilder.of(RAW_PHI_CF));
                builder.setColumnFamily(ColumnFamilyDescriptorBuilder.of(METADATA_CF));
                admin.createTable(builder.build());
                System.out.println("Created table: " + rawTable.getNameAsString());
            }

            // 2. Create ARCHIVE_TABLE (Output for Job 2)
            if (!admin.tableExists(archiveTable)) {
                TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(archiveTable);
                builder.setColumnFamily(ColumnFamilyDescriptorBuilder.of(ANONYMIZED_CF));
                builder.setColumnFamily(ColumnFamilyDescriptorBuilder.of(METADATA_CF));
                admin.createTable(builder.build());
                System.out.println("Created table: " + archiveTable.getNameAsString());
            }
        }
    }
}
