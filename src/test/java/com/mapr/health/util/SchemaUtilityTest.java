package com.mapr.health.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Scan;
import org.junit.jupiter.api.Test;

import java.util.NavigableSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchemaUtilityTest {

    @Test
    void buildRawScanIsNonNullAndTargetsRequiredColumns() {
        Scan scan = SchemaUtility.buildRawScan();
        assertNotNull(scan);

        NavigableSet<byte[]> rawCols = scan.getFamilyMap().get(SchemaUtility.RAW_PHI_CF);
        NavigableSet<byte[]> metaCols = scan.getFamilyMap().get(SchemaUtility.METADATA_CF);

        assertNotNull(rawCols);
        assertTrue(rawCols.contains(SchemaUtility.PATIENT_NAME_COL));
        assertNotNull(metaCols);
        assertTrue(metaCols.contains(SchemaUtility.VISIT_DATE_COL));
    }

    @Test
    void tableNamesDefaultToHBaseSafeIdentifiersAndSupportOverrides() {
        Configuration empty = new Configuration(false);
        assertEquals("phi_raw_data", SchemaUtility.rawTable(empty).getNameAsString());
        assertEquals("phi_archive_data", SchemaUtility.archiveTable(empty).getNameAsString());

        Configuration custom = new Configuration(false);
        custom.set(SchemaUtility.RAW_TABLE_CONF_KEY, "ns:custom_raw");
        custom.set(SchemaUtility.ARCHIVE_TABLE_CONF_KEY, "ns:custom_archive");
        assertEquals(TableName.valueOf("ns:custom_raw"), SchemaUtility.rawTable(custom));
        assertEquals(TableName.valueOf("ns:custom_archive"), SchemaUtility.archiveTable(custom));
    }
}
