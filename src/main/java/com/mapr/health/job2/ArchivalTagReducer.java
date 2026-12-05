package com.mapr.health.job2;

import com.mapr.health.util.SchemaUtility;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.TableReducer;
import org.apache.hadoop.io.Text;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

/**
 * Writes the final anonymized and tagged record to the MapR-DB archival table.
 * Output: MapR-DB Put operation.
 */
public class ArchivalTagReducer
    extends TableReducer<Text, Text, ImmutableBytesWritable> {

    public static final String RETENTION_LONG_TERM = "RET_GROUP_A_LONG_TERM";
    public static final String RETENTION_STANDARD = "RET_GROUP_B_STANDARD";
    private static final int LONG_TERM_CUTOFF_YEAR = 2020;

    @Override
    public void reduce(Text key, Iterable<Text> values, TableReducer<Text, Text, ImmutableBytesWritable>.Context context)
            throws IOException, InterruptedException {

        Iterator<Text> iter = values.iterator();
        if (!iter.hasNext()) {
            return;
        }

        // The key is the final RowKey: AnonymizedID_VisitDate
        byte[] rowKey = key.toString().getBytes(StandardCharsets.UTF_8);
        Put put = new Put(rowKey);

        // In a real-world scenario, you would aggregate 'values' here,
        // but for this example, we just take the first value (visit date).
        String visitDate = iter.next().toString();

        // 1. Add Anonymized Data (The Anonymized ID is in the RowKey)
        put.addColumn(SchemaUtility.ANONYMIZED_CF, SchemaUtility.VISIT_DATE_COL, visitDate.getBytes(StandardCharsets.UTF_8));

        // 2. Retention Logic: Visits before 2020 get a long-term tag.
        String retentionTag = classifyRetentionTag(visitDate);

        put.addColumn(SchemaUtility.METADATA_CF, SchemaUtility.RETENTION_TAG_COL, retentionTag.getBytes(StandardCharsets.UTF_8));

        // Write the Put operation to the MapR-DB table (set in the driver)
        context.write(new ImmutableBytesWritable(rowKey), put);
        context.getCounter("PHIPipeline", "RECORDS_ARCHIVED").increment(1);
    }

    /** Returns long-term retention for visits whose leading 4-digit year is before 2020. */
    public static String classifyRetentionTag(String visitDate) {
        if (visitDate != null && visitDate.length() >= 4) {
            boolean fourDigits = true;
            for (int i = 0; i < 4; i++) {
                if (!Character.isDigit(visitDate.charAt(i))) {
                    fourDigits = false;
                    break;
                }
            }
            if (fourDigits) {
                int year = Integer.parseInt(visitDate.substring(0, 4));
                if (year < LONG_TERM_CUTOFF_YEAR) {
                    return RETENTION_LONG_TERM;
                }
            }
        }
        return RETENTION_STANDARD;
    }
}
