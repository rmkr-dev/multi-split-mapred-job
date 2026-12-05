package com.mapr.health.job2;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Reads the Anonymized records from the intermediate MapR-FS file via KeyValueTextInputFormat.
 * Input format provides Key (Anonymized ID) and Value (Visit Date).
 * The output key is the final RowKey for the MapR-DB archival table:
 * Key: Anonymized ID + "_" + Visit Date
 * Value: The Visit Date itself (for aggregation in reducer)
 */
public class ArchivalTagMapper
    extends Mapper<Text, Text, Text, Text> {

    private final Text outputKey = new Text();
    private final Text outputValue = new Text();

    @Override
    public void map(Text key, Text value, Context context)
            throws IOException, InterruptedException {

        String anonymizedId = key != null ? key.toString().trim() : "";
        String visitDate = value != null ? value.toString().trim() : "";

        if (anonymizedId.isEmpty() || visitDate.isEmpty()) {
            context.getCounter("PHIPipeline", "JOB2_INVALID_RECORD").increment(1);
            return;
        }

        // The final RowKey in the Archival Table will be a composite: ANONYMIZED_ID + "_" + VISIT_DATE
        outputKey.set(anonymizedId + "_" + visitDate);
        outputValue.set(visitDate);

        context.write(outputKey, outputValue);
        context.getCounter("PHIPipeline", "RECORDS_READ_FOR_ARCHIVE").increment(1);
    }
}
