package com.mapr.health.driver;

import com.mapr.health.job1.PHIAnonymizationMapper;
import com.mapr.health.job1.PHIAnonymizationReducer;
import com.mapr.health.job2.ArchivalTagMapper;
import com.mapr.health.job2.ArchivalTagReducer;
import com.mapr.health.util.SchemaUtility;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.mapreduce.TableInputFormat;
import org.apache.hadoop.hbase.mapreduce.TableMapReduceUtil;
import org.apache.hadoop.hbase.mapreduce.TableOutputFormat;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.KeyValueTextInputFormat;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class AnonymizationPipelineDriverTest {

    @Test
    void configureJob1InitializesNonNullScanAndJobClasses() throws Exception {
        Configuration conf = new Configuration(false);
        conf.set("fs.defaultFS", "file:///");
        Job job1 = AnonymizationPipelineDriver.configureJob1(conf, new Path("/tmp/test_intermediate"));

        assertEquals(PHIAnonymizationMapper.class, job1.getMapperClass());
        assertEquals(PHIAnonymizationReducer.class, job1.getReducerClass());
        assertEquals(Text.class, job1.getOutputKeyClass());
        assertEquals(Text.class, job1.getOutputValueClass());
        assertEquals(4, job1.getNumReduceTasks());
        assertEquals(SchemaUtility.RAW_TABLE.getNameAsString(),
                job1.getConfiguration().get(TableInputFormat.INPUT_TABLE));
        String encodedScan = job1.getConfiguration().get(TableInputFormat.SCAN);
        assertNotNull(encodedScan);
        assertNotNull(TableMapReduceUtil.convertStringToScan(encodedScan));
    }

    @Test
    void configureJob2AlignsKeyValueTextInputFormatWithArchivalTagMapper() throws Exception {
        Configuration conf = new Configuration(false);
        conf.set("fs.defaultFS", "file:///");
        Job job2 = AnonymizationPipelineDriver.configureJob2(conf, new Path("/tmp/test_intermediate"));

        assertEquals(KeyValueTextInputFormat.class, job2.getInputFormatClass());
        assertEquals(ArchivalTagMapper.class, job2.getMapperClass());
        assertEquals(ArchivalTagReducer.class, job2.getReducerClass());
        assertEquals(Text.class, job2.getMapOutputKeyClass());
        assertEquals(Text.class, job2.getMapOutputValueClass());
        assertEquals(2, job2.getNumReduceTasks());
        assertEquals(SchemaUtility.ARCHIVE_TABLE.getNameAsString(),
                job2.getConfiguration().get(TableOutputFormat.OUTPUT_TABLE));
    }
}
