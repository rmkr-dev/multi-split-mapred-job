package com.mapr.health.job2;

import com.mapr.health.MapReduceTestHarness;
import com.mapr.health.MapReduceTestHarness.CapturedContext;
import com.mapr.health.util.SchemaUtility;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.TableReducer;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class ArchivalTagReducerTest {

    @Test
    void classifiesPre2020YearsAsLongTermAnd2020PlusAsStandard() {
        assertEquals(ArchivalTagReducer.RETENTION_LONG_TERM, ArchivalTagReducer.classifyRetentionTag("1999-12-31"));
        assertEquals(ArchivalTagReducer.RETENTION_LONG_TERM, ArchivalTagReducer.classifyRetentionTag("2008-05-15"));
        assertEquals(ArchivalTagReducer.RETENTION_LONG_TERM, ArchivalTagReducer.classifyRetentionTag("2019-12-31"));
        assertEquals(ArchivalTagReducer.RETENTION_STANDARD, ArchivalTagReducer.classifyRetentionTag("2020-01-01"));
        assertEquals(ArchivalTagReducer.RETENTION_STANDARD, ArchivalTagReducer.classifyRetentionTag("2025-11-22"));
        assertEquals(ArchivalTagReducer.RETENTION_STANDARD, ArchivalTagReducer.classifyRetentionTag("unknown"));
    }

    @Test
    void writesArchivalPutWithExpectedColumnsAndTag() throws Exception {
        ArchivalTagReducer reducer = new ArchivalTagReducer();
        CapturedContext<ImmutableBytesWritable, Mutation> captured = new CapturedContext<>();
        TableReducer<Text, Text, ImmutableBytesWritable>.Context ctx = MapReduceTestHarness.reduceContext(captured);

        reducer.reduce(new Text("abcHash==_2008-05-15"), List.of(new Text("2008-05-15")), ctx);

        assertEquals(1, captured.outputs().size());
        Mutation mutation = captured.outputs().get(0).getValue();
        Put put = assertInstanceOf(Put.class, mutation);

        byte[] actualVisit = org.apache.hadoop.hbase.CellUtil.cloneValue(
                put.get(SchemaUtility.ANONYMIZED_CF, SchemaUtility.VISIT_DATE_COL).get(0));
        byte[] actualTag = org.apache.hadoop.hbase.CellUtil.cloneValue(
                put.get(SchemaUtility.METADATA_CF, SchemaUtility.RETENTION_TAG_COL).get(0));

        assertEquals("2008-05-15", new String(actualVisit, StandardCharsets.UTF_8));
        assertEquals(ArchivalTagReducer.RETENTION_LONG_TERM, new String(actualTag, StandardCharsets.UTF_8));
        assertEquals(1L, captured.counter("PHIPipeline", "RECORDS_ARCHIVED"));
    }

    @Test
    void ignoresEmptyValuesWithoutThrowing() throws Exception {
        ArchivalTagReducer reducer = new ArchivalTagReducer();
        CapturedContext<ImmutableBytesWritable, Mutation> captured = new CapturedContext<>();
        TableReducer<Text, Text, ImmutableBytesWritable>.Context ctx = MapReduceTestHarness.reduceContext(captured);

        reducer.reduce(new Text("abcHash==_2024-01-01"), Collections.emptyList(), ctx);

        assertEquals(0, captured.outputs().size());
        assertEquals(0L, captured.counter("PHIPipeline", "RECORDS_ARCHIVED"));
    }
}
