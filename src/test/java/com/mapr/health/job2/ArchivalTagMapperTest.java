package com.mapr.health.job2;

import com.mapr.health.MapReduceTestHarness;
import com.mapr.health.MapReduceTestHarness.CapturedContext;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ArchivalTagMapperTest {

    @Test
    void buildsCompositeRowKeyFromKeyValueTextInput() throws Exception {
        ArchivalTagMapper mapper = new ArchivalTagMapper();
        CapturedContext<Text, Text> captured = new CapturedContext<>();
        Mapper<Text, Text, Text, Text>.Context ctx = MapReduceTestHarness.mapContext(captured);

        mapper.map(new Text("abcHash=="), new Text("2018-07-04"), ctx);

        assertEquals(1, captured.outputs().size());
        assertEquals("abcHash==_2018-07-04", captured.outputs().get(0).getKey().toString());
        assertEquals("2018-07-04", captured.outputs().get(0).getValue().toString());
        assertEquals(1L, captured.counter("PHIPipeline", "RECORDS_READ_FOR_ARCHIVE"));
        assertEquals(0L, captured.counter("PHIPipeline", "JOB2_INVALID_RECORD"));
    }

    @Test
    void rejectsBlankKeyOrMissingValueFromKeyValueTextInput() throws Exception {
        ArchivalTagMapper mapper = new ArchivalTagMapper();
        CapturedContext<Text, Text> captured = new CapturedContext<>();
        Mapper<Text, Text, Text, Text>.Context ctx = MapReduceTestHarness.mapContext(captured);

        // KeyValueTextInputFormat passes empty value when line lacks a tab separator
        mapper.map(new Text("abcHash=="), new Text(""), ctx);
        mapper.map(new Text("   "), new Text("2024-01-01"), ctx);

        assertEquals(0, captured.outputs().size());
        assertEquals(2L, captured.counter("PHIPipeline", "JOB2_INVALID_RECORD"));
        assertEquals(0L, captured.counter("PHIPipeline", "RECORDS_READ_FOR_ARCHIVE"));
    }
}
