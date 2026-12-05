package com.mapr.health.job1;

import com.mapr.health.MapReduceTestHarness;
import com.mapr.health.MapReduceTestHarness.CapturedContext;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PHIAnonymizationReducerTest {

    @Test
    void forwardsAllKeyValuePairsAndIncrementsCounter() throws Exception {
        PHIAnonymizationReducer reducer = new PHIAnonymizationReducer();
        CapturedContext<Text, Text> captured = new CapturedContext<>();
        Reducer<Text, Text, Text, Text>.Context ctx = MapReduceTestHarness.reduceContext(captured);

        reducer.reduce(new Text("hash-1"), List.of(new Text("2019-01-01"), new Text("2021-05-05")), ctx);

        assertEquals(2, captured.outputs().size());
        assertEquals("hash-1", captured.outputs().get(0).getKey().toString());
        assertEquals("2019-01-01", captured.outputs().get(0).getValue().toString());
        assertEquals("2021-05-05", captured.outputs().get(1).getValue().toString());
        assertEquals(1L, captured.counter("PHIPipeline", "ANONYMIZED_OUTPUT"));
    }
}
