package com.mapr.health.job1;

import com.mapr.health.MapReduceTestHarness;
import com.mapr.health.MapReduceTestHarness.CapturedContext;
import com.mapr.health.util.SchemaUtility;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellBuilderFactory;
import org.apache.hadoop.hbase.CellBuilderType;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.TableMapper;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class PHIAnonymizationMapperTest {

    private static Cell buildCell(byte[] row, byte[] family, byte[] qualifier, String value) {
        return CellBuilderFactory.create(CellBuilderType.SHALLOW_COPY)
                .setRow(row)
                .setFamily(family)
                .setQualifier(qualifier)
                .setTimestamp(1L)
                .setType(Cell.Type.Put)
                .setValue(value.getBytes(StandardCharsets.UTF_8))
                .build();
    }

    private static Result resultWith(String patientName, String visitDate) {
        byte[] row = "row-1".getBytes(StandardCharsets.UTF_8);
        List<Cell> cells = new ArrayList<>();
        if (patientName != null) {
            cells.add(buildCell(row, SchemaUtility.RAW_PHI_CF, SchemaUtility.PATIENT_NAME_COL, patientName));
        }
        if (visitDate != null) {
            cells.add(buildCell(row, SchemaUtility.METADATA_CF, SchemaUtility.VISIT_DATE_COL, visitDate));
        }
        cells.sort(CellComparator.getInstance());
        return Result.create(cells);
    }

    @Test
    void hashesPatientNameDeterministicallyAndEmitsVisitDate() throws Exception {
        PHIAnonymizationMapper mapper = new PHIAnonymizationMapper();
        CapturedContext<Text, Text> captured = new CapturedContext<>();
        TableMapper<Text, Text>.Context ctx = MapReduceTestHarness.mapContext(captured);

        mapper.map(new ImmutableBytesWritable("row-1".getBytes(StandardCharsets.UTF_8)),
                resultWith("Alice Smith", "2018-04-12"), ctx);

        assertEquals(1, captured.outputs().size());
        String expectedHash = PHIAnonymizationMapper.anonymizePatientName("Alice Smith");
        assertNotEquals("Alice Smith", expectedHash);
        assertEquals(expectedHash, captured.outputs().get(0).getKey().toString());
        assertEquals("2018-04-12", captured.outputs().get(0).getValue().toString());
        assertEquals(1L, captured.counter("PHIPipeline", "RECORDS_ANONYMIZED"));
        assertEquals(0L, captured.counter("PHIPipeline", "MISSING_DATA"));
    }

    @Test
    void skipsRecordsMissingPatientNameOrVisitDate() throws Exception {
        PHIAnonymizationMapper mapper = new PHIAnonymizationMapper();
        CapturedContext<Text, Text> captured = new CapturedContext<>();
        TableMapper<Text, Text>.Context ctx = MapReduceTestHarness.mapContext(captured);

        mapper.map(new ImmutableBytesWritable(), resultWith(null, "2024-01-01"), ctx);
        mapper.map(new ImmutableBytesWritable(), resultWith("Bob", null), ctx);
        mapper.map(new ImmutableBytesWritable(), resultWith("", "2024-01-01"), ctx);

        assertEquals(0, captured.outputs().size());
        assertEquals(3L, captured.counter("PHIPipeline", "MISSING_DATA"));
        assertEquals(0L, captured.counter("PHIPipeline", "RECORDS_ANONYMIZED"));
    }
}
