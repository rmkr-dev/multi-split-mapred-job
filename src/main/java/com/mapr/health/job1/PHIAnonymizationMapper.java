package com.mapr.health.job1;

import com.mapr.health.util.SchemaUtility;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.TableMapper;
import org.apache.hadoop.io.Text;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/**
 * Reads raw PHI from MapR-DB and outputs a key-value pair
 * for the next job's input.
 * Key: Anonymized Patient ID (Hash)
 * Value: Anonymized data string (non-PHI data)
 */
public class PHIAnonymizationMapper
    extends TableMapper<Text, Text> {

    private final Text outputKey = new Text();
    private final Text outputValue = new Text();
    private MessageDigest sha256Digest;

    @Override
    protected void setup(TableMapper<Text, Text>.Context context) throws IOException {
        sha256Digest = newSha256Digest();
    }

    @Override
    public void map(ImmutableBytesWritable rowKey, Result result, TableMapper<Text, Text>.Context context)
            throws IOException, InterruptedException {

        // 1. Extract Raw PHI and Metadata
        byte[] patientNameBytes = result.getValue(SchemaUtility.RAW_PHI_CF, SchemaUtility.PATIENT_NAME_COL);
        byte[] visitDateBytes = result.getValue(SchemaUtility.METADATA_CF, SchemaUtility.VISIT_DATE_COL);

        if (patientNameBytes == null || visitDateBytes == null
                || patientNameBytes.length == 0 || visitDateBytes.length == 0) {
            context.getCounter("PHIPipeline", "MISSING_DATA").increment(1);
            return; // Skip records with missing essential data
        }

        String patientName = new String(patientNameBytes, StandardCharsets.UTF_8);
        String visitDate = new String(visitDateBytes, StandardCharsets.UTF_8);

        // 2. Anonymization: Hash the Patient Name (a core PHI element)
        MessageDigest digest = sha256Digest != null ? sha256Digest : newSha256Digest();
        digest.reset();
        String anonymizedId = anonymizePatientName(patientName, digest);

        // 3. Prepare output for temporary MapR-FS location
        // Key: Hashed Patient ID
        // Value: All non-PHI/Anonymized data that needs to be retained (e.g., VISIT_DATE)
        outputKey.set(anonymizedId);
        outputValue.set(visitDate);

        context.write(outputKey, outputValue);
        context.getCounter("PHIPipeline", "RECORDS_ANONYMIZED").increment(1);
    }

    /** Hashes a patient name with SHA-256 and encodes it with Base64. */
    public static String anonymizePatientName(String patientName) throws IOException {
        return anonymizePatientName(patientName, newSha256Digest());
    }

    private static String anonymizePatientName(String patientName, MessageDigest digest) {
        byte[] hash = digest.digest(patientName.getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(hash);
    }

    private static MessageDigest newSha256Digest() throws IOException {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IOException("SHA-256 algorithm not found for anonymization.", e);
        }
    }
}
