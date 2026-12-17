package ru.yandex.practicum.collector.serialization;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

@Component
public class AvroBinaryEncoder {

    public byte[] encode(SpecificRecordBase record) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        try {
            BinaryEncoder encoder =
                    EncoderFactory.get().binaryEncoder(output, null);

            SpecificDatumWriter<SpecificRecordBase> writer =
                    new SpecificDatumWriter<>(record.getSchema());

            writer.write(record, encoder);
            encoder.flush();

            return output.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to encode Avro record", e);
        }
    }
}