
package com.poc.serialization

import java.io.ByteArrayOutputStream
import org.apache.avro.Schema
import org.apache.avro.generic.{
  GenericDatumReader,
  GenericDatumWriter,
  GenericRecord
}
import org.apache.avro.io.{
  DecoderFactory,
  EncoderFactory
}

object AvroSerializer {

  // Load common Avro schema
  private lazy val schema: Schema = {
    val inputStream =
      getClass.getResourceAsStream("/schemas/event.avsc")

    require(inputStream != null, "Avro schema not found")

    try {
      new Schema.Parser().parse(inputStream)
    } finally {
      inputStream.close()
    }
  }

  // Serialize GenericRecord into Avro binary
  def serialize(record: GenericRecord): Array[Byte] = {

    val outputStream = new ByteArrayOutputStream()

    val writer =
      new GenericDatumWriter[GenericRecord](schema)

    val encoder =
      EncoderFactory.get().binaryEncoder(outputStream, null)

    writer.write(record, encoder)
    encoder.flush()

    outputStream.toByteArray
  }

  // Deserialize Avro binary into GenericRecord
  def deserialize(bytes: Array[Byte]): GenericRecord = {

    val reader =
      new GenericDatumReader[GenericRecord](schema)

    val decoder =
      DecoderFactory.get().binaryDecoder(bytes, null)

    reader.read(null, decoder)
  }
}
