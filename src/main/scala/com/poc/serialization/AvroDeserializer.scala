
package com.poc.serialization

import java.io.ByteArrayInputStream

import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory

object AvroDeserializer {

  private val schemaJson = scala.io.Source
    .fromResource("schemas/event.avsc")
    .mkString

  private val schema = new Schema.Parser().parse(schemaJson)

  def deserialize(bytes: Array[Byte]): GenericRecord = {

    val inputStream = new ByteArrayInputStream(bytes)

    val decoder = DecoderFactory.get().binaryDecoder(
      inputStream,
      null
    )

    val reader = new GenericDatumReader[GenericRecord](schema)

    reader.read(null, decoder)
  }
}
