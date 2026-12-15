
package com.poc.model

import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.avro.Schema
import scala.io.Source

object EventFactory {

  private lazy val schema: Schema = {
    val input = getClass.getResourceAsStream("/schemas/event.avsc")
    require(input != null, "Avro schema not found")

    try {
      new Schema.Parser().parse(input)
    } finally {
      input.close()
    }
  }

  def createEvent(
      orderId: String,
      source: String,
      eventType: String,
      message: String
  ): GenericRecord = {

    val record = new GenericData.Record(schema)

    record.put("orderId", orderId)
    record.put("source", source)
    record.put("eventType", eventType)
    record.put("message", message)
    record.put("timestamp", System.currentTimeMillis())

    record
  }
}
