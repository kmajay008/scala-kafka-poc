
package com.poc

import com.poc.model.EventFactory
import com.poc.serialization.AvroSerializer

object Main {

  def main(args: Array[String]): Unit = {

    // Create event
    val event = EventFactory.createEvent(
      "ord-1001",
      "auto-producer-1",
      "USER_CREATED",
      "New user registered"
    )

    println("Original Event:")
    println(event)

    // Serialize
    val bytes = AvroSerializer.serialize(event)

    println(s"\nSerialized Avro bytes: ${bytes.length}")

    // Deserialize
    val decoded = AvroSerializer.deserialize(bytes)

    println("\nDeserialized Event:")
    println(decoded)

    // Verify
    assert(decoded.get("orderId").toString == "ord-1001")
    assert(decoded.get("eventType").toString == "USER_CREATED")

    println("\nAvro serialization/deserialization test PASSED!")
  }
}
