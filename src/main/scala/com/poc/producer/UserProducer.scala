
package com.poc.producer

import com.poc.model.EventFactory
import com.poc.serialization.AvroSerializer

object UserProducer {

  def main(args: Array[String]): Unit = {

    val kafkaProducer = new KafkaProducerService()

    // Close Kafka producer when application shuts down
    sys.addShutdownHook {
      println("Shutting down UserProducer...")
      kafkaProducer.close()
    }

    var counter = 1

    println("UserProducer started...")

    // Automatically generate events every 5 seconds
    while (true) {

      val orderId = s"ord-${1000 + counter}"

      // Create event using common Avro schema
      val event = EventFactory.createEvent(
        orderId,
        "auto-producer-1",
        "USER_CREATED",
        s"New user registered - $counter"
      )

      // Convert GenericRecord into Avro binary
      val payload = AvroSerializer.serialize(event)

      // Publish event to Kafka
      kafkaProducer.publish(
        "business-events",
        orderId,
        payload
      )

      println(s"Generated USER_CREATED event: $orderId")

      counter += 1

      Thread.sleep(5000)
    }
  }
}
