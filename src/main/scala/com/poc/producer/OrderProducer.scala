
package com.poc.producer

import com.poc.model.EventFactory
import com.poc.serialization.AvroSerializer

object OrderProducer {

  def main(args: Array[String]): Unit = {

    val kafkaProducer = new KafkaProducerService()

    sys.addShutdownHook {
      println("Shutting down OrderProducer...")
      kafkaProducer.close()
    }

    var counter = 1

    println("OrderProducer started...")

    // Generate order events every 7 seconds
    while (true) {

      val orderId = s"ord-${2000 + counter}"

      val event = EventFactory.createEvent(
        orderId,
        "auto-producer-2",
        "ORDER_PLACED",
        s"Order #A${100 + counter} placed"
      )

      val payload = AvroSerializer.serialize(event)

      kafkaProducer.publish(
        "business-events",
        orderId,
        payload
      )

      println(s"Generated ORDER_PLACED event: $orderId")

      counter += 1

      Thread.sleep(7000)
    }
  }
}
