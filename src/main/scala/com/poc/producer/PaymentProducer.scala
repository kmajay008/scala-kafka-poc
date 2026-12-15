
package com.poc.producer

import com.poc.model.EventFactory
import com.poc.serialization.AvroSerializer

object PaymentProducer {

  def main(args: Array[String]): Unit = {

    val kafkaProducer = new KafkaProducerService()

    sys.addShutdownHook {
      println("Shutting down PaymentProducer...")
      kafkaProducer.close()
    }

    var counter = 1

    println("PaymentProducer started...")

    // Generate payment events every 9 seconds
    while (true) {

      val orderId = s"ord-${3000 + counter}"

      val event = EventFactory.createEvent(
        orderId,
        "auto-producer-3",
        "PAYMENT_SUCCESS",
        s"Payment completed for Order A${200 + counter}"
      )

      val payload = AvroSerializer.serialize(event)

      kafkaProducer.publish(
        "business-events",
        orderId,
        payload
      )

      println(s"Generated PAYMENT_SUCCESS event: $orderId")

      counter += 1

      Thread.sleep(9000)
    }
  }
}
