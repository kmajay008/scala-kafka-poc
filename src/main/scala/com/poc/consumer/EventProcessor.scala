
package com.poc.consumer

import org.apache.avro.generic.GenericRecord

object EventProcessor {

  def process(event: GenericRecord): Unit = {

    val orderId = event.get("orderId").toString
    val source = event.get("source").toString
    val eventType = event.get("eventType").toString
    val message = event.get("message").toString
    val timestamp = event.get("timestamp").toString

    println("--------------------------------")
    println(s"Event Received: $eventType")
    println(s"Order ID      : $orderId")
    println(s"Source        : $source")
    println(s"Message       : $message")
    println(s"Timestamp     : $timestamp")

    eventType match {

      case "USER_CREATED" =>
        println(s"Processing user registration: $orderId")

      case "ORDER_PLACED" =>
        println(s"Processing order: $orderId")

      case "PAYMENT_SUCCESS" =>
        println(s"Processing successful payment: $orderId")

      case other =>
        println(s"Unknown event type: $other")
    }

    println("--------------------------------")
  }
}
