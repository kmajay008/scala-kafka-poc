package com.poc.consumer

object ConsumerMain {

  def main(args: Array[String]): Unit = {

    val consumer = new KafkaConsumerService()

    println("Starting Kafka Event Consumer...")

    consumer.consumeAndProcess("business-events")
  }
}