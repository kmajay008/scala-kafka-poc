
package com.poc.consumer

import com.poc.serialization.AvroDeserializer
import java.util.Properties
import java.time.Duration

import org.apache.kafka.clients.consumer.{
  KafkaConsumer,
  ConsumerRecords
}

import org.apache.kafka.common.serialization.{
  StringDeserializer,
  ByteArrayDeserializer
}

class KafkaConsumerService {

  private val props = new Properties()

  props.put(
    "bootstrap.servers",
    "localhost:9092"
  )

  props.put(
    "group.id",
    "scala-event-consumer-group"
  )

  props.put(
    "key.deserializer",
    classOf[StringDeserializer].getName
  )

  props.put(
    "value.deserializer",
    classOf[ByteArrayDeserializer].getName
  )

  props.put(
    "auto.offset.reset",
    "earliest"
  )

  props.put(
    "enable.auto.commit",
    "false"
  )

  private val consumer =
    new KafkaConsumer[String, Array[Byte]](props)

  def subscribe(topic: String): Unit = {
    consumer.subscribe(java.util.Collections.singletonList(topic))
  }

  def pollRecords(): ConsumerRecords[String, Array[Byte]] = {
    consumer.poll(Duration.ofMillis(1000))
  }

  def close(): Unit = {
    consumer.close()
  }

def consumeAndProcess(topic: String): Unit = {

  subscribe(topic)

  println(s"Consumer subscribed to topic: $topic")

  try {

    while (true) {

      val records = pollRecords()

      val iterator = records.iterator()

      while (iterator.hasNext) {

        val record = iterator.next()

        try {

          val event = AvroDeserializer.deserialize(record.value())

          EventProcessor.process(event)

          // Commit only after successful processing
          consumer.commitSync()

        } catch {

          case ex: Exception =>
            println(
              s"Error processing message at offset ${record.offset()}: ${ex.getMessage}"
            )

            throw ex
        }
      }
    }

  } finally {
    close()
  }
}



}
