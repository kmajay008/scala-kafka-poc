
package com.poc.producer

import java.util.Properties
import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerRecord,
  Callback,
  RecordMetadata
}
import org.apache.kafka.common.serialization.ByteArraySerializer

class KafkaProducerService {

  private val props = new Properties()

  props.put("bootstrap.servers", "localhost:9092")
  props.put("key.serializer",
    "org.apache.kafka.common.serialization.StringSerializer")
  props.put("value.serializer",
    classOf[ByteArraySerializer].getName)

  props.put("acks", "all")
  props.put("retries", "3")
  props.put("enable.idempotence", "true")

  private val producer =
    new KafkaProducer[String, Array[Byte]](props)

  def publish(
      topic: String,
      key: String,
      payload: Array[Byte]
  ): Unit = {

    val record =
      new ProducerRecord[String, Array[Byte]](
        topic,
        key,
        payload
      )

    producer.send(record, new Callback {
      override def onCompletion(
          metadata: RecordMetadata,
          exception: Exception
      ): Unit = {

        if (exception != null) {
          println(s"Failed to publish event: ${exception.getMessage}")
        } else {
          println(
            s"Published event: topic=${metadata.topic()}, " +
            s"partition=${metadata.partition()}, " +
            s"offset=${metadata.offset()}"
          )
        }
      }
    })
  }

  def close(): Unit = {
    producer.close()
  }
}
