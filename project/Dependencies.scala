
import sbt._

object Dependencies {

  // Kafka
  lazy val kafkaClient =
    "org.apache.kafka" % "kafka-clients" % "4.3.1"

  // Apache Avro
  lazy val avro =
    "org.apache.avro" % "avro" % "1.12.0"

  // Logging
  lazy val slf4jSimple =
    "org.slf4j" % "slf4j-simple" % "2.0.17"

  // Unit testing
  lazy val munit =
    "org.scalameta" %% "munit" % "0.7.29"
}
