
import Dependencies._

ThisBuild / scalaVersion := "2.13.16"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / organization := "com.poc"
ThisBuild / organizationName := "example"

lazy val root = (project in file("."))
  .settings(
    name := "scala-kafka-poc",

    libraryDependencies ++= Seq(
      kafkaClient,
      avro,
      slf4jSimple,
      munit % Test
    )
  )
