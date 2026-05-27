name := "bilibili-opinion-streaming"
version := "1.0.0"
scalaVersion := "2.13.10"

// ============================================================
// Spark & Kafka (provided scope = provided by cluster)
// ============================================================
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-streaming" % "3.3.1" % "provided",
  "org.apache.spark" %% "spark-streaming-kafka-0-10" % "3.3.1",
  "org.apache.spark" %% "spark-sql" % "3.3.1" % "provided",
  "org.apache.spark" %% "spark-core" % "3.3.1" % "provided"
)

// Kafka clients
libraryDependencies += "org.apache.kafka" % "kafka-clients" % "3.3.1"

// JSON parsing (Jackson with Scala module)
libraryDependencies ++= Seq(
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.13.4",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.13.4.2",
  "com.fasterxml.jackson.core" % "jackson-core" % "2.13.4"
)

// MySQL JDBC
libraryDependencies += "mysql" % "mysql-connector-java" % "8.0.33"

// SQLite JDBC (fault tolerance buffer)
libraryDependencies += "org.xerial" % "sqlite-jdbc" % "3.41.2.2"

// CLI argument parsing
libraryDependencies += "com.github.scopt" %% "scopt" % "4.1.0"

// ============================================================
// Assembly plugin for fat JAR
// ============================================================
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case "reference.conf" => MergeStrategy.concat
  case x => MergeStrategy.first
}

// JVM options
javacOptions ++= Seq("-source", "11", "-target", "11")
scalacOptions ++= Seq("-target:11", "-deprecation", "-feature")

// Exclude provided deps from assembly
assembly / assemblyOption := (assembly / assemblyOption).value
  .withIncludeScala(false)
  .withIncludeDependency(true)
