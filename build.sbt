name := "scala-retention-analytics"
version := "1.0.0"
scalaVersion := "2.12.18"

scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Xfatal-warnings"
)

libraryDependencies ++= Seq(
  "com.databricks" % "databricks-sdk-java" % "0.23.0",
  "org.apache.spark" %% "spark-core" % "3.5.0" % Provided,
  "org.apache.spark" %% "spark-sql" % "3.5.0" % Provided,
  "io.delta" %% "delta-spark" % "3.2.0" % Provided,
  "org.slf4j" % "slf4j-api" % "2.0.9",
  "org.slf4j" % "slf4j-log4j12" % "2.0.9" % Test,
  "org.scalatest" %% "scalatest" % "3.2.17" % Test
)
Compile / run / mainClass := Some("com.enterprise.retention.driver.ExtendedAnalytics")

    libraryDependencies += "io.unitycatalog" %% "unitycatalog-spark" % "0.2.1"
