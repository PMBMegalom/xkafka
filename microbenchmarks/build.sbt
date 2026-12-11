// Measures parts of xkafka's record path without a broker, on each platform, with SMH (JMH's harness on the JVM), for example:
//   XKAFKA_VERSION=0.9.0 sbt "microbenchmarks/Jmh/run -foe true -rf json -rff jvm.json"
//   XKAFKA_VERSION=0.9.0 sbt "microbenchmarksNative/Jmh/run TaskBenchmark -foe true"
// Without `-foe true` a benchmark that fails leaves the run successful.

// The xkafka release measured, from Maven Central, or one published locally with `sbt publishLocal`.
val xkafkaVersion = sys.env.getOrElse("XKAFKA_VERSION", "0.8.0")

// Formatted as the rest of the repository.
ThisBuild / scalafmtConfig := (ThisBuild / baseDirectory).value.getParentFile / ".scalafmt.conf"

lazy val microbenchmarks = projectMatrix
  .in(file("."))
  .enablePlugins(JmhPlugin)
  .settings(
    name                                          := "xkafka-microbenchmarks",
    publish / skip                                := true,
    libraryDependencies += "io.github.pmbmegalom" %% "xkafka-client" % xkafkaVersion
  )
  .jvmPlatform(Seq("3.9.0"))
  .jsPlatform(Seq("3.9.0"))
  .nativePlatform(Seq("3.9.0"), Seq(nativeConfig ~= (_.withMode(scala.scalanative.build.Mode.releaseFull))))
