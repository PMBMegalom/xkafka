import laika.helium.config.{HeliumIcon, IconLink}
import Librdkafka._
import NativeLibraries._
import Rocksdb._

ThisBuild / scalaVersion     := "3.9.0"
ThisBuild / tlBaseVersion    := "0.9"
ThisBuild / organization     := "io.github.pmbmegalom"
ThisBuild / organizationName := "Piermatteo Barambani Megalom"
ThisBuild / homepage         := Some(url("https://github.com/PMBMegalom/xkafka"))
ThisBuild / scmInfo          := Some(
  ScmInfo(
    url("https://github.com/PMBMegalom/xkafka"),
    "scm:git:https://github.com/PMBMegalom/xkafka.git",
    "scm:git:git@github.com:PMBMegalom/xkafka.git"
  )
)
ThisBuild / developers := List(
  tlGitHubDev("PMBMegalom", "Piermatteo Barambani Megalom")
)
ThisBuild / startYear       := Some(2026)
ThisBuild / licenses        := Seq("MIT" -> url("https://opensource.org/license/mit"))
ThisBuild / tlJdkRelease    := Some(17)
ThisBuild / tlFatalWarnings := true
// The site is published from release tags only, so it always documents the latest release.
ThisBuild / tlSitePublishBranch := None

val catsEffectVersion    = "3.7.1"
val catsTaglessVersion   = "0.16.6"
val fs2Version           = "3.16.0"
val circeVersion         = "0.14.17"
val http4sVersion        = "0.23.39"
val apacheAvroVersion    = "1.12.2"
val jacksonVersion       = "2.23.1"    // Apache Avro's own jackson has known vulnerabilities
val protobufJavaVersion  = "3.25.9"    // smithy4s's protobuf-java has known vulnerabilities
val confluentVersion     = "8.4.1"
val scalapbVersion       = "0.11.22"
val vulcanVersion        = "1.14.1"
val avro4sVersion        = "5.0.15"
val scalaJavaTimeVersion = "2.11.0"
val kafkaClientsVersion  = "4.4.0"
val koffiVersion         = "3.3.3"
val lz4JavaVersion       = "1.16.0"    // kafka-clients asks for 1.11.2, which has security advisories fixed in 1.11.4.
val snappyJavaVersion    = "1.1.10.12" // kafka-clients asks for 1.1.10.7, which has security advisories fixed in 1.1.10.9.
val nodeVersion          = "24"        // The Node.js release the JavaScript backend targets, matching .nvmrc.
val librdkafkaVersion    = "2.16.0"
val librdkafkaSha256     = "e6b61de61d3282879a88e4ee3d9f634a8b05bf78a9198dfc25c4820c0c9ed231"
val rocksdbVersion       = "10.10.1.1" // rocksdbjni on the JVM, and the libraries its jar carries on the others
val rocksdbSha256        = "e862cc37a22df8f1e7c12556f5141ce65d782af77e30aee1bd7d488d7c554fde"

val munitVersion           = "1.3.6"
val munitCatsEffectVersion = "2.2.1"
val munitScalacheckVersion = "1.3.1"
val catsLawsVersion        = "2.13.0"
val disciplineMunitVersion = "2.0.0"
val slf4jVersion           = "2.0.20"
val sbt2Version            = "2.1.2" // The newest sbt 2, which the plugin's scripted builds run on beside this build's own sbt

// The native libraries the JavaScript and Native backends build, from the releases pinned above; project/Librdkafka.scala and project/Rocksdb.scala
// build them and their npm packages.
val librdkafka = Librdkafka(librdkafkaVersion, librdkafkaSha256)
val rocksdb    = Rocksdb(rocksdbVersion, rocksdbSha256)

// The GitHub Actions workflow; project/CI.scala builds it.
CI.settings(librdkafka, nodeVersion, sbt2Version, client.js)

// Each Native link holds its whole program in memory, so at most two run at once, which keeps the links of every test project within sbt's heap.
Global / concurrentRestrictions += Tags.limit(NativeTags.Link, 2)

val commonSettings = Seq(
  headerLicense := Some(HeaderLicense.MIT("2026", "xkafka contributors")),
  scalacOptions += "-Wnonunit-statement",
  Compile / packageBin / mappings += (repositoryRoot / "LICENSE" -> "META-INF/LICENSE"),
  libraryDependencies ++= Seq(
    "org.typelevel" %%% "cats-effect"         % catsEffectVersion,
    "org.typelevel" %%% "cats-tagless-core"   % catsTaglessVersion,
    "co.fs2"        %%% "fs2-core"            % fs2Version,
    "org.scalameta" %%% "munit"               % munitVersion           % Test,
    "org.typelevel" %%% "munit-cats-effect"   % munitCatsEffectVersion % Test,
    "org.typelevel" %%% "cats-effect-testkit" % catsEffectVersion      % Test,
    "org.scalameta" %%% "munit-scalacheck"    % munitScalacheckVersion % Test,
    "org.typelevel" %%% "cats-laws"           % catsLawsVersion        % Test,
    "org.typelevel" %%% "discipline-munit"    % disciplineMunitVersion % Test
  )
)

lazy val kernel = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Full)
  .in(file("modules/kernel"))
  .settings(commonSettings)
  .settings(
    name        := "xkafka-kernel",
    description := "Portable data types and algebras for xkafka"
  )

lazy val schemaRegistry = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/schema-registry"))
  .dependsOn(kernel)
  .settings(commonSettings)
  .settings(
    name        := "xkafka-schema-registry",
    description := "Serdes that keep their schemas in a schema registry, for xkafka",
    libraryDependencies ++= Seq("io.circe" %%% "circe-core" % circeVersion, "io.circe" %%% "circe-jawn" % circeVersion)
  )

// The registry is reached through an HTTP client the application chooses; this module adapts http4s's.
lazy val schemaRegistryHttp4s = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/schema-registry-http4s"))
  // The broker tests write Avro, JSON Schema and Protobuf through the registry.
  .dependsOn(schemaRegistry, avro % Test, jsonSchema % Test, protobuf % Test)
  .settings(commonSettings)
  .settings(
    name                                 := "xkafka-schema-registry-http4s",
    description                          := "Reaches a schema registry through an http4s client, for xkafka",
    libraryDependencies += "org.http4s" %%% "http4s-client" % http4sVersion
  )
  // The broker tests reach a Confluent registry through Ember, which on Native needs s2n-tls, a library Ubuntu does not package, so they run on
  // the JVM and JavaScript.
  .platformsSettings(JVMPlatform, JSPlatform)(libraryDependencies += "org.http4s" %%% "http4s-ember-client" % http4sVersion % Test)
  // Ember imports Node's own modules.
  .jsSettings(scalaJSLinkerConfig ~= (_.withModuleKind(ModuleKind.CommonJSModule)))

// Members of a streams application ask each other for what their stores hold through an HTTP client and route the application chooses; this module
// gives them over http4s.
lazy val streamsHttp4s = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/streams-http4s"))
  .dependsOn(kernel)
  .settings(commonSettings)
  .settings(
    name        := "xkafka-streams-http4s",
    description := "Queries between the members of an xkafka streams application over http4s",
    // 0.7.0 was released without this module, so MiMa has no earlier version of it to compare.
    tlVersionIntroduced                  := Map("3" -> "0.7.1"),
    libraryDependencies += "org.http4s" %%% "http4s-client" % http4sVersion
  )

lazy val avro = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/avro"))
  // The registry's tests keep an in-memory registry, which the Avro serdes' tests use too.
  .dependsOn(schemaRegistry % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name        := "xkafka-avro",
    description := "Avro schemas and codecs, derived from Scala types, for xkafka"
  )
  // Apache Avro, which xkafka's encoding and schema resolution are checked against, and Confluent's Avro serializer, which its records are, run on
  // the JVM alone.
  .jvmSettings(
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies ++= Seq(
      "org.apache.avro" % "avro"                  % apacheAvroVersion % Test,
      "io.confluent"    % "kafka-avro-serializer" % confluentVersion  % Test
    )
  )
  // The JVM has java.time, which Avro's dates and times are read into; JavaScript and Native take it from scala-java-time.
  .platformsSettings(JSPlatform, NativePlatform)(libraryDependencies += "io.github.cquiroz" %%% "scala-java-time" % scalaJavaTimeVersion)

lazy val jsonSchema = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/json-schema"))
  .dependsOn(schemaRegistry % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name        := "xkafka-json-schema",
    description := "JSON Schema schemas and codecs, derived from Scala types, for xkafka"
  )
  // Confluent's JSON Schema serializer, which validates values against schemas and checks schemas' compatibility, runs on the JVM alone.
  .jvmSettings(
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies += "io.confluent" % "kafka-json-schema-serializer" % confluentVersion % Test
  )
  // The JVM has java.time, which dates and times are read into; JavaScript and Native take it from scala-java-time.
  .platformsSettings(JSPlatform, NativePlatform)(libraryDependencies += "io.github.cquiroz" %%% "scala-java-time" % scalaJavaTimeVersion)

lazy val protobuf = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/protobuf"))
  .dependsOn(schemaRegistry % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name        := "xkafka-protobuf",
    description := "Protobuf schemas and codecs, derived from Scala types, for xkafka"
  )
  // Confluent's Protobuf serializer, which parses schemas, checks their compatibility and writes records with protobuf-java, runs on the JVM alone.
  .jvmSettings(
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies += "io.confluent" % "kafka-protobuf-serializer" % confluentVersion % Test
  )
  // The JVM has java.time, which dates and times are read into; JavaScript and Native take it from scala-java-time.
  .platformsSettings(JSPlatform, NativePlatform)(libraryDependencies += "io.github.cquiroz" %%% "scala-java-time" % scalaJavaTimeVersion)

lazy val protobufScalapb = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/protobuf-scalapb"))
  .dependsOn(protobuf % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name                := "xkafka-protobuf-scalapb",
    description         := "Protobuf messages generated by ScalaPB, written and read with the schemas a schema registry keeps",
    tlVersionIntroduced := Map("3" -> "0.8.0"),
    libraryDependencies ++= Seq(
      "com.thesamet.scalapb" %%% "scalapb-runtime" % scalapbVersion,
      // The well-known types' files, which the tests' .proto files import.
      "com.thesamet.scalapb" %%% "scalapb-runtime" % scalapbVersion % "protobuf"
    ),
    // The tests' messages are generated from the .proto files every platform shares.
    Test / PB.protoSources := Seq((ThisBuild / baseDirectory).value / "modules/protobuf-scalapb/shared/src/test/protobuf"),
    Test / PB.targets      := Seq(scalapb.gen(scala3Sources = true) -> (Test / sourceManaged).value / "scalapb"),
    // The code ScalaPB generates is not held to xkafka's warnings.
    Test / scalacOptions += "-Wconf:src=src_managed/.*:s"
  )
  // Confluent's Protobuf serializer, which the messages are checked against, runs on the JVM alone.
  .jvmSettings(
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies += "io.confluent" % "kafka-protobuf-serializer" % confluentVersion % Test
  )

// Types smithy4s generates from Smithy files, written and read by smithy4s's own codecs; the tests' types are generated from shared Smithy files.
lazy val xkafkaSmithy4s = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/smithy4s"))
  .enablePlugins(Smithy4sCodegenPlugin)
  .dependsOn(jsonSchema % "compile->compile;test->test", protobuf % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(Smithy4sCodegenPlugin.defaultSettings(Test))
  .settings(
    name                := "xkafka-smithy4s",
    description         := "Types smithy4s generates, written and read by smithy4s with the schemas a schema registry keeps",
    tlVersionIntroduced := Map("3" -> "0.8.0"),
    libraryDependencies ++= Seq("json", "protobuf").map(module => "com.disneystreaming.smithy4s" %%% s"smithy4s-$module" % smithy4sVersion.value),
    Test / smithy4sInputDirs := Seq((ThisBuild / baseDirectory).value / "modules/smithy4s/shared/src/test/smithy"),
    // The code smithy4s generates is not held to xkafka's warnings.
    Test / scalacOptions += "-Wconf:src=src_managed/.*:s"
  )
  // Confluent's JSON Schema and Protobuf serializers, which check values and files against schemas, run on the JVM alone.
  .jvmSettings(
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies += "com.google.protobuf" % "protobuf-java" % protobufJavaVersion,
    libraryDependencies ++= Seq("json-schema", "protobuf").map(format => "io.confluent" % s"kafka-$format-serializer" % confluentVersion % Test)
  )

// vulcan, and the Apache Avro it writes with, run on the JVM alone.
lazy val avroVulcan = project
  .in(file("modules/avro-vulcan"))
  .dependsOn(avro.jvm % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name                := "xkafka-avro-vulcan",
    description         := "Avro values that vulcan's codecs write and read, with the schemas a schema registry keeps",
    tlVersionIntroduced := Map("3" -> "0.8.0"),
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies ++= Seq(
      "com.github.fd4s" %% "vulcan"                % vulcanVersion,
      "org.apache.avro"  % "avro"                  % apacheAvroVersion,
      "io.confluent"     % "kafka-avro-serializer" % confluentVersion % Test
    )
  )

// avro4s, and the Apache Avro it writes with, run on the JVM alone. avro4s asks for Apache Avro 1.11; the module brings 1.12.
lazy val avro4s = project
  .in(file("modules/avro4s"))
  .dependsOn(avro.jvm % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name                := "xkafka-avro4s",
    description         := "Avro values that avro4s's encoders and decoders write and read, with the schemas a schema registry keeps",
    tlVersionIntroduced := Map("3" -> "0.8.0"),
    resolvers += "Confluent" at "https://packages.confluent.io/maven/",
    libraryDependencies ++= Seq(
      "com.sksamuel.avro4s"       %% "avro4s-core"           % avro4sVersion,
      "org.apache.avro"            % "avro"                  % apacheAvroVersion,
      "com.fasterxml.jackson.core" % "jackson-databind"      % jacksonVersion,
      "io.confluent"               % "kafka-avro-serializer" % confluentVersion % Test
    )
  )

lazy val client = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .in(file("modules/client"))
  .enablePlugins(BuildInfoPlugin)
  .dependsOn(kernel)
  .settings(commonSettings)
  .settings(
    name        := "xkafka-client",
    description := "Cross-platform functional Kafka client for Scala",
    Compile / packageBin / mappings += (repositoryRoot / "THIRD_PARTY_NOTICES.md" -> "META-INF/THIRD_PARTY_NOTICES.md"),
    // The release the group connection names to the broker.
    buildInfoPackage := "xkafka.internal",
    buildInfoKeys    := Seq[BuildInfoKey](version, "rocksdb" -> rocksdb.release, "rocksdbjni" -> rocksdbVersion),
    buildInfoOptions ++= Seq(BuildInfoOption.PackagePrivate, BuildInfoOption.ConstantValue)
  )
  // The JavaScript and Native builds both build the pinned librdkafka, and take their RocksDB library from the jar the JVM client resolves.
  .platformsSettings(JSPlatform, NativePlatform)(
    librdkafkaArchive := librdkafka.fetch(streams.value.log),
    rocksdbJar        := rocksdb.verifiedJar((LocalProject("clientJVM") / update).value)
  )
  .jsConfigure(
    _.enablePlugins(ScalaJSBundlerPlugin)
  )
  .jsSettings(
    Compile / npmDependencies ++= Seq("koffi" -> koffiVersion, "@xkafka/librdkafka" -> librdkafka.shimId, "@xkafka/rocksdb" -> rocksdb.shimId),
    Compile / additionalNpmConfig += "license" -> scalajsbundler.util.JSON.str("MIT"),
    // koffi's install script only compiles koffi from source where no prebuilt binary matches the platform, and every platform xkafka
    // supports has one, so the script is declined.
    Compile / additionalNpmConfig += "allowScripts" -> scalajsbundler.util.JSON.obj(s"koffi@$koffiVersion" -> scalajsbundler.util.JSON.bool(false)),
    Test / additionalNpmConfig                      := (Compile / additionalNpmConfig).value,
    librdkafka.jsSettings(nodeVersion, koffiVersion),
    rocksdb.jsSettings(nodeVersion, koffiVersion),
    // The tests ask for the local copies beside the published versions, and the resolutions settle those conflicts in their favour.
    Test / npmResolutions := Map(
      "@xkafka/librdkafka" -> s"file:${npmLibrdkafkaLocal.value.getAbsolutePath}",
      "@xkafka/rocksdb"    -> s"file:${npmRocksdbLocal.value.getAbsolutePath}"
    ),
    Test / npmDependencies ++= (Test / npmResolutions).value.toSeq,
    // npm links a local directory without installing what it depends on, so the local copies are installed as packages instead.
    Test / npmExtraArgs ++= Seq("--install-links"),
    // The published jar lists its npm dependencies for every configuration, and an application's tests install a library's test dependencies too,
    // so the local copy above is taken out of the list the jar carries.
    Compile / packageBin / mappings := {
      import scalajsbundler.NpmDependencies
      val manifest = NpmDependencies.manifestFileName
      val locals   = (Test / npmResolutions).value.toSet
      (Compile / packageBin / mappings).value.map {
        case (file, `manifest`) =>
          val listed    = play.api.libs.json.Json.parse(IO.read(file)).as(NpmDependencies.serializer)
          val published = listed.copy(testDependencies = listed.testDependencies.filterNot(locals))
          NpmDependencies.writeManifest(published, target.value / "published-npm-dependencies") -> manifest
        case other => other
      }
    },
    // npm keeps an installed local package, through its locks, even after the path it is asked for changes, so one from an earlier library
    // identity is removed along with the locks that name it.
    Test / npmUpdate := (Test / npmUpdate).dependsOn(npmLibrdkafka, forgetStaleLibrdkafka, npmRocksdb, forgetStaleRocksdb).value,
    // The identities of the libraries this build was made with, which the loaded libraries must report, and the RocksDB release.
    buildInfoKeys ++= Seq[BuildInfoKey]("shim" -> librdkafka.shimId, "rocksdbShim" -> rocksdb.shimId)
  )
  .nativeSettings(librdkafka.nativeSettings, rocksdb.nativeSettings)
  .jvmSettings(
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients" % kafkaClientsVersion,
      // Only an application keeping its stores on disk needs RocksDB, and adds it itself.
      "org.rocksdb"       % "rocksdbjni"               % rocksdbVersion      % Optional,
      "at.yawk.lz4"       % "lz4-java"                 % lz4JavaVersion,
      "org.xerial.snappy" % "snappy-java"              % snappyJavaVersion,
      "org.slf4j"         % "slf4j-nop"                % slf4jVersion        % Test,
      "org.apache.kafka"  % "kafka-streams"            % kafkaClientsVersion % Test,
      "org.apache.kafka"  % "kafka-streams-test-utils" % kafkaClientsVersion % Test
    )
  )

// Scala sources generated from schema files where a build compiles, so it runs on the JVM alone; the sources need only the format's module.
lazy val codegen = project
  .in(file("modules/codegen"))
  .dependsOn(avro.jvm)
  .settings(commonSettings)
  .settings(
    name                := "xkafka-codegen",
    description         := "Scala sources generated from Avro and JSON Schema files, for xkafka",
    tlVersionIntroduced := Map("3" -> "0.8.0"),
    libraryDependencies ++= Seq(
      "org.apache.avro"            % "avro"             % apacheAvroVersion,
      "org.apache.avro"            % "avro-idl"         % apacheAvroVersion,
      "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
      // Apache Avro logs through SLF4J, which otherwise says it has nowhere to log; the generator says what it has to say itself.
      "org.slf4j" % "slf4j-nop" % slf4jVersion
    ),
    // So that a launcher such as Coursier's runs the generator from its jar.
    Compile / packageBin / packageOptions += Package.MainClass("xkafka.codegen.Main")
  )

// The sbt plugin that runs xkafka-codegen where a build compiles, for sbt 1, whose plugins are in Scala 2.12, and sbt 2, whose plugins are in Scala 3.
lazy val sbtCodegen = project
  .in(file("modules/sbt-codegen"))
  .enablePlugins(SbtPlugin)
  .settings(
    name                          := "sbt-xkafka-codegen",
    description                   := "Scala classes generated from Avro and JSON Schema files by xkafka-codegen, where sbt compiles",
    headerLicense                 := Some(HeaderLicense.MIT("2026", "xkafka contributors")),
    scalaVersion                  := "2.12.21",
    crossScalaVersions            := Seq("2.12.21", "3.9.0"),
    pluginCrossBuild / sbtVersion := (if (scalaBinaryVersion.value == "2.12") "1.10.11" else "2.1.0"),
    tlVersionIntroduced           := Map("2.12" -> "0.8.0", "3" -> "0.8.0"),
    // The plugin takes none of the other modules' common settings, so it carries the licence as their jars do.
    Compile / packageBin / mappings += (repositoryRoot / "LICENSE" -> "META-INF/LICENSE"),
    // The scripted builds run on this build's own sbt and on the newest sbt 2, with this build's xkafka-codegen and format modules published locally.
    scriptedSbt := (if (scalaBinaryVersion.value == "2.12") sbtVersion.value else sbt2Version),
    scriptedLaunchOpts ++= Seq("-Xmx2g", s"-Dplugin.version=${version.value}"),
    scriptedBufferLog    := false,
    scriptedDependencies :=
      scriptedDependencies
        .dependsOn(
          kernel.jvm / publishLocal,
          schemaRegistry.jvm / publishLocal,
          avro.jvm / publishLocal,
          jsonSchema.jvm / publishLocal,
          codegen / publishLocal
        )
        .value,
    // The plugin runs the xkafka-codegen of its own version.
    Compile / sourceGenerators += Def.task {
      val file = (Compile / sourceManaged).value / "xkafka" / "sbtcodegen" / "PluginVersion.scala"
      IO.write(
        file,
        s"""package xkafka.sbtcodegen

private[sbtcodegen] object PluginVersion {
  val value = "${version.value}"
}
"""
      )
      Seq(file)
    }.taskValue
  )

// Classes xkafka-codegen writes from the test schemas while this project compiles, run on every platform. The generator runs in a JVM of its own,
// as builds run it.
lazy val codegenTests = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Full)
  .in(file("modules/codegen-tests"))
  .enablePlugins(NoPublishPlugin)
  .dependsOn(avro % "compile->compile;test->test", jsonSchema % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    Compile / sourceGenerators += Def.task {
      val output                             = (Compile / sourceManaged).value / "xkafka-codegen"
      val schemas                            = (ThisBuild / baseDirectory).value / "modules/codegen-tests/shared/src/main"
      val run                                = new ForkRun(ForkOptions())
      def generate(arguments: String*): Unit =
        run.run("xkafka.codegen.Main", (codegen / Compile / fullClasspath).value.files, arguments, streams.value.log).get
      IO.delete(output)
      generate("--json-package", "example.json.untitled", output.toString, (schemas / "avro").toString, (schemas / "json-schema").toString)
      generate("--json-package", "example.json.decimal", "--json-big-decimals", output.toString, (schemas / "json-schema-decimal").toString)
      (output ** "*.scala").get
    }.taskValue
  )
  // Apache Avro, which the generated classes' schemas and records are checked against, runs on the JVM alone.
  .jvmSettings(libraryDependencies ++= Seq(
    "org.apache.avro" % "avro"     % apacheAvroVersion % Test,
    "org.apache.avro" % "avro-idl" % apacheAvroVersion % Test
  ))

// Classes avrohugger generates from the test schemas, set up as other-libraries.md says, whose derived schemas are checked against the files, on every
// platform. The tests read each .avsc file's text from an object generated beside them.
lazy val avrohuggerTests = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Full)
  .in(file("modules/avrohugger-tests"))
  .enablePlugins(NoPublishPlugin)
  .dependsOn(avro)
  .settings(commonSettings)
  .settings(
    Compile / avroSourceDirectories := Seq((baseDirectory.value / ".." / "shared" / "src" / "main" / "avro").getCanonicalFile),
    Compile / avroScalaCustomTypes  := avrohugger.format.Standard.defaultTypes.copy(
      `enum` = avrohugger.types.ScalaCaseObjectEnum,
      union = avrohugger.types.OptionScala3UnionType
    ),
    Compile / sourceGenerators += (Compile / avroScalaGenerate).taskValue,
    Test / sourceGenerators += Def.task {
      val files  = ((ThisBuild / baseDirectory).value / "modules/avrohugger-tests/shared/src/main/avro" * "*.avsc").get.sortBy(_.getName)
      val output = (Test / sourceManaged).value / "AvroFiles.scala"
      val quote  = "\""
      val texts  = files.map(file => s"    $quote${file.getName}$quote -> ${quote * 3}${IO.read(file)}${quote * 3}").mkString(",\n")
      IO.write(
        output,
        s"package example.avrohugger\n\n/** The test .avsc files' texts, by file name. */\nobject AvroFiles:\n  val texts: Map[String, String] = Map(\n$texts\n  )\n"
      )
      Seq(output)
    }.taskValue
  )

// Java Kafka Streams' partitioners and processors in xkafka's streams programs, published for the JVM.
lazy val streamsJava = project
  .in(file("modules/streams-java"))
  .dependsOn(client.jvm % "compile->compile;test->test")
  .settings(commonSettings)
  .settings(
    name        := "xkafka-streams-java",
    description := "Java Kafka Streams' partitioners and processors in xkafka streams programs, on the JVM",
    libraryDependencies ++= Seq("org.apache.kafka" % "kafka-streams" % kafkaClientsVersion)
  )

// The Kafka Streams application the broker tests run beside xkafka's streams group members; scripts/integration-test.sh starts it, and only it
// builds this project, which the root does not aggregate.
lazy val streamsFixture = project
  .in(file("modules/streams-fixture"))
  .enablePlugins(NoPublishPlugin)
  .settings(
    headerLicense := Some(HeaderLicense.MIT("2026", "xkafka contributors")),
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-streams" % kafkaClientsVersion,
      "org.slf4j"        % "slf4j-nop"     % slf4jVersion
    ),
    Compile / mainClass := Some("xkafka.fixture.StreamsFixture"),
    fork                := true
  )

lazy val docs = project
  .in(file("site"))
  .enablePlugins(TypelevelSitePlugin)
  .dependsOn(client.jvm, streamsJava, streamsHttp4s.jvm, schemaRegistryHttp4s.jvm, avro.jvm, avroVulcan, avro4s, jsonSchema.jvm, protobuf.jvm)
  .settings(
    // The examples of querying stores show an HTTP connection between members, so the site depends on http4s's server and Ember client; of the
    // published modules, only xkafka-schema-registry-http4s depends on http4s, and on its client alone.
    libraryDependencies ++= Seq("ember-server", "ember-client", "dsl").map(module => "org.http4s" %% s"http4s-$module" % http4sVersion),
    tlSiteHelium := tlSiteHelium.value.site.topNavigationBar(
      homeLink = IconLink.external("https://github.com/PMBMegalom/xkafka", HeliumIcon.home)
    )
  )

lazy val root =
  tlCrossRootProject.aggregate(
    kernel,
    client,
    schemaRegistry,
    schemaRegistryHttp4s,
    avro,
    jsonSchema,
    protobuf,
    protobufScalapb,
    avroVulcan,
    avro4s,
    xkafkaSmithy4s,
    codegen,
    codegenTests,
    avrohuggerTests,
    sbtCodegen,
    streamsHttp4s,
    streamsJava
  ).settings(name := "xkafka")
