import laika.helium.config.{HeliumIcon, IconLink}
import org.typelevel.sbt.gha.{Permissions, PermissionValue}
import Librdkafka._
import NativeLibraries._
import Rocksdb._

ThisBuild / scalaVersion     := "3.9.0"
ThisBuild / tlBaseVersion    := "0.8"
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

val catsEffectVersion    = "3.7.1"
val catsTaglessVersion   = "0.16.6"
val fs2Version           = "3.16.0"
val circeVersion         = "0.14.17"
val http4sVersion        = "0.23.39"
val apacheAvroVersion    = "1.12.2"
val jacksonVersion       = "2.23.0"    // Apache Avro's own jackson has known vulnerabilities
val protobufJavaVersion  = "3.25.9"    // smithy4s's protobuf-java has known vulnerabilities
val confluentVersion     = "8.4.1"
val scalapbVersion       = "0.11.21"
val vulcanVersion        = "1.14.1"
val avro4sVersion        = "5.0.15"
val scalaJavaTimeVersion = "2.11.0"
val kafkaClientsVersion  = "4.4.0"
val koffiVersion         = "3.3.3"
val lz4JavaVersion       = "1.15.0"    // kafka-clients asks for 1.11.2, which has security advisories fixed in 1.11.4.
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

// The native libraries the JavaScript and Native backends build, from the releases pinned above; project/Librdkafka.scala and project/Rocksdb.scala
// build them and their npm packages.
val librdkafka = Librdkafka(librdkafkaVersion, librdkafkaSha256)
val rocksdb    = Rocksdb(rocksdbVersion, rocksdbSha256)

/** A file of this repository as the workflow names it, relative to the repository root. */
def repositoryPath(file: File): String =
  IO.relativize(repositoryRoot.getCanonicalFile, file.getCanonicalFile).getOrElse(sys.error(s"$file is outside the repository"))

val setupNode = WorkflowStep.Use(
  UseRef.Public("actions", "setup-node", "v7"),
  name = Some("Setup Node.js"),
  params = Map(
    "node-version-file"     -> ".nvmrc",
    "cache"                 -> "npm",
    "cache-dependency-path" -> "build.sbt"
  )
)
val publishedArtifactCondition = "github.event_name != 'pull_request' && (startsWith(github.ref, 'refs/tags/v') || github.ref == 'refs/heads/main')"

// librdkafka is built with TLS and compression, which need these headers present before the Native build runs.
val installNativeDependencies = WorkflowStep.Run(
  List("sudo apt-get update", "sudo apt-get install --yes libssl-dev zlib1g-dev libzstd-dev"),
  name = Some("Install librdkafka system dependencies"),
  cond = Some("startsWith(matrix.os, 'ubuntu')")
)

// The JavaScript backend's library takes minutes to build, mostly compiling OpenSSL, so the librdkafka build behind it is kept between runs.
// Only what linking the library and packaging it read is kept: the whole build is gigabytes, which pushes the repository's caches out.
// The cache action takes its paths as one string, a path per line.
def cacheLibrdkafkaLibrary = Def.setting {
  val built = Seq(
    ".librdkafka-static-built",
    "source/src/librdkafka-static.a",
    "source/src/rdkafka.h",
    "source/src/rdkafka_mock.h",
    "source/mklove/deps/dest/usr/include"
  )
  val licenses = Seq(
    "source/LICENSES.txt",
    "source/mklove/deps/src/libcrypto/LICENSE.txt",
    "source/mklove/deps/src/libzstd/LICENSE",
    "source/mklove/deps/src/zlib/LICENSE"
  )
  val paths = (built ++ licenses).map((client.js / librdkafkaLibraryBuild).value / _) ++ built.map((client.js / librdkafkaMuslBuild).value / _)
  // The key names what the kept build is made from: the librdkafka release, the script that builds it, and the Alpine container the musl build
  // runs in, with the packages it installs there. The shim is compiled after the cache is restored, so it is not among them.
  val musl = s"node$nodeVersion-${sha256(Librdkafka.muslPackages.mkString(" ").getBytes("UTF-8")).take(12)}"
  WorkflowStep.Use(
    UseRef.Public("actions", "cache", "v6"),
    name = Some("Cache the librdkafka library build"),
    params = Map(
      "path" -> paths.map(repositoryPath).mkString("\n"),
      "key"  ->
        (s"librdkafka-library-$${{ runner.os }}-$${{ runner.arch }}-$librdkafkaVersion-${librdkafkaSha256.take(12)}-$musl-" +
          "${{ hashFiles('scripts/build-librdkafka-library.sh') }}")
    )
  )
}

ThisBuild / githubWorkflowBuildPreamble += setupNode.withCond(
  Some("matrix.project == 'rootJS'")
)
// Linking the Native tests takes more than sbt's default heap of 1 GB.
ThisBuild / githubWorkflowEnv += "SBT_OPTS" -> "-Xmx4g"
// Each Native link holds its whole program in memory, so at most two run at once, which keeps the links of every test project within that heap.
Global / concurrentRestrictions += Tags.limit(NativeTags.Link, 2)

ThisBuild / githubWorkflowOSes := Seq("ubuntu-24.04", "macos-latest")

// The dependencies job resolves the build's dependencies once a run and caches them, and every job that runs sbt waits for it and only restores
// them. When each job resolved them itself, a change to the build sent some twenty jobs to Maven Central at once, which answered with HTTP 429,
// and whichever job finished first saved the cache, without what only other jobs had fetched.
// sbt fetches some artifacts only when a task needs them, so the job also runs the tasks that fetch the compiler bridges, scalafmt, the code
// generators' tools, the Scala.js linkers and the releases MiMa compares with; with these, every sbt command the workflow runs works offline,
// except that a macOS job fetches its own protoc. The streams fixture and the site are not aggregated by the root, so they are resolved by name.
// The librdkafka release, which the build downloads itself, is kept with them.
// One cache serves Linux and macOS on either architecture, so Coursier is told to keep its cache on macOS where it does on Linux.
val dependencyCachePaths = List("~/.cache/coursier/v1", "~/.sbt", "!~/.sbt/**/*.lock", repositoryPath(downloads)).mkString("\n")
val dependencyCacheKey   = "sbt-dependencies-${{ hashFiles('**/*.sbt', '**/project/build.properties', '**/project/*.scala', '.scalafmt.conf') }}"
val resolveDependencies  = List(
  "+update",
  "streamsFixture/update",
  "docs/update",
  "scalafmtSbtCheck",
  "kernelJVM/scalaCompilerBridgeBinaryJar",
  "sbtCodegen/compile",
  "Test/managedSources",
  "rootJS/scalaJSLinkerImpl",
  "clientJS/librdkafkaArchive",
  "mimaPreviousClassfiles"
)
val dependencyCacheId = "dependency-cache"

def dependencyCache(action: String, name: String, params: (String, String)*): WorkflowStep.Use = WorkflowStep.Use(
  UseRef.Public("actions", s"cache/$action", "v6"),
  name = Some(name),
  params = Map("path" -> dependencyCachePaths, "key" -> dependencyCacheKey) ++ params
)
val coursierCacheAsOnLinux = WorkflowStep.Run(
  List("""echo "COURSIER_CACHE=$HOME/.cache/coursier/v1" >> "$GITHUB_ENV""""),
  name = Some("Keep Coursier's cache where Linux keeps it")
)
val restoreDependencies = dependencyCache("restore", "Restore the build's dependencies")

def isSetupJava(ref: UseRef): Boolean = ref match {
  case UseRef.Public("actions", "setup-java", _) => true
  case _                                         => false
}

// setup-java caches nothing, and the update each job ran on a cache miss becomes the restore.
ThisBuild / githubWorkflowJobSetup ~=
  (_.flatMap {
    case step: WorkflowStep.Use if isSetupJava(step.ref)            => List(step.withParams(step.params - "cache"))
    case step: WorkflowStep.Sbt if step.commands == List("+update") => List(coursierCacheAsOnLinux, restoreDependencies)
    case step                                                       => List(step)
  })

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "dependencies",
  name = "Dependencies",
  steps = githubWorkflowJobSetup.value.toList.flatMap {
    case step if step == restoreDependencies =>
      val missing = Some(s"steps.$dependencyCacheId.outputs.cache-hit != 'true'")
      List(
        dependencyCache("restore", "Look for the build's dependencies", "lookup-only" -> "true").withId(Some(dependencyCacheId)),
        WorkflowStep.Sbt(resolveDependencies, name = Some("Resolve the build's dependencies"), cond = missing),
        dependencyCache("save", "Save the build's dependencies").withCond(missing)
      )
    case step => List(step)
  },
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  sbtStepPreamble = Nil,
  javas = List(JavaSpec.temurin("17")),
  timeoutMinutes = Some(30)
)

// A failure on one entry cancels the others, so nothing waits on a matrix that has already failed.
ThisBuild / githubWorkflowBuildMatrixFailFast := Some(true)

// Only the Native build is worth running twice: it is the one whose result depends on the host toolchain.
ThisBuild / githubWorkflowBuildMatrixExclusions ++= Seq(
  MatrixExclude(Map("os" -> "macos-latest", "project" -> "rootJVM")),
  MatrixExclude(Map("os" -> "macos-latest", "project" -> "rootJS"))
)

ThisBuild / githubWorkflowBuildPreamble += installNativeDependencies.withCond(
  Some("matrix.project == 'rootNative' && startsWith(matrix.os, 'ubuntu')")
)
// Homebrew keeps these keg-only, which the build already accounts for when it locates them.
ThisBuild / githubWorkflowBuildPreamble += WorkflowStep.Run(
  List("brew install openssl@3 zstd zlib"),
  name = Some("Install librdkafka system dependencies"),
  cond = Some("matrix.project == 'rootNative' && startsWith(matrix.os, 'macos')")
)
ThisBuild / githubWorkflowBuildPreamble += cacheLibrdkafkaLibrary.value.withCond(Some("matrix.project == 'rootJS'"))

// The jobs below build with the one Scala version the project has, so they need neither a Scala axis in their matrix nor the `++` that selects it.
ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "npm-librdkafka",
  name = "Prebuilt librdkafka libraries",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    setupNode,
    cacheLibrdkafkaLibrary.value,
    WorkflowStep.Sbt(
      List("clientJS/testOnly xkafka.LibrdkafkaPlatformSuite"),
      name = Some("Build this platform's library and load it through its npm package")
    ),
    WorkflowStep.Sbt(
      List("clientJS/npmLibrdkafkaMusl"),
      name = Some("Build the musl library in Alpine and check that it loads there"),
      cond = Some("runner.os == 'Linux'")
    ),
    WorkflowStep.Use(
      UseRef.Public("actions", "upload-artifact", "v7"),
      name = Some("Keep the packages"),
      params = Map("name" -> "npm-librdkafka-${{ matrix.os }}", "path" -> s"${repositoryPath((client.js / npmLibrdkafkaPackages).value)}/librdkafka*")
    )
  ),
  oses = List("ubuntu-24.04", "ubuntu-24.04-arm", "macos-latest", "macos-15-intel"),
  scalas = Nil,
  sbtStepPreamble = Nil,
  javas = List(JavaSpec.temurin("17")),
  timeoutMinutes = Some(45)
)

// npm trusts this workflow to publish the packages, so a job that publishes them proves which workflow it is with a GitHub identity token and
// holds no npm token.
val npmPublishPermissions = Permissions.Specify(
  actions = PermissionValue.None,
  checks = PermissionValue.None,
  contents = PermissionValue.Read,
  deployments = PermissionValue.None,
  idToken = PermissionValue.Write,
  issues = PermissionValue.None,
  packages = PermissionValue.None,
  pages = PermissionValue.None,
  pullRequests = PermissionValue.None,
  repositoryProjects = PermissionValue.None,
  securityEvents = PermissionValue.None,
  statuses = PermissionValue.None
)

// Each version is published once, and the Maven artifacts that depend on it wait for it.
ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "npm-publish",
  name = "Publish the prebuilt librdkafka libraries",
  steps = List(
    WorkflowStep.Checkout,
    WorkflowStep.Use(
      UseRef.Public("actions", "setup-node", "v7"),
      name = Some("Setup Node.js"),
      params = Map("node-version-file" -> ".nvmrc")
    ),
    WorkflowStep.Use(
      UseRef.Public("actions", "download-artifact", "v8"),
      name = Some("Collect the packages"),
      params = Map("pattern" -> "npm-librdkafka-*", "merge-multiple" -> "true", "path" -> "npm-packages")
    ),
    WorkflowStep.Run(
      List("scripts/publish-npm-librdkafka.sh npm-packages"),
      name = Some("Publish the versions npm does not have yet")
    )
  ),
  cond = Some(publishedArtifactCondition),
  permissions = Some(npmPublishPermissions),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  needs = List("npm-librdkafka"),
  timeoutMinutes = Some(15)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "npm-rocksdb",
  name = "Prebuilt RocksDB shims",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    setupNode,
    cacheLibrdkafkaLibrary.value,
    // The shim test prints the stacks of a harness that hangs, through gdb on Linux. The runner's package index can name versions the mirrors no
    // longer hold, so it is refreshed first.
    WorkflowStep.Run(List("sudo apt-get update", "sudo apt-get install --yes gdb"), name = Some("Install gdb"), cond = Some("runner.os == 'Linux'")),
    WorkflowStep.Sbt(List("clientJS/rocksdbShimTest"), name = Some("Test the shim in C under a leak checker")),
    WorkflowStep.Sbt(
      List("clientJS/testOnly xkafka.internal.rocksdb.*"),
      name = Some("Build this platform's package and open a store through it")
    ),
    WorkflowStep.Sbt(
      List("clientJS/npmRocksdbMusl"),
      name = Some("Build the musl shim in Alpine and check that it opens a store there"),
      cond = Some("runner.os == 'Linux'")
    ),
    WorkflowStep.Use(
      UseRef.Public("actions", "upload-artifact", "v7"),
      name = Some("Keep the packages"),
      params = Map("name" -> "npm-rocksdb-${{ matrix.os }}", "path" -> s"${repositoryPath((client.js / npmLibrdkafkaPackages).value)}/rocksdb*")
    )
  ),
  oses = List("ubuntu-24.04", "ubuntu-24.04-arm", "macos-latest", "macos-15-intel"),
  scalas = Nil,
  sbtStepPreamble = Nil,
  javas = List(JavaSpec.temurin("17")),
  // Each platform's shim is checked on its own, so one that fails leaves the others to report.
  matrixFailFast = Some(false),
  timeoutMinutes = Some(45)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "npm-publish-rocksdb",
  name = "Publish the prebuilt RocksDB shims",
  steps = List(
    WorkflowStep.Checkout,
    WorkflowStep.Use(
      UseRef.Public("actions", "setup-node", "v7"),
      name = Some("Setup Node.js"),
      params = Map("node-version-file" -> ".nvmrc")
    ),
    WorkflowStep.Use(
      UseRef.Public("actions", "download-artifact", "v8"),
      name = Some("Collect the packages"),
      params = Map("pattern" -> "npm-rocksdb-*", "merge-multiple" -> "true", "path" -> "npm-packages")
    ),
    WorkflowStep.Run(
      List("scripts/publish-npm-rocksdb.sh npm-packages"),
      name = Some("Publish the versions npm does not have yet")
    )
  ),
  cond = Some(publishedArtifactCondition),
  permissions = Some(npmPublishPermissions),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  needs = List("npm-rocksdb"),
  timeoutMinutes = Some(15)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "integration",
  name = "Broker-backed integration tests",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    setupNode,
    installNativeDependencies,
    cacheLibrdkafkaLibrary.value.withCond(Some("matrix.platform == 'js'")),
    WorkflowStep.Run(
      List("scripts/integration-test.sh ${{ matrix.platform }}"),
      name = Some("Test the backend against Kafka, including TLS and SASL")
    ),
    WorkflowStep.Use(
      UseRef.Public("actions", "upload-artifact", "v7"),
      name = Some("Keep the broker logs"),
      cond = Some("failure()"),
      params = Map("name" -> "broker-logs-${{ matrix.platform }}", "path" -> "target/broker-logs")
    )
  ),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  // Each backend runs on a runner of its own, with its own brokers, so the three run side by side, and one that fails leaves the others to report.
  matrixAdds = Map("platform" -> List("jvm", "js", "native")),
  matrixFailFast = Some(false),
  timeoutMinutes = Some(45)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "streams-integration",
  name = "Streams broker tests",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    setupNode,
    installNativeDependencies,
    cacheLibrdkafkaLibrary.value.withCond(Some("matrix.platform == 'js'")),
    WorkflowStep.Run(
      List("scripts/integration-test.sh --streams ${{ matrix.platform }}"),
      name = Some("Test the streams engine against each supported Kafka release, beside Java Streams")
    ),
    WorkflowStep.Use(
      UseRef.Public("actions", "upload-artifact", "v7"),
      name = Some("Keep the broker logs"),
      cond = Some("failure()"),
      params = Map("name" -> "streams-broker-logs-${{ matrix.platform }}", "path" -> "target/broker-logs")
    )
  ),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  matrixAdds = Map("platform" -> List("jvm", "js", "native")),
  matrixFailFast = Some(false),
  // The JavaScript tests take about 50 minutes, and building the librdkafka library when the cache has none adds over 15.
  timeoutMinutes = Some(75)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "native-leaks",
  name = "Native leak check",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    setupNode,
    installNativeDependencies,
    WorkflowStep.Run(List("sudo apt-get update", "sudo apt-get install --yes llvm"), name = Some("Install LeakSanitizer symbolizer")),
    WorkflowStep.Run(List("scripts/native-leak-check.sh"), name = Some("Check the Native downstream application for leaks"))
  ),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  timeoutMinutes = Some(45)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "sbt-plugin",
  name = "sbt plugin",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    WorkflowStep.Run(
      List("sbt sbtCodegen/scripted '++3.9.0 sbtCodegen/scripted'"),
      name = Some("Generate classes from schema files in a build on sbt 1 and on sbt 2")
    )
  ),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  timeoutMinutes = Some(30)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "js-leaks",
  name = "Scala.js leak check",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    cacheLibrdkafkaLibrary.value,
    WorkflowStep.Run(List("scripts/js-leak-check.sh"), name = Some("Check the Scala.js library's asynchronous calls for leaks"))
  ),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  timeoutMinutes = Some(45)
)

ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
  id = "downstream",
  name = "Published artifact smoke tests",
  steps = githubWorkflowJobSetup.value.toList ++ List(
    setupNode,
    installNativeDependencies,
    // One of the downstream Native builds links against an installed librdkafka, which is the arrangement the
    // README promises needs no xkafka settings of its own. Ubuntu's own package is older than the release xkafka
    // needs, so it comes from Confluent's repository, as a user's would, at the release xkafka is built with.
    WorkflowStep.Run(
      List(
        "sudo mkdir -p /etc/apt/keyrings",
        "curl -fsSL https://packages.confluent.io/clients/deb/archive.key | sudo gpg --dearmor -o /etc/apt/keyrings/confluent-clients.gpg",
        "echo \"deb [signed-by=/etc/apt/keyrings/confluent-clients.gpg] https://packages.confluent.io/clients/deb $(lsb_release -cs) main\" | sudo tee /etc/apt/sources.list.d/confluent-clients.list",
        "sudo apt-get update",
        s"sudo apt-get install --yes librdkafka-dev=$librdkafkaVersion-1.cflt~ubu24 librdkafka1=$librdkafkaVersion-1.cflt~ubu24"
      ),
      name = Some("Install librdkafka"),
      cond = Some("startsWith(matrix.os, 'ubuntu')")
    ),
    WorkflowStep.Run(
      // sbt draws its progress display with terminal escapes on the runner, and one of them reaches the
      // captured output, which GITHUB_ENV rejects. The display is turned off and anything left is stripped.
      List(
        """version="$(sbt --batch --no-colors -Dsbt.supershell=false --error 'print clientJVM/version' |""" +
          """ tr -d '\r' | sed 's/\x1b\[[0-9;]*[A-Za-z]//g' | tail -n 1)"""",
        """echo "XKAFKA_VERSION=$version" >> "$GITHUB_ENV""""
      ),
      name = Some("Select published version")
    ),
    WorkflowStep.Run(
      List("scripts/downstream-test.sh"),
      name = Some("Test published JVM, JavaScript, and Native artifacts")
    )
  ),
  cond = Some(publishedArtifactCondition),
  oses = List("ubuntu-24.04"),
  scalas = Nil,
  javas = List(JavaSpec.temurin("17")),
  needs = List("publish"),
  timeoutMinutes = Some(45)
)

// Artifacts only carry builds from one job to a later one in the same run, so a week leaves time to re-run a failed job.
def expiring(step: WorkflowStep): WorkflowStep = step match {
  case use: WorkflowStep.Use if uploadsArtifact(use.ref) => use.updatedParams("retention-days", "7")
  case other                                             => other
}
def uploadsArtifact(ref: UseRef): Boolean = ref match {
  case UseRef.Public("actions", "upload-artifact", _) => true
  case _                                              => false
}

// sbt-typelevel builds its dependency submission and site jobs with the plugin's own default runner, which
// stays on ubuntu-22.04. Both earn their keep, so only their runner is corrected.
val publishWaitsFor = List("integration", "streams-integration", "native-leaks", "js-leaks", "sbt-plugin", "npm-publish", "npm-publish-rocksdb")
ThisBuild / githubWorkflowGeneratedCI := {
  (ThisBuild / githubWorkflowGeneratedCI).value.map { job =>
    if (job.id == "publish")
      job.withNeeds((job.needs ++ publishWaitsFor).distinct)
    else if (Set("dependency-submission", "site").contains(job.id)) job.withOses(List("ubuntu-24.04"))
    else job
  }.map(job => job.withSteps(job.steps.map(expiring))).map(waitingForDependencies)
}

/** A job that restores the build's dependencies waits for the dependencies job, unless a job it waits for already does. */
def waitingForDependencies(job: WorkflowJob): WorkflowJob =
  if (job.steps.contains(restoreDependencies) && job.needs.isEmpty) job.withNeeds(List("dependencies")) else job

// The Clean workflow deletes every artifact in the repository on each push, those of runs still going included, which
// made the publish job of a run fail when another push came while it ran. Uploads expire instead.
ThisBuild / githubWorkflowIncludeClean := false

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
  .crossType(CrossType.Pure)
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
    // The scripted builds run on the newest sbt of each major version, with this build's xkafka-codegen and format modules published locally.
    scriptedSbt := (if (scalaBinaryVersion.value == "2.12") "1.13.1" else "2.1.0"),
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
