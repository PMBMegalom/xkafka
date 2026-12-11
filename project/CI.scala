import org.typelevel.sbt.gha.{Permissions, PermissionValue}
import org.typelevel.sbt.gha.GenerativePlugin.autoImport._
import sbt._
import sbt.Keys._
import Librdkafka._
import NativeLibraries._

/** The GitHub Actions workflow, which sbt-typelevel generates from these settings into .github/workflows/ci.yml: the jobs beside its build and
  * publish jobs, the dependency cache every job shares, and the librdkafka library build the JavaScript jobs keep between runs.
  */
object CI {
  def settings(librdkafka: Librdkafka, nodeVersion: String, sbt2Version: String, clientJs: Project): Seq[Def.Setting[_]] = {

    /** A file of this repository as the workflow names it, relative to the repository root. */
    def repositoryPath(file: File): String =
      IO.relativize(repositoryRoot.getCanonicalFile, file.getCanonicalFile).getOrElse(sys.error(s"$file is outside the repository"))

    val setupNode =
      WorkflowStep.Use(
        UseRef.Public("actions", "setup-node", "v7"),
        name = Some("Setup Node.js"),
        params = Map("node-version-file" -> ".nvmrc", "cache" -> "npm", "cache-dependency-path" -> "build.sbt")
      )

    val publishedArtifactCondition =
      "github.event_name != 'pull_request' && (startsWith(github.ref, 'refs/tags/v') || github.ref == 'refs/heads/main')"

    // librdkafka is built with TLS and compression, which need these headers present before the Native build runs.
    val installNativeDependencies =
      WorkflowStep.Run(
        List("sudo apt-get update", "sudo apt-get install --yes libssl-dev zlib1g-dev libzstd-dev"),
        name = Some("Install librdkafka system dependencies"),
        cond = Some("startsWith(matrix.os, 'ubuntu')")
      )

    // The JavaScript backend's library takes minutes to build, mostly compiling OpenSSL, so the librdkafka build behind it is kept between runs.
    // Only what linking the library and packaging it read is kept: the whole build is gigabytes, which pushes the repository's caches out.
    // The cache action takes its paths as one string, a path per line.
    def cacheLibrdkafkaLibrary =
      Def.setting {
        val built =
          Seq(
            ".librdkafka-static-built",
            "source/src/librdkafka-static.a",
            "source/src/rdkafka.h",
            "source/src/rdkafka_mock.h",
            "source/mklove/deps/dest/usr/include"
          )
        val licenses =
          Seq(
            "source/LICENSES.txt",
            "source/mklove/deps/src/libcrypto/LICENSE.txt",
            "source/mklove/deps/src/libzstd/LICENSE",
            "source/mklove/deps/src/zlib/LICENSE"
          )
        val paths = (built ++ licenses).map((clientJs / librdkafkaLibraryBuild).value / _) ++ built.map((clientJs / librdkafkaMuslBuild).value / _)
        // The key names what the kept build is made from: the librdkafka release, the script that builds it, and the Alpine container the musl build
        // runs in, with the packages it installs there. The shim is compiled after the cache is restored, so it is not among them.
        val musl = s"node$nodeVersion-${sha256(Librdkafka.muslPackages.mkString(" ").getBytes("UTF-8")).take(12)}"
        WorkflowStep.Use(
          UseRef.Public("actions", "cache", "v6"),
          name = Some("Cache the librdkafka library build"),
          params =
            Map(
              "path" -> paths.map(repositoryPath).mkString("\n"),
              "key"  ->
                (s"librdkafka-library-$${{ runner.os }}-$${{ runner.arch }}-${librdkafka.version}-${librdkafka.checksum.take(12)}-$musl-" +
                  "${{ hashFiles('scripts/build-librdkafka-library.sh') }}")
            )
        )
      }

    // The dependencies job resolves the build's dependencies once a run and caches them, and every job that runs sbt waits for it and only restores
    // them. When each job resolved them itself, a change to the build sent some twenty jobs to Maven Central at once, which answered with HTTP 429,
    // and whichever job finished first saved the cache, without what only other jobs had fetched.
    // sbt fetches some artifacts only when a task needs them, so the job also runs the tasks that fetch the compiler bridges, scalafmt, the code
    // generators' tools, the Scala.js linkers and the releases MiMa compares with; with these, every sbt command the workflow runs works offline,
    // except that a macOS job fetches its own protoc. The streams fixture and the site are not aggregated by the root, so they are resolved by name.
    // Three builds that are not this one run in the workflow too: the plugin's scripted builds, on this build's sbt and on sbt 2, the downstream
    // build that the leak checks and smoke tests run, and the microbenchmarks, on sbt 2. The job compiles an empty build on sbt 2, which fetches
    // sbt 2 and the compiler and bridge its scripted builds compile with, loads the downstream build, which fetches its plugins, and resolves the
    // microbenchmarks' build; their libraries are this build's.
    // The librdkafka release, which the build downloads itself, is kept with them.
    // One cache serves Linux and macOS on either architecture, so Coursier is told to keep its cache on macOS where it does on Linux.
    val dependencyCachePaths = List("~/.cache/coursier/v1", "~/.sbt", "!~/.sbt/**/*.lock", repositoryPath(downloads)).mkString("\n")

    val dependencyCacheKey = "sbt-dependencies-${{ hashFiles('**/*.sbt', '**/project/build.properties', '**/project/*.scala', '.scalafmt.conf') }}"

    val resolveDependencies =
      List(
        "+update",
        "streamsFixture/update",
        "docs/update",
        "scalafmtSbtCheck",
        "kernelJVM/scalaCompilerBridgeBinaryJar",
        "sbtCodegen/compile",
        "Test/managedSources",
        "rootJS/scalaJSLinkerImpl",
        "clientJS/librdkafkaArchive",
        "mimaPreviousClassfiles",
        // The plugin's build for sbt 2 compares with its own previous releases, which only its Scala 3 build fetches.
        "+sbtCodegen/mimaPreviousClassfiles"
      )

    val dependencyCacheId = "dependency-cache"

    def dependencyCache(action: String, name: String, params: (String, String)*): WorkflowStep.Use =
      WorkflowStep.Use(
        UseRef.Public("actions", s"cache/$action", "v6"),
        name = Some(name),
        params = Map("path" -> dependencyCachePaths, "key" -> dependencyCacheKey) ++ params
      )

    val coursierCacheAsOnLinux =
      WorkflowStep
        .Run(List("""echo "COURSIER_CACHE=$HOME/.cache/coursier/v1" >> "$GITHUB_ENV""""), name = Some("Keep Coursier's cache where Linux keeps it"))

    val restoreDependencies = dependencyCache("restore", "Restore the build's dependencies")

    def isSetupJava(ref: UseRef): Boolean =
      ref match {
        case UseRef.Public("actions", "setup-java", _) => true
        case _                                         => false
      }

    // npm trusts this workflow to publish the packages, so a job that publishes them proves which workflow it is with a GitHub identity token and
    // holds no npm token.
    val npmPublishPermissions =
      Permissions.Specify(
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

    // Artifacts only carry builds from one job to a later one in the same run, so a week leaves time to re-run a failed job.
    def expiring(step: WorkflowStep): WorkflowStep =
      step match {
        case use: WorkflowStep.Use if uploadsArtifact(use.ref) => use.updatedParams("retention-days", "7")
        case other                                             => other
      }

    def uploadsArtifact(ref: UseRef): Boolean =
      ref match {
        case UseRef.Public("actions", "upload-artifact", _) => true
        case _                                              => false
      }

    // sbt-typelevel builds its dependency submission and site jobs with the plugin's own default runner, which
    // stays on ubuntu-22.04. Both earn their keep, so only their runner is corrected.
    val publishWaitsFor = List("integration", "streams-integration", "native-leaks", "js-leaks", "sbt-plugin", "npm-publish", "npm-publish-rocksdb")

    /** A job that restores the build's dependencies waits for the dependencies job, unless a job it waits for already does. */
    def waitingForDependencies(job: WorkflowJob): WorkflowJob =
      if (job.steps.contains(restoreDependencies) && job.needs.isEmpty) job.withNeeds(List("dependencies")) else job

    Seq(
      ThisBuild / githubWorkflowBuildPreamble += setupNode.withCond(Some("matrix.project == 'rootJS'")),
      // Linking the Native tests takes more than sbt's default heap of 1 GB.
      ThisBuild / githubWorkflowEnv += "SBT_OPTS" -> "-Xmx4g",
      ThisBuild / githubWorkflowOSes              := Seq("ubuntu-24.04", "macos-latest"),
      // setup-java caches nothing, and the update each job ran on a cache miss becomes the restore.
      ThisBuild / githubWorkflowJobSetup ~=
        (_.flatMap {
          case step: WorkflowStep.Use if isSetupJava(step.ref)            => List(step.withParams(step.params - "cache"))
          case step: WorkflowStep.Sbt if step.commands == List("+update") => List(coursierCacheAsOnLinux, restoreDependencies)
          case step                                                       => List(step)
        }),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "dependencies",
        name = "Dependencies",
        steps =
          githubWorkflowJobSetup.value.toList.flatMap {
            case step if step == restoreDependencies =>
              val missing = Some(s"steps.$dependencyCacheId.outputs.cache-hit != 'true'")
              List(
                dependencyCache("restore", "Look for the build's dependencies", "lookup-only" -> "true").withId(Some(dependencyCacheId)),
                // A change to the build files misses the cache, and without a start the job fetched every dependency again, which Maven Central
                // refused in part with 429s. It starts from the dependencies last saved instead, and fetches only what changed.
                dependencyCache("restore", "Start from the dependencies last saved", "restore-keys" -> "sbt-dependencies-").withCond(missing),
                WorkflowStep.Sbt(resolveDependencies, name = Some("Resolve the build's dependencies"), cond = missing),
                WorkflowStep.Run(
                  List(
                    // Outside the workspace: the cache key hashes the workspace's build files, so a build written into it would change the key
                    // the dependencies are saved under from the one every other job restores.
                    """mkdir -p "$RUNNER_TEMP/sbt2-dependencies/project"""",
                    """cd "$RUNNER_TEMP/sbt2-dependencies"""",
                    s"echo 'sbt.version=$sbt2Version' > project/build.properties",
                    s"""echo 'scalaVersion := "${scalaVersion.value}"' > build.sbt""",
                    // sbt 2 otherwise starts a server in the background and returns before it has fetched everything.
                    "sbt --server --batch compile"
                  ),
                  name = Some("Resolve sbt 2 for the plugin's scripted builds"),
                  cond = missing
                ),
                WorkflowStep.Run(
                  List("cd tests/downstream", "XKAFKA_VERSION=0.0.0 sbt --batch projects"),
                  name = Some("Resolve the downstream build's plugins"),
                  cond = missing
                ),
                WorkflowStep.Run(
                  // Against the xkafka release the build names by default, whose libraries are nearly all this build's. The Scala.js linker is
                  // fetched only once something links, and the formatter once something is checked, which `update` does neither of.
                  List("cd microbenchmarks", "sbt --server --batch update microbenchmarksJS/scalaJSLinkerImpl scalafmtSbtCheck"),
                  name = Some("Resolve the microbenchmarks' build"),
                  cond = missing
                ),
                dependencyCache("save", "Save the build's dependencies").withCond(missing)
              )
            case step => List(step)
          },
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        sbtStepPreamble = Nil,
        javas = List(JavaSpec.temurin("17")),
        timeoutMinutes = Some(30)
      ),
      // A failure on one entry cancels the others, so nothing waits on a matrix that has already failed.
      ThisBuild / githubWorkflowBuildMatrixFailFast := Some(true),
      // Only the Native build is worth running twice: it is the one whose result depends on the host toolchain.
      ThisBuild / githubWorkflowBuildMatrixExclusions ++=
        Seq(MatrixExclude(Map("os" -> "macos-latest", "project" -> "rootJVM")), MatrixExclude(Map("os" -> "macos-latest", "project" -> "rootJS"))),
      ThisBuild / githubWorkflowBuildPreamble +=
        installNativeDependencies.withCond(Some("matrix.project == 'rootNative' && startsWith(matrix.os, 'ubuntu')")),
      // Homebrew keeps these keg-only, which the build already accounts for when it locates them.
      ThisBuild / githubWorkflowBuildPreamble += WorkflowStep.Run(
        List("brew install openssl@3 zstd zlib"),
        name = Some("Install librdkafka system dependencies"),
        cond = Some("matrix.project == 'rootNative' && startsWith(matrix.os, 'macos')")
      ),
      ThisBuild / githubWorkflowBuildPreamble += cacheLibrdkafkaLibrary.value.withCond(Some("matrix.project == 'rootJS'")),
      // The jobs below build with the one Scala version the project has, so they need neither a Scala axis in their matrix nor the `++` that selects it.
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "npm-librdkafka",
        name = "Prebuilt librdkafka libraries",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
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
              params =
                Map("name" -> "npm-librdkafka-${{ matrix.os }}", "path" -> s"${repositoryPath((clientJs / npmLibrdkafkaPackages).value)}/librdkafka*")
            )
          ),
        oses = List("ubuntu-24.04", "ubuntu-24.04-arm", "macos-latest", "macos-15-intel"),
        scalas = Nil,
        sbtStepPreamble = Nil,
        javas = List(JavaSpec.temurin("17")),
        timeoutMinutes = Some(45)
      ),
      // Each version is published once, and the Maven artifacts that depend on it wait for it.
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "npm-publish",
        name = "Publish the prebuilt librdkafka libraries",
        steps =
          List(
            WorkflowStep.Checkout,
            WorkflowStep
              .Use(UseRef.Public("actions", "setup-node", "v7"), name = Some("Setup Node.js"), params = Map("node-version-file" -> ".nvmrc")),
            WorkflowStep.Use(
              UseRef.Public("actions", "download-artifact", "v8"),
              name = Some("Collect the packages"),
              params = Map("pattern" -> "npm-librdkafka-*", "merge-multiple" -> "true", "path" -> "npm-packages")
            ),
            WorkflowStep.Run(List("scripts/publish-npm-librdkafka.sh npm-packages"), name = Some("Publish the versions npm does not have yet"))
          ),
        cond = Some(publishedArtifactCondition),
        permissions = Some(npmPublishPermissions),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        needs = List("npm-librdkafka"),
        // Each package waits until npm shows it, which can take minutes, before the next is published.
        timeoutMinutes = Some(30)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "npm-rocksdb",
        name = "Prebuilt RocksDB shims",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
            setupNode,
            cacheLibrdkafkaLibrary.value,
            // The shim test prints the stacks of a harness that hangs, through gdb on Linux. The runner's package index can name versions the mirrors no
            // longer hold, so it is refreshed first.
            WorkflowStep
              .Run(List("sudo apt-get update", "sudo apt-get install --yes gdb"), name = Some("Install gdb"), cond = Some("runner.os == 'Linux'")),
            WorkflowStep.Sbt(List("clientJS/rocksdbShimTest"), name = Some("Test the shim in C under a leak checker")),
            WorkflowStep
              .Sbt(List("clientJS/testOnly xkafka.internal.rocksdb.*"), name = Some("Build this platform's package and open a store through it")),
            WorkflowStep.Sbt(
              List("clientJS/npmRocksdbMusl"),
              name = Some("Build the musl shim in Alpine and check that it opens a store there"),
              cond = Some("runner.os == 'Linux'")
            ),
            WorkflowStep.Use(
              UseRef.Public("actions", "upload-artifact", "v7"),
              name = Some("Keep the packages"),
              params =
                Map("name" -> "npm-rocksdb-${{ matrix.os }}", "path" -> s"${repositoryPath((clientJs / npmLibrdkafkaPackages).value)}/rocksdb*")
            )
          ),
        oses = List("ubuntu-24.04", "ubuntu-24.04-arm", "macos-latest", "macos-15-intel"),
        scalas = Nil,
        sbtStepPreamble = Nil,
        javas = List(JavaSpec.temurin("17")),
        // Each platform's shim is checked on its own, so one that fails leaves the others to report.
        matrixFailFast = Some(false),
        timeoutMinutes = Some(45)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "npm-publish-rocksdb",
        name = "Publish the prebuilt RocksDB shims",
        steps =
          List(
            WorkflowStep.Checkout,
            WorkflowStep
              .Use(UseRef.Public("actions", "setup-node", "v7"), name = Some("Setup Node.js"), params = Map("node-version-file" -> ".nvmrc")),
            WorkflowStep.Use(
              UseRef.Public("actions", "download-artifact", "v8"),
              name = Some("Collect the packages"),
              params = Map("pattern" -> "npm-rocksdb-*", "merge-multiple" -> "true", "path" -> "npm-packages")
            ),
            WorkflowStep.Run(List("scripts/publish-npm-rocksdb.sh npm-packages"), name = Some("Publish the versions npm does not have yet"))
          ),
        cond = Some(publishedArtifactCondition),
        permissions = Some(npmPublishPermissions),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        needs = List("npm-rocksdb"),
        // Each package waits until npm shows it, which can take minutes, before the next is published.
        timeoutMinutes = Some(30)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "integration",
        name = "Broker-backed integration tests",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
            setupNode,
            installNativeDependencies,
            cacheLibrdkafkaLibrary.value.withCond(Some("matrix.platform == 'js'")),
            WorkflowStep
              .Run(List("scripts/integration-test.sh ${{ matrix.platform }}"), name = Some("Test the backend against Kafka, including TLS and SASL")),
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
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "streams-integration",
        name = "Streams broker tests",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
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
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "native-leaks",
        name = "Native leak check",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
            setupNode,
            installNativeDependencies,
            WorkflowStep.Run(List("sudo apt-get update", "sudo apt-get install --yes llvm"), name = Some("Install LeakSanitizer symbolizer")),
            WorkflowStep.Run(List("scripts/native-leak-check.sh"), name = Some("Check the Native downstream application for leaks"))
          ),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        timeoutMinutes = Some(45)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "sbt-plugin",
        name = "sbt plugin",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(WorkflowStep.Run(
            List("sbt sbtCodegen/scripted '++3.9.0 sbtCodegen/scripted'"),
            name = Some("Generate classes from schema files in a build on sbt 1 and on sbt 2")
          )),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        timeoutMinutes = Some(30)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "js-leaks",
        name = "Scala.js leak check",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
            cacheLibrdkafkaLibrary.value,
            WorkflowStep.Run(List("scripts/js-leak-check.sh"), name = Some("Check the Scala.js library's asynchronous calls for leaks"))
          ),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        timeoutMinutes = Some(45)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "microbenchmarks",
        name = "Microbenchmarks",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
            setupNode,
            WorkflowStep.Run(
              List("cd microbenchmarks", "sbt --server --batch scalafmtCheckAll scalafmtSbtCheck"),
              name = Some("Check the microbenchmarks' formatting")
            ),
            WorkflowStep.Run(
              // Each benchmark once, briefly, against this build: too short to measure, but long enough to fail where a benchmark no longer builds
              // or no longer does the work it says it measures.
              List(
                """sbt --error 'set ThisBuild/version := "0.0.0-MICROBENCHMARKS"' publishLocal""",
                "cd microbenchmarks",
                "export XKAFKA_VERSION=0.0.0-MICROBENCHMARKS",
                """sbt --server --batch""" + List("microbenchmarks", "microbenchmarksNative", "microbenchmarksJS")
                  .map(project => s""" "$project/Jmh/run -wi 0 -i 1 -f 1 -r 100ms -foe true"""").mkString
              ),
              name = Some("Run each microbenchmark once on every platform")
            )
          ),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        timeoutMinutes = Some(45)
      ),
      ThisBuild / githubWorkflowAddedJobs += WorkflowJob(
        id = "downstream",
        name = "Published artifact smoke tests",
        steps =
          githubWorkflowJobSetup.value.toList ++ List(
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
                s"sudo apt-get install --yes librdkafka-dev=${librdkafka.version}-1.cflt~ubu24 librdkafka1=${librdkafka.version}-1.cflt~ubu24"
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
            WorkflowStep.Run(List("scripts/downstream-test.sh"), name = Some("Test published JVM, JavaScript, and Native artifacts"))
          ),
        cond = Some(publishedArtifactCondition),
        oses = List("ubuntu-24.04"),
        scalas = Nil,
        javas = List(JavaSpec.temurin("17")),
        needs = List("publish"),
        timeoutMinutes = Some(45)
      ),
      ThisBuild / githubWorkflowGeneratedCI := {
        (ThisBuild / githubWorkflowGeneratedCI).value.map { job =>
          if (job.id == "publish") job.withNeeds((job.needs ++ publishWaitsFor).distinct)
          else if (Set("dependency-submission", "site").contains(job.id)) job.withOses(List("ubuntu-24.04"))
          else job
        }.map(job => job.withSteps(job.steps.map(expiring))).map(waitingForDependencies)
      },
      // The Clean workflow deletes every artifact in the repository on each push, those of runs still going included, which
      // made the publish job of a run fail when another push came while it ran. Uploads expire instead.
      ThisBuild / githubWorkflowIncludeClean := false
    )
  }
}
