import java.security.MessageDigest

import sbt._
import sbt.Keys._
import scalajsbundler.sbtplugin.ScalaJSBundlerPlugin.autoImport._
import scalajsbundler.util.JSON
import NativeLibraries._

/** The pinned rocksdbjni jar, which the JVM client depends on and the JavaScript and Native backends take their RocksDB library from, with its
  * checksum.
  */
final case class Rocksdb(version: String, checksum: String) {
  import Librdkafka.npmLibrdkafkaPackages
  import Rocksdb._

  // The RocksDB release that jar carries, which the library reports of itself: a jar's version may add a fourth number for a build of one release.
  val release = version.split('.').take(3).mkString(".")

  // The libraries taken from the rocksdbjni jar, which the JavaScript and Native builds share.
  val root = repositoryRoot / "target" / s"rocksdb-$version"

  /** The pinned rocksdbjni jar among the JVM client's resolved dependencies, where it is optional, verified against its checksum. */
  def verifiedJar(report: UpdateReport): File = {
    val jars = report.select(configurationFilter(), moduleFilter("org.rocksdb", "rocksdbjni", version), artifactFilter(`type` = "jar")).distinct
    val jar  =
      jars match {
        case Seq(only) => only
        case other     => sys.error(s"expected the JVM client to resolve one rocksdbjni $version jar, found ${other.mkString(", ")}")
      }

    val actualSha256 = sha256(IO.readBytes(jar))
    if (actualSha256 != checksum) sys.error(s"rocksdbjni checksum mismatch: expected $checksum, got $actualSha256")
    jar
  }

  /** The RocksDB library of one platform, taken from the verified jar the first time it is asked for. */
  def library(jar: File, platform: String): File = {
    val name    = libraries.getOrElse(platform, sys.error(s"rocksdbjni carries no library for $platform"))
    val library = root / platform / name
    if (!library.isFile) IO.withTemporaryDirectory(
      staging => {
        IO.unzip(jar, staging, new ExactFilter(name)): Unit
        IO.move(staging / name, library)
      },
      keepDirectory = false
    )
    library
  }

  // The shim's identity: the RocksDB release and everything the npm packages are made from. It versions the packages and the shim reports it, so
  // the JavaScript backend refuses a shim built from anything else, as it does librdkafka's.
  val shimId = {
    val digest = MessageDigest.getInstance("SHA-256")
    val inputs =
      Seq(
        shim,
        repositoryRoot / "scripts" / "build-rocksdb-library.sh",
        repositoryRoot / "modules" / "client" / "js" / "npm" / "rocksdb" / "index.js",
        repositoryRoot / "modules" / "client" / "js" / "npm" / "rocksdb" / "LICENSES.txt"
      )
    inputs.foreach(source => digest.update(IO.readBytes(source)))
    // The jar the libraries are taken from, so that another build of the same release makes other packages. npm takes a release's three numbers only.
    digest.update(checksum.getBytes("UTF-8"))
    s"$release-${digest.digest().iterator.map(byte => f"${byte & 0xff}%02x").mkString.take(12)}"
  }

  /** The command that builds the RocksDB shim into the shared library the npm packages carry. */
  def libraryCommand(output: File): Seq[String] =
    Seq((repositoryRoot / "scripts" / "build-rocksdb-library.sh").getAbsolutePath, output.getAbsolutePath, shimId, shim.getAbsolutePath)

  /** Writes the RocksDB package of one platform, holding the shim, the RocksDB library and their licenses, and answers its directory. */
  def writePlatformPackage(root: File, platform: String, shim: File, library: File): File = {
    val label     = npmPlatforms.toMap.getOrElse(platform, sys.error(s"no npm package is built for $platform"))
    val os        = platform.split('-')(0)
    val cpu       = platform.split('-')(1)
    val libc      = platform.split('-').lift(2).map(value => if (value == "gnu") "glibc" else value)
    val shimName  = if (os == "darwin") "libxkafka_rocksdb.dylib" else "libxkafka_rocksdb.so"
    val directory = root / s"rocksdb-$platform"
    val licenses  = repositoryRoot / "modules" / "client" / "js" / "npm" / "rocksdb" / "LICENSES.txt"

    IO.delete(directory)
    IO.copyFile(shim, directory / shimName)
    IO.copyFile(library, directory / library.getName)
    IO.write(directory / "LICENSES.txt", s"==== xkafka shim (MIT) ====\n\n${IO.read(repositoryRoot / "LICENSE")}\n\n${IO.read(licenses)}")
    IO.write(
      directory / "package.json",
      npmPackageJson(
        s"@xkafka/rocksdb-$platform",
        shimId,
        s"RocksDB $release from rocksdbjni $version, with the shim xkafka opens it through, on $label",
        "MIT AND Apache-2.0 AND BSD-3-Clause AND BSD-2-Clause AND Zlib AND bzip2-1.0.6",
        Seq("os" -> JSON.arr(JSON.str(os)), "cpu" -> JSON.arr(JSON.str(cpu))) ++ libc.map(value => "libc" -> JSON.arr(JSON.str(value))) :+
          ("files" -> JSON.arr(JSON.str(shimName), JSON.str(library.getName), JSON.str("LICENSES.txt"))): _*
      )
    )
    directory
  }

  /** Writes the RocksDB umbrella package, which depends on each platform package, at the versions given, and finds the one npm installed. */
  def writeUmbrellaPackage(directory: File, clientBase: File, platforms: Seq[(String, String)]): Unit = {
    IO.delete(directory)
    IO.copyFile(clientBase / "npm" / "rocksdb" / "index.js", directory / "index.js")
    IO.write(
      directory / "package.json",
      npmPackageJson(
        "@xkafka/rocksdb",
        shimId,
        s"RocksDB $release for xkafka on Node.js, prebuilt for each supported platform",
        "MIT",
        "main"                 -> JSON.str("index.js"),
        "files"                -> JSON.arr(JSON.str("index.js")),
        "optionalDependencies" -> JSON.objStr(platforms.map { case (platform, version) => s"@xkafka/rocksdb-$platform" -> version })
      )
    )
  }

  /** The client's JavaScript settings that build the shim and its npm packages, with the Node.js release and the koffi its check loads it with. */
  def jsSettings(nodeVersion: String, koffiVersion: String): Seq[Setting[_]] =
    Seq(
      prepareRocksdb := library(rocksdbJar.value, hostNpmPlatform),
      // The shim alone, which opens the RocksDB library rocksdbjni carries, so it builds in moments.
      sharedRocksdb := {
        val log    = streams.value.log
        val output = target.value / "xkafka-rocksdb" / (if (isMacOs) "libxkafka_rocksdb.dylib" else "libxkafka_rocksdb.so")
        val built  = target.value / "xkafka-rocksdb" / ".shim-id"
        if (!output.isFile || !built.isFile || IO.read(built) != shimId) {
          runCommand(log, libraryCommand(output), repositoryRoot)
          IO.write(built, shimId)
        }
        output
      },
      npmRocksdbLocal := npmLibrdkafkaPackages.value / "local" / shimId / "rocksdb",
      // As for librdkafka: the umbrella package as npm gets it, and a copy the tests install, which names this platform's package by path.
      npmRocksdb := {
        val root     = npmLibrdkafkaPackages.value
        val platform = hostNpmPlatform
        val packaged = writePlatformPackage(root, platform, sharedRocksdb.value, prepareRocksdb.value)
        writeUmbrellaPackage(root / "rocksdb", baseDirectory.value, npmPlatforms.map { case (name, _) => name -> shimId })
        writeUmbrellaPackage(npmRocksdbLocal.value, baseDirectory.value, Seq(platform -> s"file:${packaged.getAbsolutePath}"))
        root
      },
      // The check opens a store with the musl RocksDB library in the container, which shows both it and the shim work with musl.
      npmRocksdbMusl := {
        val log      = streams.value.log
        val platform = s"linux-${hostNpmPlatform.split('-')(1)}-musl" // The container runs on this machine's architecture.
        val output   = target.value / "xkafka-rocksdb-musl" / "libxkafka_rocksdb.so"
        val library  = this.library(rocksdbJar.value, platform)
        val project  = repositoryRoot.getAbsolutePath
        val check    =
          s"mkdir -p /tmp/koffi && npm install --silent --no-audit --no-fund --prefix /tmp/koffi koffi@$koffiVersion && " +
            s"node ${(repositoryRoot / "scripts" / "check-rocksdb-library.cjs").getAbsolutePath} /tmp/koffi ${output.getAbsolutePath} " +
            s"${library.getAbsolutePath} $shimId $release"
        runCommand(
          log,
          Seq(
            "docker",
            "run",
            "--rm",
            "--volume",
            s"$project:$project",
            "--workdir",
            project,
            s"node:$nodeVersion-alpine",
            "sh",
            "-c",
            s"apk add --no-cache build-base >/dev/null && ${libraryCommand(output).mkString(" ")} && $check"
          ),
          repositoryRoot
        )
        writePlatformPackage(npmLibrdkafkaPackages.value, platform, output, library)
      },
      forgetStaleRocksdb := forgetStalePackage((Test / npmUpdate / crossTarget).value, baseDirectory.value, "rocksdb", shimId),
      rocksdbShimTest    := {
        val script = (repositoryRoot / "scripts" / "rocksdb-shim-test.sh").getAbsolutePath
        runCommand(
          streams.value.log,
          Seq(script, sharedRocksdb.value.getAbsolutePath, prepareRocksdb.value.getAbsolutePath, release, shimId),
          repositoryRoot
        )
      }
    )

  /** The client's Native settings that hand the tests the RocksDB library of this platform. */
  def nativeSettings: Seq[Setting[_]] =
    Seq(
      prepareRocksdb := library(rocksdbJar.value, hostNpmPlatform),
      // A Native program finds the RocksDB library where XKAFKA_ROCKSDB_LIBRARY says, so the tests name the one extracted for this platform.
      Test / envVars += "XKAFKA_ROCKSDB_LIBRARY" -> prepareRocksdb.value.getAbsolutePath
    )
}

object Rocksdb {
  val rocksdbJar         = taskKey[File]("The pinned rocksdbjni jar, as the JVM client resolves it, verified against its checksum")
  val prepareRocksdb     = taskKey[File]("Extracts the RocksDB library for this platform from the pinned rocksdbjni jar")
  val sharedRocksdb      = taskKey[File]("Builds the RocksDB shim into the shared library the @xkafka/rocksdb npm packages carry")
  val npmRocksdbLocal    = settingKey[File]("The @xkafka/rocksdb package the tests install, which names this platform's package by path")
  val npmRocksdb         = taskKey[File]("Assembles the @xkafka/rocksdb npm package and the package for this platform")
  val forgetStaleRocksdb = taskKey[Unit]("Removes the tests' installed RocksDB packages and npm locks when they come from an earlier shim identity")
  val npmRocksdbMusl     = taskKey[File]("Builds the RocksDB shim for musl in an Alpine container, checks it opens a store there, and packages it")
  val rocksdbShimTest    = taskKey[Unit]("Tests the RocksDB shim in C, through the library the npm package carries, under a leak checker")

  // The library rocksdbjni carries for each platform the npm packages are built for, by its name in the jar.
  val libraries =
    Map(
      "darwin-arm64"     -> "librocksdbjni-osx-arm64.jnilib",
      "darwin-x64"       -> "librocksdbjni-osx-x86_64.jnilib",
      "linux-x64-gnu"    -> "librocksdbjni-linux64.so",
      "linux-arm64-gnu"  -> "librocksdbjni-linux-aarch64.so",
      "linux-x64-musl"   -> "librocksdbjni-linux64-musl.so",
      "linux-arm64-musl" -> "librocksdbjni-linux-aarch64-musl.so"
    )

  // The C shim through which both the JavaScript and the Native backend reach RocksDB.
  val shim = repositoryRoot / "modules" / "client" / "native" / "src" / "main" / "resources" / "scala-native" / "xkafka_rocksdb.c"
}
