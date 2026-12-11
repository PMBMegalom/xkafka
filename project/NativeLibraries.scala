import java.security.MessageDigest

import scala.sys.process.{Process, ProcessLogger}

import sbt._
import scalajsbundler.util.JSON

/** What building librdkafka's and RocksDB's libraries, and the npm packages that carry them, share. */
object NativeLibraries {
  val repositoryRoot = file(".")
  val isMacOs        = sys.props.getOrElse("os.name", "").toLowerCase.contains("mac")

  // What the build downloads itself, beside the dependencies sbt resolves, which the workflow keeps with them.
  val downloads = repositoryRoot / "target" / "downloads"

  def sha256(bytes: Array[Byte]): String = MessageDigest.getInstance("SHA-256").digest(bytes).iterator.map(byte => f"${byte & 0xff}%02x").mkString

  // librdkafka links TLS, SASL SCRAM/OAUTHBEARER, and gzip/zstd decompression against system libraries rather than
  // vendoring them, so both its build and the Scala Native link need to find them. Linux distributions install them
  // where the toolchain already looks; Homebrew keeps them keg-only, so on macOS their prefixes have to be discovered
  // and passed explicitly. Where pkg-config is installed, librdkafka's configure asks it too, and on macOS it adds
  // Homebrew's default OpenSSL to the search path, so the prefixes found here are put ahead of it.
  def homebrewPrefixes: Seq[File] = {
    def prefix(formula: String): Option[String] =
      scala.util.Try(Process(Seq("brew", "--prefix", formula)).!!(ProcessLogger(_ => (), _ => ())).trim).toOption.filter(_.nonEmpty)
    if (!isMacOs) Nil else Seq("openssl@3", "zstd", "zlib").flatMap(prefix).map(file).filter(_.isDirectory)
  }

  def runCommand(log: Logger, command: Seq[String], directory: File, environment: (String, String)*): Unit = {
    val exitCode = Process(command, directory, environment: _*).!(ProcessLogger(log.info(_), log.error(_)))
    if (exitCode != 0) sys.error(s"command failed (${command.mkString(" ")})")
  }

  // Each platform package by its npm name suffix, which reads as the `os`, `cpu` and, on Linux, the `libc` npm installs it for, and how its
  // description names it.
  val npmPlatforms =
    Seq(
      "darwin-arm64"     -> "macOS on Apple silicon",
      "darwin-x64"       -> "macOS on Intel",
      "linux-x64-gnu"    -> "Linux x64 with glibc",
      "linux-arm64-gnu"  -> "Linux arm64 with glibc",
      "linux-x64-musl"   -> "Linux x64 with musl",
      "linux-arm64-musl" -> "Linux arm64 with musl"
    )

  /** The platform this build runs on, as the platform packages name it. */
  def hostNpmPlatform: String = {
    val cpu =
      sys.props.getOrElse("os.arch", "") match {
        case "aarch64" | "arm64" => "arm64"
        case _                   => "x64"
      }
    val musl = !isMacOs && Option(new File("/lib").listFiles).exists(_.exists(_.getName.startsWith("ld-musl-")))
    if (isMacOs) s"darwin-$cpu" else s"linux-$cpu-${if (musl) "musl" else "gnu"}"
  }

  /** The package.json of an @xkafka package: the fields they all share, then the package's own. */
  def npmPackageJson(name: String, version: String, description: String, license: String, fields: (String, JSON)*): String = {
    val common =
      Seq(
        "name"        -> JSON.str(name),
        "version"     -> JSON.str(version),
        "description" -> JSON.str(description),
        "license"     -> JSON.str(license),
        "repository"  -> JSON.objStr(Seq("type" -> "git", "url" -> "git+https://github.com/PMBMegalom/xkafka.git"))
      )
    JSON.obj(common ++ fields: _*).toJson + "\n"
  }

  /** Removes the tests' installed @xkafka packages, and the npm locks that name them, when `name` was installed from another identity. */
  def forgetStalePackage(workspace: File, clientBase: File, name: String, identity: String): Unit = {
    val locks = Seq(clientBase / "package-lock.json", workspace / "package-lock.json", workspace / "node_modules" / ".package-lock.json")
    def installed(lock: File): Option[String] =
      (play.api.libs.json.Json.parse(IO.read(lock)) \ "packages" \ s"node_modules/@xkafka/$name" \ "resolved").asOpt[String]
    if (locks.exists(lock => lock.isFile && installed(lock).exists(!_.contains(s"/local/$identity/")))) IO
      .delete(locks :+ (workspace / "node_modules" / "@xkafka"))
  }
}
