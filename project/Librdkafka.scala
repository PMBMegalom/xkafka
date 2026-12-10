import java.net.URI
import java.security.MessageDigest

import scala.scalanative.sbtplugin.ScalaNativePlugin.autoImport._

import sbt._
import sbt.Keys._
import scalajsbundler.sbtplugin.ScalaJSBundlerPlugin.autoImport._
import scalajsbundler.util.JSON
import NativeLibraries._

/** The pinned librdkafka release, which the JavaScript and Native backends build, with its checksum. */
final case class Librdkafka(version: String, checksum: String) {
  import Librdkafka._

  /** Downloads the pinned librdkafka release into `downloads` once, and verifies it. */
  def fetch(log: Logger): File = {
    val archive  = downloads / s"librdkafka-$version.tar.gz"
    val download = URI.create(s"https://github.com/confluentinc/librdkafka/archive/refs/tags/v$version.tar.gz").toURL

    IO.createDirectory(downloads)
    if (!archive.isFile) {
      log.info(s"Downloading librdkafka $version")
      // Written beside the archive and renamed into place, so a build running at the same time never reads half of it.
      val partial = java.io.File.createTempFile("librdkafka", ".part", downloads)
      val input   = download.openStream()
      try IO.transfer(input, partial)
      finally input.close()
      IO.move(partial, archive)
    }

    val actualSha256 = sha256(IO.readBytes(archive))
    if (actualSha256 != checksum) sys.error(s"librdkafka checksum mismatch: expected $checksum, got $actualSha256")
    archive
  }

  // The library's identity: the librdkafka release and everything the npm packages are made from, the shim sources, the script that builds them into
  // the library and the umbrella package's loader. It versions the npm packages, so a change to any of them publishes new ones and each xkafka build
  // depends on the packages made from its own sources, and the library reports it, so the JavaScript backend refuses one built from anything else.
  val shimId = {
    val digest = MessageDigest.getInstance("SHA-256")
    val inputs =
      shim ++ Seq(
        repositoryRoot / "scripts" / "build-librdkafka-library.sh",
        repositoryRoot / "modules" / "client" / "js" / "npm" / "librdkafka" / "index.js"
      )
    inputs.foreach(source => digest.update(IO.readBytes(source)))
    s"$version-${digest.digest().iterator.map(byte => f"${byte & 0xff}%02x").mkString.take(12)}"
  }

  /** The command that builds the shim and the pinned librdkafka in `buildRoot` into one shared library, the way the npm packages carry it. */
  def libraryCommand(buildRoot: File, archive: File, output: File): Seq[String] =
    Seq(
      (repositoryRoot / "scripts" / "build-librdkafka-library.sh").getAbsolutePath,
      archive.getAbsolutePath,
      buildRoot.getAbsolutePath,
      output.getAbsolutePath,
      shimId
    ) ++ shim.map(_.getAbsolutePath)

  /** Writes the package of one platform, holding its library and the licenses of everything linked into it, and answers its directory. */
  def writePlatformPackage(root: File, platform: String, library: File, sources: File): File = {
    val label     = npmPlatforms.toMap.getOrElse(platform, sys.error(s"no npm package is built for $platform"))
    val os        = platform.split('-')(0)
    val cpu       = platform.split('-')(1)
    val libc      = platform.split('-').lift(2).map(value => if (value == "gnu") "glibc" else value)
    val fileName  = if (os == "darwin") "libxkafka_librdkafka.dylib" else "libxkafka_librdkafka.so"
    val directory = root / s"librdkafka-$platform"
    val deps      = sources / "mklove" / "deps" / "src"
    val notices   =
      Seq(
        "xkafka shim (MIT)"                   -> (repositoryRoot / "LICENSE"),
        "librdkafka and the code it bundles"  -> (sources / "LICENSES.txt"),
        "OpenSSL (Apache-2.0)"                -> (deps / "libcrypto" / "LICENSE.txt"),
        "Zstandard (BSD-3-Clause or GPL-2.0)" -> (deps / "libzstd" / "LICENSE"),
        "zlib (Zlib)"                         -> (deps / "zlib" / "LICENSE")
      )

    IO.delete(directory)
    IO.copyFile(library, directory / fileName)
    IO.write(directory / "LICENSES.txt", notices.map { case (title, file) => s"==== $title ====\n\n${IO.read(file)}" }.mkString("\n\n"))
    IO.write(
      directory / "package.json",
      npmPackageJson(
        s"@xkafka/librdkafka-$platform",
        shimId,
        s"librdkafka $version with OpenSSL, zlib and zstd, built for xkafka on $label",
        "MIT AND BSD-2-Clause AND Apache-2.0 AND BSD-3-Clause AND Zlib",
        Seq("os" -> JSON.arr(JSON.str(os)), "cpu" -> JSON.arr(JSON.str(cpu))) ++ libc.map(value => "libc" -> JSON.arr(JSON.str(value))) :+
          ("files" -> JSON.arr(JSON.str(fileName), JSON.str("LICENSES.txt"))): _*
      )
    )
    directory
  }

  /** Writes the umbrella package, which depends on each platform package, at the versions given, and finds the one npm installed. */
  def writeUmbrellaPackage(directory: File, clientBase: File, platforms: Seq[(String, String)]): Unit = {
    IO.delete(directory)
    IO.copyFile(clientBase / "npm" / "librdkafka" / "index.js", directory / "index.js")
    IO.write(
      directory / "package.json",
      npmPackageJson(
        "@xkafka/librdkafka",
        shimId,
        s"librdkafka $version for xkafka on Node.js, prebuilt for each supported platform",
        "MIT",
        "main"                 -> JSON.str("index.js"),
        "files"                -> JSON.arr(JSON.str("index.js")),
        "optionalDependencies" -> JSON.objStr(platforms.map { case (platform, version) => s"@xkafka/librdkafka-$platform" -> version })
      )
    )
  }

  /** The client's JavaScript settings that build the library and its npm packages, with the Node.js release and the koffi its check loads it with. */
  def jsSettings(nodeVersion: String, koffiVersion: String): Seq[Setting[_]] =
    Seq(
      // The build script reuses a build it finds, so each librdkafka release is built in a directory of its own.
      librdkafkaLibraryBuild := target.value / s"librdkafka-shared-build-$version",
      librdkafkaMuslBuild    := target.value / s"librdkafka-musl-build-$version",
      npmLibrdkafkaPackages  := target.value / "npm",
      npmLibrdkafkaLocal     := npmLibrdkafkaPackages.value / "local" / shimId / "librdkafka",
      // Built the way the published library is: librdkafka's own build compiles OpenSSL, zlib and zstd from source and links them in statically,
      // and the library exports only the shim's functions, so none of them can clash with the OpenSSL that Node itself carries.
      sharedLibrdkafka := {
        val log       = streams.value.log
        val buildRoot = librdkafkaLibraryBuild.value
        val output    = target.value / "xkafka-librdkafka" / (if (isMacOs) "libxkafka_librdkafka.dylib" else "libxkafka_librdkafka.so")
        val built     = buildRoot / ".shim-id"
        if (!output.isFile || !built.isFile || IO.read(built) != shimId) {
          IO.createDirectory(buildRoot)
          runCommand(log, libraryCommand(buildRoot, fetch(log), output), buildRoot)
          IO.write(built, shimId)
        }
        output
      },
      // The umbrella package as npm gets it, whose platform packages are versioned like it, and a copy these tests install, which names this
      // platform's package by path, so the tests find the library the way an application does.
      npmLibrdkafka := {
        val root     = npmLibrdkafkaPackages.value
        val platform = hostNpmPlatform
        val packaged = writePlatformPackage(root, platform, sharedLibrdkafka.value, librdkafkaLibraryBuild.value / "source")
        writeUmbrellaPackage(root / "librdkafka", baseDirectory.value, npmPlatforms.map { case (name, _) => name -> shimId })
        writeUmbrellaPackage(npmLibrdkafkaLocal.value, baseDirectory.value, Seq(platform -> s"file:${packaged.getAbsolutePath}"))
        root
      },
      // The repository is mounted at its own path, so every path the build passes means the same inside the container.
      npmLibrdkafkaMusl := {
        val log       = streams.value.log
        val buildRoot = librdkafkaLibraryBuild.value
        val output    = librdkafkaMuslBuild.value / "libxkafka_librdkafka.so"
        val build     = libraryCommand(librdkafkaMuslBuild.value, fetch(log), output).mkString(" ")
        val project   = repositoryRoot.getAbsolutePath
        val check     =
          s"mkdir -p /tmp/koffi && npm install --silent --no-audit --no-fund --prefix /tmp/koffi koffi@$koffiVersion && " +
            s"node ${(repositoryRoot / "scripts" / "check-librdkafka-library.cjs").getAbsolutePath} /tmp/koffi ${output.getAbsolutePath} $shimId"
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
            s"apk add --no-cache ${muslPackages.mkString(" ")} >/dev/null && $build && $check"
          ),
          repositoryRoot
        )
        // The licenses come from the librdkafka sources, which the host's own build unpacks.
        sharedLibrdkafka.value: Unit
        writePlatformPackage(npmLibrdkafkaPackages.value, hostNpmPlatform.replace("-gnu", "-musl"), output, buildRoot / "source")
      },
      forgetStaleLibrdkafka := forgetStalePackage((Test / npmUpdate / crossTarget).value, baseDirectory.value, "librdkafka", shimId)
    )

  /** The client's Native settings that build the pinned librdkafka and link it in. */
  def nativeSettings: Seq[Setting[_]] =
    Seq(
      librdkafkaPrefix  := sys.env.get("XKAFKA_LIBRDKAFKA_PREFIX").fold(target.value / s"librdkafka-$version")(file),
      prepareLibrdkafka := {
        val log         = streams.value.log
        val prefix      = librdkafkaPrefix.value
        val header      = prefix / "include" / "librdkafka" / "rdkafka.h"
        val library     = prefix / "lib" / "librdkafka.a"
        val buildMarker = prefix / ".xkafka-static-build-v3"

        if (sys.env.contains("XKAFKA_LIBRDKAFKA_PREFIX")) {
          if (!header.isFile || !library.isFile) sys.error(s"XKAFKA_LIBRDKAFKA_PREFIX does not contain librdkafka: $prefix")
        } else if (!header.isFile || !library.isFile || !buildMarker.isFile) {
          val buildRoot = target.value / "librdkafka-build"
          val source    = buildRoot / "source"

          def run(command: Seq[String], directory: File): Unit = runCommand(log, command, directory)

          IO.delete(source)
          IO.createDirectory(source)
          run(Seq("tar", "-xzf", fetch(log).getAbsolutePath, "--strip-components=1", "-C", source.getAbsolutePath), buildRoot)
          val prefixes      = homebrewPrefixes
          val includeFlags  = prefixes.map(prefix => s"-I${prefix.getAbsolutePath}/include")
          val libraryFlags  = prefixes.map(prefix => s"-L${prefix.getAbsolutePath}/lib")
          val pkgConfigPath = prefixes.map(prefix => s"${prefix.getAbsolutePath}/lib/pkgconfig") ++ sys.env.get("PKG_CONFIG_PATH")

          // Homebrew's default OpenSSL is 4, which lacks the engine API librdkafka calls, so OpenSSL 3's pkg-config files have to come first.
          runCommand(
            log,
            Seq(
              "./configure",
              s"--prefix=${prefix.getAbsolutePath}",
              "--enable-static",
              "--enable-ssl",
              "--enable-zlib",
              "--enable-zstd",
              "--disable-gssapi",
              "--disable-curl",
              "--disable-lz4-ext",
              ("--CPPFLAGS=-Drwlock_init=xkafka_librdkafka_rwlock_init" +: includeFlags).mkString(" ")
            ) ++ (if (libraryFlags.isEmpty) Nil else Seq(s"--LDFLAGS=${libraryFlags.mkString(" ")}")),
            source,
            (if (pkgConfigPath.isEmpty) Nil else Seq("PKG_CONFIG_PATH" -> pkgConfigPath.mkString(":"))): _*
          )
          run(Seq("make", "-C", "src", s"-j${java.lang.Runtime.getRuntime.availableProcessors()}"), source)
          run(Seq("make", "-C", "src", "install"), source)
          IO.touch(buildMarker)
        }

        val staticLinkDirectory = target.value / "librdkafka-static-link"
        IO.createDirectory(staticLinkDirectory)
        IO.copyFile(library, staticLinkDirectory / "librdkafka.a")

        prefix
      },
      Compile / nativeLink := (Compile / nativeLink).dependsOn(prepareLibrdkafka).value,
      Test / nativeLink    := (Test / nativeLink).dependsOn(prepareLibrdkafka).value,
      nativeConfig         := {
        val config = nativeConfig.value
        val prefix = librdkafkaPrefix.value
        // The static librdkafka archive leaves TLS and compression symbols undefined, so the final link needs
        // the system libraries it was built against. GNU ld resolves archives left to right and drops members
        // nothing has referenced yet, so librdkafka has to precede them; ld64 resolves across all inputs and
        // does not care, which is why this only shows up on Linux.
        //
        // Homebrew also links OpenSSL 4 into its shared library directory, which the link searches first, and OpenSSL 4 lacks the engine API
        // librdkafka calls. On macOS the OpenSSL librdkafka was built against is therefore named by path.
        val prefixes = homebrewPrefixes
        val openSsl  =
          prefixes.find(_.getName == "openssl@3") match {
            case Some(prefix) => Seq("libssl", "libcrypto").map(name => s"${prefix.getAbsolutePath}/lib/$name.dylib")
            case None         => Seq("-lssl", "-lcrypto")
          }
        //
        // Scala Native's own search paths include Homebrew's shared directories, where OpenSSL 4 is, so these prefixes come first: the shim then
        // compiles against OpenSSL 3's headers and its own `-lcrypto` finds OpenSSL 3, the release librdkafka was built against.
        val searchPaths =
          s"-L${(target.value / "librdkafka-static-link").getAbsolutePath}" +: prefixes.map(prefix => s"-L${prefix.getAbsolutePath}/lib")
        config.withCompileOptions((prefix +: prefixes).map(directory => s"-I${directory.getAbsolutePath}/include") ++ _)
          .withLinkingOptions(options => searchPaths ++ options ++ ("-lrdkafka" +: openSsl) ++ Seq("-lz", "-lzstd"))
      }
    )
}

object Librdkafka {
  val librdkafkaArchive = taskKey[File]("Downloads the pinned librdkafka release once, and verifies it")
  val librdkafkaPrefix  = settingKey[File]("Directory containing the librdkafka include and lib directories")
  val prepareLibrdkafka = taskKey[File]("Downloads, verifies, and builds the pinned librdkafka release")

  val librdkafkaLibraryBuild = settingKey[File]("Where the JavaScript backend's library is built, along with the librdkafka it links in")
  val librdkafkaMuslBuild    = settingKey[File]("Where the musl library is built in an Alpine container")
  val npmLibrdkafkaPackages  = settingKey[File]("Where the @xkafka/librdkafka npm packages are assembled")
  val npmLibrdkafkaLocal     = settingKey[File]("The umbrella package the tests install, which names this platform's package by path")
  val sharedLibrdkafka      = taskKey[File]("Builds the C shim and the pinned librdkafka, with its own OpenSSL, zlib and zstd, as one shared library")
  val npmLibrdkafka         = taskKey[File]("Assembles the @xkafka/librdkafka npm package and the package for this platform")
  val forgetStaleLibrdkafka = taskKey[Unit]("Removes the tests' installed library and npm locks when they come from an earlier library identity")
  val npmLibrdkafkaMusl     =
    taskKey[File]("Builds the library for musl on this machine's architecture in an Alpine container, checks it loads there, and packages it")

  // The C shim both librdkafka backends call. Scala Native compiles it from its resources; the JavaScript backend links it into a shared library.
  val shim =
    Seq("xkafka_librdkafka.c", "xkafka_librdkafka_async.c", "xkafka_crypto.c", "xkafka_socket.c")
      .map(repositoryRoot / "modules" / "client" / "native" / "src" / "main" / "resources" / "scala-native" / _)

  // What the musl library's build installs in its Alpine container.
  val muslPackages = Seq("build-base", "perl", "bash", "curl", "linux-headers", "python3")
}
