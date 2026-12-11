package xkafka
package microbenchmarks

import fs2.Chunk
import microbench.*

/** Deserializing a record's text and number, as the client and each task deserialize them. */
@State(Scope.Thread) @BenchmarkMode(Array(Mode.AverageTime)) @OutputTimeUnit(java.util.concurrent.TimeUnit.NANOSECONDS)
class SerdeBenchmark:
  @Param(Array("100"))
  var valueBytes: Int = 0

  var textBytes: Option[Chunk[Byte]]   = None
  var numberBytes: Option[Chunk[Byte]] = None

  @Setup
  def setup(): Unit =
    textBytes = Some(Chunk.array(("x" * valueBytes).getBytes))
    numberBytes = Some(Chunk.array(java.nio.ByteBuffer.allocate(8).putLong(42L).array))

  @Benchmark
  def text(): Either[Throwable, String] = SerdeBenchmark.utf8.deserialize(SerdeBenchmark.topic, Headers.empty, textBytes)

  @Benchmark
  def number(): Either[Throwable, Long] = SerdeBenchmark.long.deserialize(SerdeBenchmark.topic, Headers.empty, numberBytes)

object SerdeBenchmark:
  type Attempt[A] = Either[Throwable, A]
  val topic: Topic                        = Topic.from("in").toOption.get
  val utf8: Deserializer[Attempt, String] = Serde.utf8[Attempt].deserializer
  val long: Deserializer[Attempt, Long]   = Serde.long[Attempt].deserializer
