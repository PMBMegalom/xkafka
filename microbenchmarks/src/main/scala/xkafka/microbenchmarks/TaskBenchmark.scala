package xkafka
package microbenchmarks

import scala.concurrent.duration.*

import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import microbench.*
import xkafka.internal.streams.{Task, TaskInput, TaskState}
import xkafka.streams.{KStream, Named, Store, TimeWindows, Topology}

/** A task running a batch of records through each of the end-to-end benchmark's topologies, with its stores in memory, and storing what it wrote, as
  * a commit does: the time each record takes, without a broker, a client or the engine.
  */
@State(Scope.Thread)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(java.util.concurrent.TimeUnit.NANOSECONDS)
class TaskBenchmark:
  @Param(Array("stateless", "counting", "windowed")) var topology: String = ""
  @Param(Array("100")) var valueBytes: Int                                = 0
  @Param(Array("1000")) var keys: Int                                     = 0

  var task: Task[IO]          = null
  var state: TaskState        = TaskState.empty
  var inputs: List[TaskInput]  = Nil

  @Setup def setup(): Unit =
    val utf8 = Serde.utf8[IO]
    val in   = Topic.from("in").toOption.get
    val out  = Topic.from("out").toOption.get
    val read = KStream(Named("read"), in, utf8, utf8)
    val pipeline = topology match
      case "stateless" => read.filter(Named("keep"))((_, value) => value.nonEmpty).mapValues(Named("shorten"))(_.take(10)).to(Named("write"), out, utf8, utf8)
      case "counting"  =>
        read.groupByKey(utf8, utf8).count(Named("count"), Store("counts")).toStream(Named("changes")).to(Named("write"), out, utf8, Serde.long[IO])
      case "windowed" => read.groupByKey(utf8, utf8).windowedBy(TimeWindows.tumbling(1.second, grace = 1.hour)).count(Named("count"), Store("window-counts"))
          .toStream(Named("changes")).to(Named("write"), out, xkafka.streams.Windowed.timeSerde(utf8, 1.second), Serde.long[IO])
    val subtopology = Topology.of(pipeline).toOption.get.subtopologies.head
    task = synchronously(Task.inMemory[IO]("bench", subtopology, 0))
    state = TaskState.empty
    val value = Chunk.array(("x" * valueBytes).getBytes)
    // One batch's records, each key in turn, a millisecond apart, so that counting in windows meets a window a second.
    inputs = List.tabulate(Batch)(n => TaskInput(Some(Chunk.array(s"key-${n % keys}".getBytes)), Some(value), n.toLong, Headers.empty, "in"))
    // Each record goes on downstream, and each a counting topology counts also to its changelog: a batch writing less measures less than it claims.
    val expected = if topology == "stateless" then Batch else 2 * Batch
    val written  = processed()
    if written != expected then throw new IllegalStateException(s"a batch of the $topology topology wrote $written records, not $expected")

  @Benchmark @OperationsPerInvocation(Batch) def batch(blackhole: Blackhole): Unit = blackhole.consume(processed())

  /** Runs the batch from the state the last left, and gives how many records the task wrote, changelogs included. */
  private def processed(): Int =
    val (next, written) = synchronously:
      inputs.foldLeftM((state, 0)):
        case ((current, count), input) => task.process(current, input, 0L).map((next, outputs) => (next, count + outputs.size))
      .flatMap((processed, written) => task.stored(processed).tupleRight(written))
    state = next
    written

/** How many records a measured batch has, each measurement given per record. */
inline val Batch = 1000
