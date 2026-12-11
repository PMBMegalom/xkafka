/*
 * Copyright (c) 2026 xkafka contributors
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
 * the Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
 * IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
 * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package xkafka
package streams

import java.nio.ByteBuffer

import scala.concurrent.duration.*

import cats.effect.IO
import fs2.Chunk
import munit.CatsEffectSuite

/** Time windows, the checks `Topology.of` makes of them, and the windowed key's bytes, which `WindowGoldenSuite` holds against Java's on the JVM. */
final class WindowsSuite extends CatsEffectSuite:
  private val text  = Serde.utf8[IO]
  private val count = Serde.long[IO]
  private val topic = Topic.from("in").orFail

  test("a record falls in the one tumbling window it is in, its start included and its end not"):
    val windows = TimeWindows.tumbling(10.seconds, grace = 0.seconds)
    assertEquals(windows.windowsFor(0L), List(Window(0L, 10000L)))
    assertEquals(windows.windowsFor(9999L), List(Window(0L, 10000L)))
    assertEquals(windows.windowsFor(10000L), List(Window(10000L, 20000L)))

  test("a record falls in every hopping window that covers it, earliest first, and in none before time 0"):
    val windows = TimeWindows.hoppingWithNoGrace(10.seconds, advance = 3.seconds)
    assertEquals(windows.windowsFor(10000L), List(Window(3000L, 13000L), Window(6000L, 16000L), Window(9000L, 19000L)))
    assertEquals(windows.windowsFor(2000L), List(Window(0L, 10000L)))
    assertEquals(windows.windowsFor(-1L), Nil)

  private def windowed(windows: TimeWindows) =
    KStream(Named("read-1"), topic, text, text).groupByKey(text, text).windowedBy(windows).count(Named("count-1"), Store("counts"))
      .toStream(Named("to-stream-1")).to(Named("write-1"), topic, Windowed.timeSerde(text, 1.second), count)

  test("windows of no size, no advance, an advance past their size, negative grace, or parts of a millisecond are refused"):
    def refused(windows: TimeWindows) = Topology.of(windowed(windows)).left.toOption.map(_.toList)
    assertEquals(
      refused(TimeWindows.tumblingWithNoGrace(0.seconds)),
      Some(List(TopologyError.InvalidWindows("counts", "the size must be positive, was 0 seconds")))
    )
    assertEquals(
      refused(TimeWindows.hoppingWithNoGrace(10.seconds, advance = 0.seconds)),
      Some(List(TopologyError.InvalidWindows("counts", "the advance must be positive, was 0 seconds")))
    )
    assertEquals(
      refused(TimeWindows.hoppingWithNoGrace(10.seconds, advance = 11.seconds)),
      Some(List(TopologyError.InvalidWindows("counts", "the advance must not exceed the size, was 11 seconds for a size of 10 seconds")))
    )
    assertEquals(
      refused(TimeWindows.tumbling(10.seconds, grace = (-1).second)),
      Some(List(TopologyError.InvalidWindows("counts", "the grace must not be negative, was -1 seconds")))
    )
    assertEquals(
      refused(TimeWindows.tumbling(10.seconds, grace = 1.microsecond)),
      Some(List(TopologyError.InvalidWindows("counts", "the size, advance and grace must be whole milliseconds")))
    )
    assert(Topology.of(windowed(TimeWindows.hopping(10.seconds, advance = 10.seconds, grace = 0.seconds))).isRight)

  test("a session key is written as Java's session serde writes it, its key, end and start, and read back"):
    val serde   = Windowed.sessionSerde(text)
    val written = Chunk.array(Array[Byte](107, 101, 121, 0, 0, 0, 0, 0, 0, -81, -56, 0, 0, 0, 0, 0, 0, 117, 48))
    for
      bytes <- serde.serializer.serialize(topic, Headers.empty, Windowed("key", Window(30000L, 45000L)))
      read  <- serde.deserializer.deserialize(topic, Headers.empty, Some(written))
    yield
      assertEquals(bytes, Some(written))
      assertEquals(read, Windowed("key", Window(30000L, 45000L)))

  test("a windowed key is written as its key and its window's start, and read back with the end its size gives"):
    val serde   = Windowed.timeSerde(text, 10.seconds)
    val written = Chunk.array("k".getBytes) ++ Chunk.array(Array[Byte](0, 0, 0, 0, 0, 0, 0x27, 0x10))
    for
      bytes <- serde.serializer.serialize(topic, Headers.empty, Windowed("k", Window(10000L, 20000L)))
      read  <- serde.deserializer.deserialize(topic, Headers.empty, Some(written))
      far   <-
        serde.deserializer.deserialize(
          topic,
          Headers.empty,
          Some(Chunk.array("k".getBytes) ++ Chunk.array(java.nio.ByteBuffer.allocate(8).putLong(Long.MaxValue - 5).array))
        )
      short <- serde.deserializer.deserialize(topic, Headers.empty, Some(Chunk.array(Array[Byte](1, 2, 3)))).attempt
    yield
      assertEquals(bytes, Some(written))
      assertEquals(read, Windowed("k", Window(10000L, 20000L)))
      assertEquals(far.window, Window(Long.MaxValue - 5, Long.MaxValue))
      assert(short.isLeft)

  test("a window store kept for less than its windows' size and grace, or for part of a millisecond, is refused"):
    def kept(retention: FiniteDuration) =
      Topology.of(
        KStream(Named("read-2"), topic, text, text).groupByKey(text, text).windowedBy(TimeWindows.tumbling(10.seconds, grace = 5.seconds))
          .withRetention(retention).count(Named("count-2"), Store("counts")).toStream(Named("to-stream-2"))
          .to(Named("write-2"), topic, Windowed.timeSerde(text, 10.seconds), count)
      ).left.toOption.map(_.toList)
    assertEquals(
      kept(14999.millis),
      Some(
        List(TopologyError.InvalidWindows("counts", "the retention must be at least the windows' size and grace, 15000 ms, was 14999 milliseconds"))
      )
    )
    assertEquals(kept(15001001.micros), Some(List(TopologyError.InvalidWindows("counts", "the retention must be whole milliseconds"))))
    assertEquals(kept(15.seconds), None)

  test("sliding windows of a negative time difference, negative grace, parts of a millisecond, or kept too briefly are refused, and of none are not"):
    def refused(windows: SlidingWindows, retention: Option[FiniteDuration] = None) =
      val windowed = KStream(Named("read-3"), topic, text, text).groupByKey(text, text).windowedBy(windows)
      Topology.of(
        retention.fold(windowed)(windowed.withRetention).count(Named("count-3"), Store("counts")).toStream(Named("to-stream-3"))
          .to(Named("write-3"), topic, Windowed.timeSerde(text, 1.second), count)
      ).left.toOption.map(_.toList)
    assertEquals(
      refused(SlidingWindows.withNoGrace((-1).second)),
      Some(List(TopologyError.InvalidWindows("counts", "the time difference must not be negative, was -1 seconds")))
    )
    assertEquals(
      refused(SlidingWindows(1.second, grace = (-1).second)),
      Some(List(TopologyError.InvalidWindows("counts", "the grace must not be negative, was -1 seconds")))
    )
    assertEquals(
      refused(SlidingWindows(1.second, grace = 1.microsecond)),
      Some(List(TopologyError.InvalidWindows("counts", "the time difference and grace must be whole milliseconds")))
    )
    assertEquals(
      refused(SlidingWindows(10.seconds, grace = 5.seconds), Some(24999.millis)),
      Some(List(TopologyError.InvalidWindows(
        "counts",
        "the retention must be at least twice the windows' time difference and their grace, 25000 ms, was 24999 milliseconds"
      )))
    )
    assertEquals(refused(SlidingWindows.withNoGrace(0.seconds)), None)

  private def suppressed(held: Suppressed.UntilTimeLimit) =
    KStream(Named("read-4"), topic, text, text).groupByKey(text, text).count(Named("count-4"), Store("counts")).suppress(held)
      .toStream(Named("to-stream-4")).to(Named("write-4"), topic, text, count)

  test("a suppression until windows close is refused for a table no windowed aggregation reaches, and kept for one fed by one through a stream"):
    val windowed = Windowed.timeSerde(text, 10.seconds)
    val read     =
      KTable(Named("read-w"), topic, windowed, count, Store("read-w")).suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream-w"))
        .to(Named("write-w"), topic, windowed, count.option)
    assertEquals(
      Topology.of(read).left.toOption.map(_.toList),
      Some(List(TopologyError.InvalidSuppression("final", "no windowed aggregation reaches the table, so its windows have no close time")))
    )
    val retabled =
      KStream(Named("read-v"), topic, text, text).groupByKey(text, text).windowedBy(TimeWindows.tumbling(10.seconds, grace = 5.seconds))
        .count(Named("count-v"), Store("counts")).toStream(Named("again")).toTable(Named("table-v"), Store("table-v"), windowed, count)
        .suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream-v")).to(Named("write-v"), topic, windowed, count.option)
    assert(Topology.of(retabled).isRight)

  test("a windowed key's window ends its size after its start, a start before 1970 included, and at the largest time where it would be past it"):
    val serde             = Windowed.timeSerde(text, 5.millis)
    def read(start: Long) =
      serde.deserializer
        .deserialize(topic, xkafka.Headers.empty, Some(Chunk.array("k".getBytes) ++ Chunk.array(ByteBuffer.allocate(8).putLong(start).array)))
    read(-10L).product(read(Long.MaxValue - 2L)).map: (early, late) =>
      assertEquals(early.window, Window(-10L, -5L))
      assertEquals(late.window, Window(Long.MaxValue - 2L, Long.MaxValue))

  test("a suppression until windows close waits the largest grace of the windowed aggregations sending into it, and none without one on every way"):
    val windowed                                     = Windowed.timeSerde(text, 10.seconds)
    def counted(name: String, grace: FiniteDuration) =
      KStream(Named(s"read-$name"), Topic.from(name).orFail, text, text).groupByKey(text, text)
        .windowedBy(TimeWindows.tumbling(10.seconds, grace = grace)).count(Named(s"count-$name"), Store(s"counts-$name"))
        .toStream(Named(s"changes-$name"))
    val first  = counted("a", Duration.Zero)
    val shared =
      first.flow.toTable(Named("table"), Store("table"), windowed, count).suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream"))
        .to(Named("write"), topic, windowed, count.option)
    def closes(pipelines: Pipeline[IO]*) = Topology.of(pipelines.head, pipelines.tail*).map(_.subtopologies.flatMap(_.closes))
    assertEquals(closes(first.into(shared), counted("b", 1.hour).into(shared)), Right(List("final" -> 3600000L)))
    assertEquals(
      closes(first.into(shared), KStream(Named("read-c"), Topic.from("c").orFail, windowed, count).into(shared)).left.map(_.toList),
      Left(List(TopologyError.InvalidSuppression("final", "no windowed aggregation reaches the table, so its windows have no close time")))
    )

  test("a windowed aggregation's grace is found across a repartition topic, as Java's walks through it"):
    val windowed = Windowed.timeSerde(text, 10.seconds)
    val rekeyed  =
      KStream(Named("read-r"), Topic.from("r").orFail, text, text).groupByKey(text, text)
        .windowedBy(TimeWindows.tumbling(10.seconds, grace = 5.seconds)).count(Named("count-r"), Store("counts-r")).toStream(Named("changes-r"))
        .map(Named("m"))((key, value) => (key, value)).toTable(Named("table-r"), Store("table-r"), windowed, count)
        .suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream-r")).to(Named("write-r"), topic, windowed, count.option)
    assertEquals(Topology.of(rekeyed).map(_.subtopologies.flatMap(_.closes).distinct), Right(List("final" -> 5000L)))

  test("a foreign-key join's result needs a windowed aggregation on both sides, as Java's response has both before it"):
    val windowed             = Windowed.timeSerde(text, 10.seconds)
    def counts(name: String) =
      KStream(Named(s"read-$name"), Topic.from(name).orFail, text, text).groupByKey(text, text)
        .windowedBy(TimeWindows.tumbling(10.seconds, grace = 5.seconds)).count(Named(s"count-$name"), Store(s"counts-$name"))
        .toStream(Named(s"changes-$name")).toTable(Named(s"table-$name"), Store(s"table-$name"), windowed, count)
    val right   = KTable(Named("read-o"), Topic.from("o").orFail, windowed, count, Store("read-o"))
    val program =
      counts("f").joinOnForeignKey(Named("fk"), right, count, windowed, count, Store("fk"), count)((key, _) => Some(key))((own, other) => own + other)
        .suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream-f")).to(Named("write-f"), topic, windowed, count.option)
    assertEquals(
      Topology.of(program).left.map(_.toList),
      Left(List(TopologyError.InvalidSuppression("final", "no windowed aggregation reaches the table, so its windows have no close time")))
    )

  test("a stream joined with a table keeps the stream's grace alone, as Java's join has the stream alone before it"):
    val windowed = Windowed.timeSerde(text, 10.seconds)
    val table    = KTable(Named("read-t"), topic, windowed, count, Store("read-t"))
    val joined   =
      KStream(Named("read-j"), Topic.from("j").orFail, text, text).groupByKey(text, text)
        .windowedBy(TimeWindows.tumbling(10.seconds, grace = 5.seconds)).count(Named("count-j"), Store("counts-j")).toStream(Named("changes-j"))
        .join(Named("join"), table)((counted, held) => counted + held).toTable(Named("table-j"), Store("table-j"), windowed, count)
        .suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream-j")).to(Named("write-j"), topic, windowed, count.option)
    assertEquals(Topology.of(joined).map(_.subtopologies.flatMap(_.closes)), Right(List("final" -> 5000L)))

  test("a suppression waiting a negative time or parts of a millisecond, or with a negative limit, is refused, and one waiting no time is not"):
    def refused(held: Suppressed.UntilTimeLimit) = Topology.of(suppressed(held)).left.toOption.map(_.toList)
    assertEquals(
      refused(Suppressed.untilTimeLimit("calm", (-1).second)),
      Some(List(TopologyError.InvalidSuppression("calm", "the time to wait must not be negative, was -1 seconds")))
    )
    assertEquals(
      refused(Suppressed.untilTimeLimit("calm", 1500.micros)),
      Some(List(TopologyError.InvalidSuppression("calm", "the time to wait must be whole milliseconds")))
    )
    assertEquals(
      refused(Suppressed.untilTimeLimit("calm", 1.second, BufferLimit.records(-1))),
      Some(List(TopologyError.InvalidSuppression("calm", "its buffer's limits must not be negative")))
    )
    assertEquals(
      refused(Suppressed.untilTimeLimit("calm", 1.second, BufferLimit.bytes(-1).shutDownWhenFull)),
      Some(List(TopologyError.InvalidSuppression("calm", "its buffer's limits must not be negative")))
    )
    assertEquals(refused(Suppressed.untilTimeLimit("calm", 0.seconds, BufferLimit.records(0))), None)
    assertEquals(
      TopologyError.InvalidSuppression("calm", "its buffer's limits must not be negative").message,
      "the suppression 'calm' cannot be used: its buffer's limits must not be negative"
    )

  test("a suppression's buffer is a store, whose name no other store may take"):
    val program =
      KStream(Named("read-5"), topic, text, text).groupByKey(text, text).count(Named("count-5"), Store("calm-store"))
        .suppress(Suppressed.untilTimeLimit("calm", 1.second)).toStream(Named("to-stream-5")).to(Named("write-5"), topic, text, count)
    assertEquals(Topology.of(program).left.toOption.map(_.toList), Some(List(TopologyError.DuplicateStore("calm-store"))))

  test("only a windowed table waits for its windows to close"):
    assert(
      compileErrors(
        """KStream(Named("in"), topic, text, text).groupByKey(text, text).count(Named("count"), Store("counts")).suppress(Suppressed.untilWindowCloses("final"))"""
      ).nonEmpty
    )
    assertEquals(
      compileErrors(
        """KStream(Named("in"), topic, text, text).groupByKey(text, text).windowedBy(TimeWindows.tumbling(1.second, grace = 0.seconds)).count(Named("count"), Store("counts")).suppress(Suppressed.untilWindowCloses("final"))"""
      ),
      ""
    )

  test("sessions with a negative gap, negative grace, parts of a millisecond, or kept too briefly are refused, and with no gap are not"):
    def refused(windows: SessionWindows, retention: Option[FiniteDuration] = None) =
      val windowed = KStream(Named("read-6"), topic, text, text).groupByKey(text, text).windowedBy(windows)
      Topology.of(
        retention.fold(windowed)(windowed.withRetention).count(Named("count-6"), Store("counts")).toStream(Named("to-stream-6"))
          .to(Named("write-6"), topic, Windowed.sessionSerde(text), count.option)
      ).left.toOption.map(_.toList)
    assertEquals(
      refused(SessionWindows.withNoGrace((-1).second)),
      Some(List(TopologyError.InvalidWindows("counts", "the inactivity gap must not be negative, was -1 seconds")))
    )
    assertEquals(
      refused(SessionWindows(1.second, grace = (-1).second)),
      Some(List(TopologyError.InvalidWindows("counts", "the grace must not be negative, was -1 seconds")))
    )
    assertEquals(
      refused(SessionWindows(1.second, grace = 1.microsecond)),
      Some(List(TopologyError.InvalidWindows("counts", "the inactivity gap and grace must be whole milliseconds")))
    )
    assertEquals(
      refused(SessionWindows(10.seconds, grace = 5.seconds), Some(14999.millis)),
      Some(List(
        TopologyError
          .InvalidWindows("counts", "the retention must be at least the sessions' inactivity gap and grace, 15000 ms, was 14999 milliseconds")
      ))
    )
    assertEquals(refused(SessionWindows.withNoGrace(0.seconds)), None)
