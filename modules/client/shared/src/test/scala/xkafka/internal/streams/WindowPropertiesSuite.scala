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
package internal
package streams

import java.nio.ByteBuffer

import scala.concurrent.duration.*
import scala.util.Random

import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import munit.CatsEffectSuite
import xkafka.Serde
import xkafka.streams.{KStream, Named, Pipeline, SessionWindows, SlidingWindows, Store, Suppressed, TimeWindows, Topology, Windowed}

/** What windowed steps write and keep for records generated from a fixed seed, against a model of Java's rules written without the task's code, on
  * every platform. `WindowGoldenSuite` holds the same rules against Java's on the JVM, for fixed records.
  */
final class WindowPropertiesSuite extends CatsEffectSuite:
  import WindowPropertiesSuite.*

  private val text  = Serde.utf8[IO]
  private val count = Serde.long[IO]
  private val in    = Topic.from("in").orFail
  private val out   = Topic.from("out").orFail

  private def bytes(text: String): Option[Chunk[Byte]] = Some(Chunk.array(text.getBytes))
  private def long(bytes: Chunk[Byte]): Long           = ByteBuffer.wrap(bytes.toArray).getLong

  /** The windows `windows` makes of `in`'s records by key, counted into the store "counts". */
  private def counting(windows: TimeWindows) =
    KStream(Named("read"), in, text, text).groupByKey(text, text).windowedBy(windows).count(Named("count"), Store("counts"))

  private def written(windows: TimeWindows) = Windowed.timeSerde(text, windows.sizeMillis.millis)

  /** What `pipeline`'s task writes to `out` for `inputs`, each arriving two seconds of wall-clock time after the last, and its state after them. */
  private def run(pipeline: Pipeline[IO], inputs: List[(String, Long)]): IO[(Task[IO], TaskState, Vector[Update])] =
    Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
      inputs.zipWithIndex.foldLeftM((TaskState.empty, Vector.empty[Update])):
        case ((state, written), ((key, timestamp), index)) => task
            .process(state, TaskInput(bytes(key), bytes("v"), timestamp, Headers.empty), index * 2000L).map: (after, outputs) =>
              val updates =
                outputs.filter(_.topic == out).map: output =>
                  val windowed = output.key.get
                  Update(
                    String(windowed.take(windowed.size - 8).toArray),
                    long(windowed.drop(windowed.size - 8)),
                    long(output.value.get),
                    output.timestamp
                  )
              (after, written ++ updates)
      .map((state, written) => (task, state, written))

  test("counting in tumbling and hopping windows writes each update and keeps each count as the model does, records past the grace dropped"):
    cases(1093L, 200).traverse_ { (windows, inputs) =>
      val pipeline  = counting(windows).toStream(Named("to-stream")).to(Named("write"), out, written(windows), count)
      val retention = Topology.of(pipeline).orFail.subtopologies.head.retentions("counts")
      val expected  = counted(windows, retention, inputs)
      run(pipeline, inputs).flatMap: (task, state, updates) =>
        task.contents(state, "counts").map: held =>
          val kept    = held.toVector.map((key, stored) => (String(key.take(key.size - 12).toArray), WindowStore.startOf(key)) -> long(stored.value))
          val context = s"windows $windows, records $inputs"
          assertEquals(updates, expected.updates, context)
          assertEquals(kept.toMap, expected.kept, context)
    }

  test("final results of tumbling and hopping windows go on as the model does, each window's last count once, after its end and grace"):
    cases(2287L, 200).traverse_ { (windows, inputs) =>
      val pipeline =
        counting(windows).suppress(Suppressed.untilWindowCloses("final")).toStream(Named("to-stream"))
          .to(Named("write"), out, written(windows), count)
      run(pipeline, inputs).map: (_, _, updates) =>
        assertEquals(updates, suppressed(windows, counted(windows, Long.MaxValue, inputs).updates), s"windows $windows, records $inputs")
    }

  test("reducing in sessions writes what the model does, sessions merged in the store's order and those merged away sent on as tombstones"):
    sessionCases(6607L, 300).traverse_ { (windows, inputs) =>
      val pipeline =
        KStream(Named("read"), in, text, text).groupByKey(text, text).windowedBy(windows).reduce(Named("reduce"), Store("joined"))(_ + _)
          .toStream(Named("to-stream")).to(Named("write"), out, Windowed.sessionSerde(text), text.option)
      val values = inputs.zipWithIndex.map { case ((key, timestamp), index) => (key, s"v$index,", timestamp) }
      Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
        values.zipWithIndex.foldLeftM((TaskState.empty, Vector.empty[Session])):
          case ((state, written), ((key, value, timestamp), index)) => task
              .process(state, TaskInput(bytes(key), bytes(value), timestamp, Headers.empty), index * 2000L).map: (after, outputs) =>
                val sessions =
                  outputs.filter(_.topic == out).map: output =>
                    val windowed = output.key.get
                    val end      = long(windowed.drop(windowed.size - 16).take(8))
                    Session(
                      String(windowed.take(windowed.size - 16).toArray),
                      long(windowed.drop(windowed.size - 8)),
                      end,
                      output.value.map(v => String(v.toArray)),
                      output.timestamp
                    )
                (after, written ++ sessions)
        .map((_, written) => assertEquals(written, reduced(windows, values), s"windows $windows, records $values"))
    }

  test("reducing in sliding windows writes and keeps what the model does, for records out of order, at equal times and early"):
    slidingCases(7703L, 300).traverse_ { (windows, inputs) =>
      val difference = windows.differenceMillis
      val pipeline   =
        KStream(Named("read"), in, text, text).groupByKey(text, text).windowedBy(windows).reduce(Named("reduce"), Store("joined"))(_ + _)
          .toStream(Named("to-stream")).to(Named("write"), out, Windowed.timeSerde(text, difference.millis), text)
      val values   = inputs.zipWithIndex.map { case ((key, timestamp), index) => (key, s"v$index,", timestamp) }
      val expected = slid(windows, values)
      Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
        values.zipWithIndex.foldLeftM((TaskState.empty, Vector.empty[Slid])):
          case ((state, written), ((key, value, timestamp), index)) => task
              .process(state, TaskInput(bytes(key), bytes(value), timestamp, Headers.empty), index * 2000L).map: (after, outputs) =>
                val updates =
                  outputs.filter(_.topic == out).map: output =>
                    val windowed = output.key.get
                    Slid(
                      String(windowed.take(windowed.size - 8).toArray),
                      long(windowed.drop(windowed.size - 8)),
                      String(output.value.get.toArray),
                      output.timestamp
                    )
                (after, written ++ updates)
        .flatMap: (state, written) =>
          task.contents(state, "joined").map: held =>
            val kept =
              held.toVector.map((key, stored) => (String(key.take(key.size - 12).toArray), WindowStore.startOf(key)) -> String(stored.value.toArray))
            val context = s"windows $windows, records $values"
            assertEquals(written, expected.updates, context)
            assertEquals(kept.toMap, expected.kept, context)
    }

object WindowPropertiesSuite:
  /** A window's count as written downstream: its key, its start, the count and the record's time. */
  final case class Update(key: String, start: Long, count: Long, timestamp: Long)

  /** What a count writes, and what its store keeps by key and window start. */
  final case class Counted(updates: Vector[Update], kept: Map[(String, Long), Long])

  /** Each case's windows, of 10 s, tumbling or hopping, with a grace of none, 2 s or 5 s, and its records. */
  def cases(seed: Long, many: Int): List[(TimeWindows, List[(String, Long)])] =
    val random = Random(seed)
    List.fill(many):
      val advance = List(10000L, 10000L, 5000L, 3000L)(random.nextInt(4))
      val grace   = List(0L, 2000L, 5000L)(random.nextInt(3))
      (TimeWindows.hopping(10.seconds, advance = advance.millis, grace = grace.millis), records(random))

  /** Up to 40 records of three keys, record time mostly moving on but often going back, some way past any grace, and never before 0. Times are on the
    * half second, where windows start and end and graces run out, or a millisecond either side of it.
    */
  def records(random: Random): List[(String, Long)] =
    def near(time: Long) = math.max(0L, time + List(0L, 0L, 0L, 1L, -1L)(random.nextInt(5)))
    val many             = 1 + random.nextInt(40)
    List.iterate((s"k${random.nextInt(3)}", 500L * random.nextInt(10)), many): (_, last) =>
      (s"k${random.nextInt(3)}", math.max(0L, last + 500L * (random.nextInt(29) - 12)))
    .map((key, time) => (key, near(time)))

  /** Every window of `size` every `advance` from 0 that holds `timestamp`, its start included and its end not, earliest first. */
  def windowsHolding(timestamp: Long, size: Long, advance: Long): List[Long] = (0L to timestamp by advance).filter(start => start + size > timestamp)
    .toList

  /** Java's windowed count, from its rules: stream time is the latest record time so far, the current record's included; a window has closed once its
    * end is no later than stream time less the grace, and a record only counts in the windows it falls in that have not; each count goes on at the
    * latest time of the records in it. The store's clock is the latest window start written, and it keeps a window until that clock reaches a whole
    * retention past its start.
    */
  def counted(windows: TimeWindows, retention: Long, inputs: List[(String, Long)]): Counted =
    val size                 = windows.sizeMillis
    val advance              = windows.advanceMillis
    val grace                = windows.graceMillis
    val (_, counts, updates) =
      inputs.foldLeft((Long.MinValue, Map.empty[(String, Long), (Long, Long)], Vector.empty[Update])):
        case ((streamTime, counts, updates), (key, timestamp)) =>
          val now  = math.max(streamTime, timestamp)
          val open = windowsHolding(timestamp, size, advance).filter(_ + size > now - grace)
          open.foldLeft((now, counts, updates)):
            case ((now, counts, updates), start) =>
              val (count, at) = counts.get((key, start)).fold((1L, timestamp))((count, at) => (count + 1, math.max(at, timestamp)))
              (now, counts.updated((key, start), (count, at)), updates :+ Update(key, start, count, at))
    val clock = updates.map(_.start).maxOption.getOrElse(Long.MinValue)
    Counted(updates, counts.collect { case (window @ (_, start), (count, _)) if start > clock - retention => window -> count })

  /** Java's final results of windows, from its rules: the buffer's stream time is the latest time of the updates it has been sent, so records the
    * count dropped do not move it; it holds each window's latest update, and once that stream time less the grace reaches a window's end it sends the
    * window on, earliest end first and then by key, at the time of the update it held.
    */
  def suppressed(windows: TimeWindows, updates: Vector[Update]): Vector[Update] =
    val size  = windows.sizeMillis
    val grace = windows.graceMillis
    updates.foldLeft((Long.MinValue, Map.empty[(String, Long), Update], Vector.empty[Update])):
      case ((streamTime, held, sent), update) =>
        val now               = math.max(streamTime, update.timestamp)
        val holding           = held.updated((update.key, update.start), update)
        val (closed, waiting) = holding.partition((_, held) => held.start + size <= now - grace)
        (now, waiting, sent ++ closed.values.toVector.sortBy(held => (held.start + size, held.key)))
    ._3

  /** A session as written downstream: its key, start and end, the value, none for one merged away, and its time. */
  final case class Session(key: String, start: Long, end: Long, value: Option[String], timestamp: Long)

  /** Each case's sessions, an inactivity gap of 2 or 5 s and a grace of none, 2 s or 5 s, and its records. */
  def sessionCases(seed: Long, many: Int): List[(SessionWindows, List[(String, Long)])] =
    val random = Random(seed)
    List.fill(many):
      val gap   = List(2000L, 5000L)(random.nextInt(2))
      val grace = List(0L, 2000L, 5000L)(random.nextInt(3))
      (SessionWindows(gap.millis, grace = grace.millis), records(random))

  /** Java's reduce in sessions, from its rules (`KStreamSessionWindowAggregate`, `InMemorySessionStore`): stream time is the latest record time so
    * far, the current record's included. A record finds its key's sessions ending no sooner than the gap before it and starting no later than the gap
    * after it, which the store gives by end and then start, and merges them, in that order, and then its own value, into a session from the earliest
    * start, its time included, to the latest end. One ending before stream time less the grace and the gap is dropped. Otherwise the sessions found,
    * unless the merged one is the record's alone, are removed and sent on as tombstones, and the merged one is kept and sent on, each at its end. The
    * store's clock is the latest end put; it holds no session ending a retention, the gap and the grace, or more before it.
    */
  def reduced(windows: SessionWindows, inputs: List[(String, String, Long)]): Vector[Session] =
    val gap       = windows.gapMillis
    val grace     = windows.graceMillis
    val retention = gap + grace
    type Held = Map[(String, Long, Long), String]
    inputs.foldLeft((Long.MinValue, Long.MinValue, Map.empty: Held, Vector.empty[Session])):
      case ((streamTime, clock, held, written), (key, value, timestamp)) =>
        val now   = math.max(streamTime, timestamp)
        val close = now - grace - gap
        val found =
          held.toVector.collect {
            case ((k, start, end), v) if k == key && end >= timestamp - gap && start <= timestamp + gap && end > clock - retention => (start, end, v)
          }.sortBy((start, end, _) => (end, start))
        val start = (timestamp +: found.map(_._1)).min
        val end   = (timestamp +: found.map(_._2)).max
        if end < close then (now, clock, held, written)
        else
          val merged  = found.map(_._3).mkString + value
          val removed = if (start, end) == (timestamp, timestamp) then Vector.empty else found
          val ticked  = math.max(clock, end)
          val without = held -- removed.map((s, e, _) => (key, s, e))
          val kept    =
            (if end <= ticked - retention then without else without.updated((key, start, end), merged))
              .filter((window, _) => window._3 > ticked - retention)
          val sent = removed.map((s, e, _) => Session(key, s, e, None, e)) :+ Session(key, start, end, Some(merged), end)
          (now, ticked, kept, written ++ sent)
    ._4

  /** A sliding window's value as written downstream: its key, its start, the value and its time. */
  final case class Slid(key: String, start: Long, value: String, timestamp: Long)

  /** What a reduce in sliding windows writes, and what its store keeps by key and window start. */
  final case class Sliding(updates: Vector[Slid], kept: Map[(String, Long), String])

  /** Each case's windows, a time difference of 2 or 5 s and a grace of none, 2 s or 5 s, and its records, many of them within the difference of 0. */
  def slidingCases(seed: Long, many: Int): List[(SlidingWindows, List[(String, Long)])] =
    val random = Random(seed)
    List.fill(many):
      val difference = List(2000L, 5000L)(random.nextInt(2))
      val grace      = List(0L, 2000L, 5000L)(random.nextInt(3))
      (SlidingWindows(difference.millis, grace = grace.millis), records(random))

  /** Java's reduce in sliding windows, written from `KStreamSlidingWindowAggregate` (its `processReverse`, `processEarly` and `createWindows`), over
    * a window store whose clock is the latest window start put and which holds a window until that clock is a retention, twice the difference and the
    * grace, past its start. A window holds the reduced value and the latest time of its records.
    */
  def slid(windows: SlidingWindows, inputs: List[(String, String, Long)]): Sliding =
    val difference = windows.differenceMillis
    val grace      = windows.graceMillis
    val retention  = 2 * difference + grace
    type Held = Map[(String, Long), (String, Long)]
    final case class Run(streamTime: Long, clock: Long, held: Held, updates: Vector[Slid]):
      def put(key: String, start: Long, value: String, at: Long): Run =
        val ticked = math.max(clock, start)
        val kept   = if start <= ticked - retention then held else held.updated((key, start), (value, at))
        copy(clock = ticked, held = kept.filter((window, _) => window._2 > ticked - retention))
      def visible(key: String, from: Long, to: Long): Vector[(Long, (String, Long))] =
        held.toVector.collect { case ((k, start), held) if k == key && start >= from && start <= to && start > clock - retention => (start, held) }
          .sortBy(_._1)
      // Java's updateWindowAndForward: folds the record into a window not yet closed, from what it held or from nothing.
      def update(key: String, value: String, at: Long, close: Long)(start: Long, before: Option[(String, Long)]): Run =
        if start + difference < close then this
        else
          val (reduced, time) = before.fold((value, at))((held, heldAt) => (held + value, math.max(at, heldAt)))
          put(key, start, reduced, time).copy(updates = updates :+ Slid(key, start, reduced, time))
      def right(key: String, at: Long, agg: (String, Long)): Run =
        put(key, at + 1, agg._1, agg._2).copy(updates = updates :+ Slid(key, at + 1, agg._1, agg._2))
    val start = Run(Long.MinValue, Long.MinValue, Map.empty, Vector.empty)
    val ran   =
      inputs.foldLeft(start):
        case (run, (key, value, at)) =>
          val timed = run.copy(streamTime = math.max(run.streamTime, at))
          val close = timed.streamTime - grace
          if at + difference < close then timed
          else if at < difference then
            // processEarly
            val found                                                 = timed.visible(key, 0L, at + 1)
            val (afterFound, combined, rightAgg, rightMade, previous) =
              found.foldLeft((timed, Option.empty[(String, Long)], Option.empty[(String, Long)], false, Option.empty[Long])):
                case ((r, combined, rightAgg, rightMade, previous), (start, held)) =>
                  if start == 0L then (r, Some(held), rightAgg, rightMade, if held._2 < at then Some(held._2) else previous)
                  else if start <= at then (r.update(key, value, at, close)(start, Some(held)), combined, Some(held), rightMade, previous)
                  else (r, combined, rightAgg, true, previous)
            val starts    = found.map(_._1).toSet
            val rightFrom = rightAgg.orElse(combined.filter(_._2 > at))
            val withRight = if !rightMade && rightFrom.exists(_._2 > at) then afterFound.right(key, at, rightFrom.get) else afterFound
            val withPrev  = previous.filterNot(p => starts(p + 1)).fold(withRight)(p => withRight.update(key, value, at, close)(p + 1, None))
            withPrev.update(key, value, at, close)(0L, combined)
          else
            // processReverse, then createWindows
            val found = timed.visible(key, math.max(0L, at - 2 * difference), at + 1).reverse
            @scala.annotation.tailrec
            def go(
                index: Int,
                r: Run,
                starts: Set[Long],
                leftAgg: Option[(String, Long)],
                rightAgg: Option[(String, Long)],
                leftMade: Boolean,
                rightMade: Boolean,
                previous: Option[Long]
            ): Run =
              if index == found.size then create(r, starts, leftAgg, rightAgg, leftMade, rightMade, previous)
              else
                val (start, held) = found(index)
                val end           = start + difference
                val seen          = starts + start
                if start == at + 1 then go(index + 1, r, seen, leftAgg, rightAgg, leftMade, true, previous)
                else if end > at then
                  go(
                    index + 1,
                    r.update(key, value, at, close)(start, Some(held)),
                    seen,
                    leftAgg,
                    rightAgg.orElse(Some(held)),
                    leftMade,
                    rightMade,
                    previous
                  )
                else if end == at then
                  val updated = r.update(key, value, at, close)(start, Some(held))
                  if held._2 < at then go(index + 1, updated, seen, leftAgg, rightAgg, true, rightMade, Some(held._2)) else updated
                else create(r, seen, Some(held), rightAgg, leftMade, rightMade, Some(held._2))
            def create(
                r: Run,
                starts: Set[Long],
                leftAgg: Option[(String, Long)],
                rightAgg: Option[(String, Long)],
                leftMade: Boolean,
                rightMade: Boolean,
                previous: Option[Long]
            ): Run =
              val withPrev =
                previous.filter(p => !starts(p + 1) && p + 1 + difference >= at).fold(r)(p => r.update(key, value, at, close)(p + 1, None))
              val withLeft =
                if leftMade then withPrev
                else
                  val before = previous.filter(p => at - difference <= p).flatMap(_ => leftAgg.map((agg, _) => (agg, at)))
                  withPrev.update(key, value, at, close)(at - difference, before)
              if !rightMade && rightAgg.exists(_._2 > at) then withLeft.right(key, at, rightAgg.get) else withLeft
            go(0, timed, Set.empty, None, None, false, false, None)
    Sliding(ran.updates, ran.held.view.mapValues(_._1).toMap)
