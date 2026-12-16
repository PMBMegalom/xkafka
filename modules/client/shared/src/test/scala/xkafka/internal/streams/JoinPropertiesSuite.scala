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

import scala.concurrent.duration.*
import scala.util.Random

import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import munit.CatsEffectSuite
import xkafka.Serde
import xkafka.streams.{JoinWindows, KStream, KTable, Named, Pipeline, Store, Suppressed, Topology}

/** What joins of a stream with a table, and of two tables, write for records generated from a fixed seed, against a model of Java's rules written
  * without the task's code, on every platform. `WindowGoldenSuite` holds the same cases against Java's on the JVM.
  */
final class JoinPropertiesSuite extends CatsEffectSuite:
  import JoinPropertiesSuite.*

  private val text = Serde.utf8[IO]
  private val out  = Topic.from("out").orFail

  private def table(topic: String) = KTable(Named(s"$topic-table"), Topic.from(topic).orFail, text, text, Store(topic))

  /** What `pipeline`'s one task writes to `out` for `events`, each arriving `Wall` ms of wall-clock time after the last. */
  private def run(pipeline: Pipeline[IO], events: List[Event]): IO[Vector[Written]] =
    Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
      events.zipWithIndex.foldLeftM((TaskState.empty, Vector.empty[Written])):
        case ((state, written), (event, index)) =>
          val input =
            TaskInput(
              event.key.map(k => Chunk.array(k.getBytes)),
              event.value.map(v => Chunk.array(v.getBytes)),
              event.timestamp,
              Headers.empty,
              event.topic
            )
          task.process(state, input, index * Wall).map: (after, outputs) =>
            val records =
              outputs.filter(_.topic == out).map(o => Written(o.key.map(k => String(k.toArray)), o.value.map(v => String(v.toArray)), o.timestamp))
            (after, written ++ records)
      .map(_._2)

  test("a stream joined and left joined with a table writes what the model does, each record with what the table holds when it comes"):
    cases(3301L, 200, "orders", "users", Set("users"), Set("orders", "users")).traverse_ { events =>
      // Read as optional, so that a record without a value reaches the join, which drops it, as Java's does.
      val orders = KStream(Named("orders"), Topic.from("orders").orFail, text, text.option)
      val inner  = orders.join(Named("join"), table("users"))((o, u) => s"${o.getOrElse("?")}:$u").to(Named("write"), out, text, text)
      val left   =
        orders.leftJoin(Named("join"), table("users"))((o, u) => s"${o.getOrElse("?")}:${u.getOrElse("-")}").to(Named("write"), out, text, text)
      (run(inner, events), run(left, events)).mapN: (joined, leftJoined) =>
        assertEquals(joined, streamTable(events, left = false), s"join of $events")
        assertEquals(leftJoined, streamTable(events, left = true), s"left join of $events")
    }

  test("two tables joined, left joined and outer joined write what the model does, deletes on either side included"):
    cases(4409L, 200, "left", "right", Set("left", "right"), Set("left", "right")).traverse_ { events =>
      def written(joined: KTable.Of[IO, String, String, Option]) = joined.toStream(Named("changes")).to(Named("write"), out, text, text.option)
      val inner                                                  = written(table("left").join(Named("join"), table("right"))((a, b) => s"$a+$b"))
      val left  = written(table("left").leftJoin(Named("join"), table("right"))((a, b) => s"$a+${b.getOrElse("-")}"))
      val outer = written(table("left").outerJoin(Named("join"), table("right"))(both => s"${both.left.getOrElse("-")}+${both.right.getOrElse("-")}"))
      (run(inner, events), run(left, events), run(outer, events)).mapN: (joined, leftJoined, outerJoined) =>
        assertEquals(joined, tables(events, Kind.Inner), s"join of $events")
        assertEquals(leftJoined, tables(events, Kind.Left), s"left join of $events")
        assertEquals(outerJoined, tables(events, Kind.Outer), s"outer join of $events")
    }

  test(
    "two streams joined, left joined and outer joined in windows write what the model does, records matching nothing held until their windows close"
  ):
    windowedCases(5501L, 1000).traverse_ { (windows, events) =>
      val lefts                                              = KStream(Named("lefts"), Topic.from("left").orFail, text, text)
      val rights                                             = KStream(Named("rights"), Topic.from("right").orFail, text, text)
      def written(joined: KStream.Of[IO, String, String, ?]) = joined.to(Named("write"), out, text, text)
      val inner = written(lefts.join(Named("join"), rights, windows, Store("pairs"), text, text, text)((a, b) => s"$a+$b"))
      val left  = written(lefts.leftJoin(Named("join"), rights, windows, Store("pairs"), text, text, text)((a, b) => s"$a+${b.getOrElse("-")}"))
      val outer =
        written(lefts.outerJoin(Named("join"), rights, windows, Store("pairs"), text, text, text)(both =>
          s"${both.left.getOrElse("-")}+${both.right.getOrElse("-")}"
        ))
      (run(inner, events), run(left, events), run(outer, events)).mapN: (joined, leftJoined, outerJoined) =>
        val context = s"windows $windows, records $events"
        assertEquals(joined, streams(windows, events, Kind.Inner), s"join in $context")
        assertEquals(leftJoined, streams(windows, events, Kind.Left), s"left join in $context")
        assertEquals(outerJoined, streams(windows, events, Kind.Outer), s"outer join in $context")
    }

  test("a table's changes held for a time limit go on as the model has them, each key's latest once the limit has passed since it was first held"):
    limitedCases(8803L, 300).traverse_ { (limit, events) =>
      val calm =
        table("users").suppress(Suppressed.untilTimeLimit("calm", limit.millis)).toStream(Named("changes")).to(Named("write"), out, text, text.option)
      run(calm, events).map(written => assertEquals(written, limited(limit, events), s"limit $limit, records $events"))
    }

object JoinPropertiesSuite:
  /** The wall-clock time between records, under the second between two looks for held records whose windows have closed. */
  val Wall: Long = 600L

  /** A record of `topic`. */
  final case class Event(topic: String, key: Option[String], value: Option[String], timestamp: Long)

  /** A record written downstream. */
  final case class Written(key: Option[String], value: Option[String], timestamp: Long)

  enum Kind:
    case Inner, Left, Outer

  /** Cases of up to 40 records of `one` topic and `other`, of three keys, their times mostly moving on; a few records of the topics `keyless` names
    * have no key, and some of those `valueless` names no value. A stream's records always have a key, since its key serde would fail on one without.
    */
  def cases(seed: Long, many: Int, one: String, other: String, keyless: Set[String], valueless: Set[String]): List[List[Event]] =
    val random = Random(seed)
    List.fill(many):
      List.tabulate(1 + random.nextInt(40))(index => index).foldLeft((Vector.empty[Event], 1000L)): (made, index) =>
        val (events, last) = made
        val time           = math.max(0L, last + random.nextInt(3000) - 1000L)
        val topic          = if random.nextBoolean() then one else other
        val key            = Option.when(random.nextInt(15) != 0 || !keyless(topic))(s"k${random.nextInt(3)}")
        val value          = Option.when(random.nextInt(5) != 0 || !valueless(topic))(s"v$index")
        (events :+ Event(topic, key, value, time), time)
      ._1.toList

  /** Java's join of a stream with a table, from its rules (`KStreamKTableJoinProcessor`, `KTableSource`): the table drops a record without a key and
    * deletes its key for one without a value, keeping each value with its record's time; the stream drops a record without a value, and one without a
    * key unless it is left joined, when it goes on joined with nothing; a keyed one goes on joined with what the table holds for its key, at its own
    * time, or, left joined, with nothing if the table holds none.
    */
  def streamTable(events: List[Event], left: Boolean): Vector[Written] =
    def joined(order: String, user: Option[String]) = if left then s"$order:${user.getOrElse("-")}" else s"$order:${user.get}"
    events.foldLeft((Map.empty[String, String], Vector.empty[Written])):
      case ((users, written), Event("users", Some(key), value, _)) => (value.fold(users - key)(users.updated(key, _)), written)
      case ((users, written), Event("users", None, _, _))          => (users, written)
      case ((users, written), Event(_, key, Some(order), at))      =>
        val user = key.flatMap(users.get)
        if user.isEmpty && !left then (users, written) else (users, written :+ Written(key, Some(joined(order, user)), at))
      case (done, _) => done
    ._2

  /** Java's join of two tables, from its rules (`KTableKTable{Inner,Left,Right,Outer}Join`, `KTableSource`, `KTableImpl.doJoin`). Each table drops a
    * record without a key and keeps each value with its record's time. A change goes on with the side's old value only where the join needs it: the
    * left side's for a left or outer join, the right side's for an outer join. A change on one side, looking up the other side's value:
    *   - joined: goes on only if the other side holds the key, as the joined values or none, at the later of the two times;
    *   - left joined, from the left: where the right holds nothing, goes on as the left value joined with nothing, unless it has neither a new nor an
    *     old value, at its own time; otherwise as for a join;
    *   - left joined, from the right: goes on only if the left holds the key, as the left value joined with the right's new value, even none;
    *   - outer joined: where the other side holds nothing, goes on as its new value joined with nothing, unless it has neither a new nor an old
    *     value, at its own time; otherwise as the two joined, at the later time.
    */
  def tables(events: List[Event], kind: Kind): Vector[Written] =
    def joined(left: Option[String], right: Option[String]): String =
      kind match
        case Kind.Inner => s"${left.get}+${right.get}"
        case _          => s"${left.getOrElse("-")}+${right.getOrElse("-")}"
    type Table = Map[String, (String, Long)]
    events.foldLeft((Map.empty: Table, Map.empty: Table, Vector.empty[Written])):
      case ((lefts, rights, written), Event(topic, Some(key), value, at)) =>
        val fromLeft                                                    = topic == "left"
        val (mine, theirs)                                              = if fromLeft then (lefts, rights) else (rights, lefts)
        val sendsOld                                                    = kind == Kind.Outer || (kind == Kind.Left && fromLeft)
        val old                                                         = if sendsOld then mine.get(key).map(_._1) else None
        val updated                                                     = value.fold(mine - key)(v => mine.updated(key, (v, at)))
        val other                                                       = theirs.get(key)
        def pair(mineValue: Option[String], otherValue: Option[String]) =
          if fromLeft then joined(mineValue, otherValue) else joined(otherValue, mineValue)
        val change: Option[Written] =
          (kind, other) match
            case (Kind.Inner, None)                        => None
            case (Kind.Inner, Some((theirValue, theirAt))) =>
              Some(Written(Some(key), value.map(v => pair(Some(v), Some(theirValue))), math.max(at, theirAt)))
            case (Kind.Left, _) if !fromLeft =>
              other.map((leftValue, leftAt) => Written(Some(key), Some(joined(Some(leftValue), value)), math.max(at, leftAt)))
            case (_, None) => Option.when(value.nonEmpty || old.nonEmpty)(Written(Some(key), value.map(v => pair(Some(v), None)), at))
            case (_, Some((theirValue, theirAt))) =>
              val result = if kind == Kind.Outer then Some(pair(value, Some(theirValue))) else value.map(v => pair(Some(v), Some(theirValue)))
              Some(Written(Some(key), result, math.max(at, theirAt)))
        val (newLefts, newRights) = if fromLeft then (updated, rights) else (lefts, updated)
        (newLefts, newRights, written ++ change)
      case (done, _) => done
    ._3

  /** Cases of join windows, five or two seconds either way or reaching further one way than the other, with a grace of none or two seconds, and up to
    * 40 records of the topics "left" and "right", of three keys, their times on the half second or a millisecond either side of it.
    */
  def windowedCases(seed: Long, many: Int): List[(JoinWindows, List[Event])] =
    val random = Random(seed)
    List.fill(many):
      val difference = List(2000L, 5000L)(random.nextInt(2))
      val grace      = List(0L, 2000L)(random.nextInt(2))
      val symmetric  = JoinWindows(difference.millis, grace = grace.millis)
      val windows    =
        List(
          symmetric,
          symmetric.withBefore(1.second).withAfter((difference + 1000L).millis),
          symmetric.withBefore((difference + 2000L).millis).withAfter((-2).seconds)
        )(random.nextInt(3))
      val events =
        List.tabulate(1 + random.nextInt(40))(identity).foldLeft((Vector.empty[Event], 500L * random.nextInt(10))): (made, index) =>
          val (events, last) = made
          val time           = math.max(0L, last + 500L * (random.nextInt(13) - 4))
          val nudged         = math.max(0L, time + List(0L, 0L, 0L, 1L, -1L)(random.nextInt(5)))
          (events :+ Event(if random.nextBoolean() then "left" else "right", Some(s"k${random.nextInt(3)}"), Some(s"v$index"), nudged), time)
        ._1.toList
      (windows, events)

  /** Java's join of two streams in windows, from its rules (`KStreamKStreamJoin`, `KStreamJoinWindow`, `ListValueStore`, `InMemoryWindowStore`):
    *   - Both sides share a stream time, the latest record time so far, and each side keeps its records in a window store of its own, by key, whose
    *     clock is the latest time put and which holds a record until the clock is a retention, the windows' size and grace, past it. A record is put
    *     after it has been joined.
    *   - A record joins, in time order, each record of the other side with its key from its time less the windows' reach back to its time plus their
    *     reach forward, each at the later of the two times; the left side reaches back `before` and forward `after`, the right side the other way.
    *   - A record of a side that keeps records matching nothing (the left of a left join, either of an outer join) that matches nothing goes on alone
    *     at once if its reach forward is already behind the stream time, and is otherwise held, by its time, its side (the right first) and its key.
    *     Joining a held record of the other side drops it, with the others of its time, side and key.
    *   - Held records are looked at before a record is joined, when its time is the stream time, the earliest held time plus the record's own reach
    *     forward and the grace is behind the stream time, and the wall clock is a second past the last look. A look goes through them in order,
    *     sending each alone at its own time and dropping it, except one whose window is still open (a left record's `after` or a right record's
    *     `before` plus the grace is not behind the stream time), and stops once it has met an open one of each side. The earliest held time is then
    *     the time of the last held record looked at, even one sent on.
    */
  def streams(windows: JoinWindows, events: List[Event], kind: Kind): Vector[Written] =
    val before                                              = windows.beforeMillis
    val after                                               = windows.afterMillis
    val grace                                               = windows.graceMillis
    val retention                                           = windows.sizeMillis + grace
    val holds                                               = kind != Kind.Inner
    def keeps(left: Boolean)                                = kind == Kind.Outer || (kind == Kind.Left && left)
    def joined(left: Option[String], right: Option[String]) =
      kind match
        case Kind.Inner => s"${left.get}+${right.get}"
        case _          => s"${left.getOrElse("-")}+${right.getOrElse("-")}"
    final case class Side(records: Vector[(String, Long, String)], clock: Long):
      def put(key: String, time: Long, value: String): Side =
        val ticked = math.max(clock, time)
        val kept   = if time <= ticked - retention then records else records :+ ((key, time, value))
        Side(kept.filter(_._2 > ticked - retention), ticked)
    // Held records by time, side (the right first) and key, each with its values in the order held.
    type HeldKey = (Long, Int, String)
    final case class State(
        streamTime: Long,
        minTime: Long,
        nextEmit: Long,
        lefts: Side,
        rights: Side,
        held: scala.collection.immutable.SortedMap[HeldKey, Vector[String]],
        written: Vector[Written]
    )
    val start =
      State(
        -1L,
        Long.MaxValue,
        0L,
        Side(Vector.empty, Long.MinValue),
        Side(Vector.empty, Long.MinValue),
        scala.collection.immutable.SortedMap.empty,
        Vector.empty
      )
    def look(state: State, now: Long, reachForward: Long): State =
      if state.minTime + reachForward + grace >= state.streamTime || now < state.nextEmit then state
      else
        val entries = state.held.toVector.flatMap((key, values) => values.map(key -> _))
        @scala.annotation.tailrec
        def go(
            index: Int,
            minTime: Long,
            leftOpen: Boolean,
            rightOpen: Boolean,
            sent: Vector[Written],
            dropped: Set[HeldKey]
        ): (Long, Vector[Written], Set[HeldKey]) =
          if index == entries.size then (minTime, sent, dropped)
          else
            val ((time, side, key), value) = entries(index)
            if leftOpen && rightOpen then (time, sent, dropped)
            else
              val left = side == 1
              if time + (if left then after else before) + grace >= state.streamTime then
                go(index + 1, time, leftOpen || left, rightOpen || !left, sent, dropped)
              else
                val result = if left then joined(Some(value), None) else joined(None, Some(value))
                go(index + 1, time, leftOpen, rightOpen, sent :+ Written(Some(key), Some(result), time), dropped + ((time, side, key)))
        val (minTime, sent, dropped) = go(0, Long.MaxValue, false, false, Vector.empty, Set.empty)
        state.copy(minTime = minTime, nextEmit = now + 1000L, held = state.held -- dropped, written = state.written ++ sent)
    events.zipWithIndex.foldLeft(start):
      case (state, (Event(topic, Some(key), Some(value), time), index)) =>
        val left                      = topic == "left"
        val (reachBack, reachForward) = if left then (before, after) else (after, before)
        val timed                     = state.copy(streamTime = math.max(state.streamTime, time))
        val looked                    = if holds && time == timed.streamTime then look(timed, index * Wall, reachForward) else timed
        val other                     = if left then looked.rights else looked.lefts
        val from                      = math.max(0L, time - reachBack)
        val to                        = math.max(0L, time + reachForward)
        val matches                   = other.records.filter((k, t, _) => k == key && t >= from && t <= to).sortBy(_._2)
        val otherSide                 = if left then 0 else 1
        val pairs                     =
          matches.map: (_, otherTime, otherValue) =>
            Written(
              Some(key),
              Some(if left then joined(Some(value), Some(otherValue)) else joined(Some(otherValue), Some(value))),
              math.max(time, otherTime)
            )
        val unheld                = matches.foldLeft(looked.held)((held, found) => held - ((found._2, otherSide, key)))
        def alone                 = if left then joined(Some(value), None) else joined(None, Some(value))
        val (held, minTime, sent) =
          if matches.nonEmpty || !keeps(left) then (unheld, looked.minTime, pairs)
          else if to < looked.streamTime then (unheld, looked.minTime, Vector(Written(Some(key), Some(alone), time)))
          else
            val heldKey = (time, if left then 1 else 0, key)
            (unheld.updated(heldKey, unheld.getOrElse(heldKey, Vector.empty) :+ value), math.min(looked.minTime, time), Vector.empty)
        val (lefts, rights) =
          if left then (looked.lefts.put(key, time, value), looked.rights) else (looked.lefts, looked.rights.put(key, time, value))
        looked.copy(minTime = minTime, lefts = lefts, rights = rights, held = held, written = looked.written ++ sent)
      case (state, _) => state
    .written

  /** Cases of a time limit of 1, 2 or 5 s and up to 40 records of the topic "users", their times moving on and going back, on the half second, so
    * that a key is often held for exactly the limit.
    */
  def limitedCases(seed: Long, many: Int): List[(Long, List[Event])] =
    val random = Random(seed)
    List.fill(many):
      val limit = List(1000L, 2000L, 5000L)(random.nextInt(3))
      (
        limit,
        cases(random.nextLong(), 1, "users", "users", Set("users"), Set("users")).head
          .map(event => event.copy(timestamp = event.timestamp / 500L * 500L))
      )

  /** Java's suppression of a table's changes for a time limit, from its rules (`KTableSuppressProcessorSupplier`,
    * `InMemoryTimeOrderedKeyValueChangeBuffer`): the table drops a record without a key and passes on every other, a delete included. The buffer's
    * stream time is the latest time of the changes it has been sent. It holds each key's latest change, at the time the key was first held, which a
    * later change does not move; once that time is no later than stream time less the limit, it sends the change on, earliest held first and then by
    * key, at the time of the latest change.
    */
  def limited(limit: Long, events: List[Event]): Vector[Written] =
    events.foldLeft((Long.MinValue, Map.empty[String, (Long, Option[String], Long)], Vector.empty[Written])):
      case ((streamTime, held, sent), Event(_, Some(key), value, at)) =>
        val now     = math.max(streamTime, at)
        val holding = held.updated(key, (held.get(key).fold(at)(_._1), value, at))
        val due     = holding.toVector.filter(_._2._1 <= now - limit).sortBy((key, held) => (held._1, key))
        (now, holding -- due.map(_._1), sent ++ due.map((key, held) => Written(Some(key), held._2, held._3)))
      case (done, _) => done
    ._3
