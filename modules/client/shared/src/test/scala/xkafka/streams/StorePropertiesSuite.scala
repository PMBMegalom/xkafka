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

import scala.concurrent.duration.*
import scala.util.Random

import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import munit.CatsEffectSuite
import xkafka.internal.streams.{Task, TaskInput, TaskState}

/** What a processor's key-value, window and session stores give back for scripts of writes and reads generated from a fixed seed, against models of
  * Java's in-memory stores written without the stores' code, on every platform, with the task committing after some records and not others. Each
  * record's value is a command, and its result goes on. `ProcessorGoldenSuite`, `WindowStoreGoldenSuite` and `SessionStoreGoldenSuite` run the same
  * scripts against Java's on the JVM.
  */
final class StorePropertiesSuite extends CatsEffectSuite:
  import StorePropertiesSuite.*

  private val text = Serde.utf8[IO]
  private val in   = Topic.from("in").orFail
  private val out  = Topic.from("out").orFail

  private def at(value: String): Timestamp = Timestamp.fromEpochMillis(value.toLong)

  private def shown[K](found: fs2.Stream[IO, (K, String)])(show: K => String): IO[String] =
    found.compile.toList.map(_.map((key, held) => s"${show(key)}=$held").mkString(","))

  private def windowed(key: Windowed[String]) = s"${key.key}@${key.window.start}-${key.window.end}"

  /** The results `logic` gives for each command of `script`, the task committing after the records `commits` names. */
  private def results(logic: Processor[IO, String, String, String, String], script: List[String], commits: Set[Int]): IO[List[String]] =
    val pipeline = KStream(Named("read"), in, text, text).process(Named("proc"), logic).to(Named("write"), out, text, text)
    Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
      script.zipWithIndex.foldLeftM((task.started(TaskState.empty, 0L), Vector.empty[String])):
        case ((state, done), (command, index)) =>
          val input =
            TaskInput(
              Some(Chunk.array("k".getBytes)),
              Some(Chunk.array(command.getBytes("UTF-8"))),
              index.toLong,
              Headers.empty,
              "in",
              0,
              index.toLong
            )
          task.process(state, input, 0L).flatMap: (after, outputs) =>
            val written = outputs.filter(_.topic == out).flatMap(_.value).map(v => String(v.toArray, "UTF-8"))
            (if commits(index) then task.stored(after) else IO.pure(after)).map(committed => (committed, done ++ written))
      .map(_._2.toList)

  test("a key-value store gives back what the model does for scripts of puts, deletes, gets, ranges, scans and their reverses"):
    keyValueScripts(9901L, 200).traverse_ { (script, commits) =>
      val logic =
        Processor.withStore(KeyValueStore.of(Store("kept"), text, text)): (kept: KeyValueStore[IO, String, String]) =>
          Processor.onRecord[IO, String, String, String, String]: record =>
            val result: IO[String] =
              record.value.split(':').toList match
                case List("put", key, value)         => kept.put(key, value).as("put")
                case List("delete", key)             => kept.delete(key).map(old => s"deleted ${old.getOrElse("none")}")
                case List("putIfAbsent", key, value) => kept.putIfAbsent(key, value).map(old => s"absent ${old.getOrElse("none")}")
                case List("get", key)                => kept.get(key).map(_.getOrElse("none"))
                case List("range", from, to)         => shown(kept.range(from, to))(identity)
                case List("reverseRange", from, to)  => shown(kept.reverseRange(from, to))(identity)
                case List("all")                     => shown(kept.all)(identity)
                case List("reverseAll")              => shown(kept.reverseAll)(identity)
                case List("prefix", prefix)          => shown(kept.prefixScan(prefix, Serializer.utf8[IO]))(identity)
                case other                           => IO.raiseError(new IllegalArgumentException(s"no such command: $other"))
            result.map(found => List(record.withValue(found)))
      results(logic, script, commits).map(found => assertEquals(found, keyValue(script), s"script $script, committing after $commits"))
    }

  test("a window store gives back what the model does for scripts of writes and reads by key, key range and time, expiring windows as Java's does"):
    windowScripts(9902L, 200).traverse_ { (retention, script, commits) =>
      val store = WindowStore.of(Store("kept"), text, text, size = WindowSize.millis, retention = retention.millis)
      val logic =
        Processor.withStore(store): (kept: WindowStore[IO, String, String]) =>
          Processor.onRecord[IO, String, String, String, String]: record =>
            val result: IO[String] =
              record.value.split(':').toList match
                case List("put", key, value, start)         => kept.put(key, value, at(start)).as("put")
                case List("delete", key, start)             => kept.delete(key, at(start)).as("deleted")
                case List("get", key, start)                => kept.fetch(key, at(start)).map(_.getOrElse("none"))
                case List("fetch", key, from, to)           => shown(kept.fetch(key, at(from), at(to)))(_.epochMillis.toString)
                case List("reverseFetch", key, from, to)    => shown(kept.reverseFetch(key, at(from), at(to)))(_.epochMillis.toString)
                case List("range", first, last, from, to)   => shown(kept.fetchRange(first, last, at(from), at(to)))(windowed)
                case List("reverse", first, last, from, to) => shown(kept.reverseFetchRange(first, last, at(from), at(to)))(windowed)
                case List("fetchAll", from, to)             => shown(kept.fetchAll(at(from), at(to)))(windowed)
                case List("reverseFetchAll", from, to)      => shown(kept.reverseFetchAll(at(from), at(to)))(windowed)
                case List("all")                            => shown(kept.all)(windowed)
                case List("reverseAll")                     => shown(kept.reverseAll)(windowed)
                case other                                  => IO.raiseError(new IllegalArgumentException(s"no such command: $other"))
            result.map(found => List(record.withValue(found)))
      results(logic, script, commits)
        .map(found => assertEquals(found, windows(retention, script), s"retention $retention, script $script, committing after $commits"))
    }

  test("a session store gives back what the model does for scripts of writes, removes and finds, expiring sessions as Java's does"):
    sessionScripts(9903L, 200).traverse_ { (retention, script, commits) =>
      def session(key: String, start: String, end: String)                = Windowed(key, Window(start.toLong, end.toLong))
      def some(found: fs2.Stream[IO, (Windowed[String], Option[String])]) = shown(found.map((key, held) => key -> held.getOrElse("none")))(windowed)
      val logic                                                           =
        Processor.withStore(SessionStore.of(Store("kept"), text, text.option, retention = retention.millis)):
          (kept: SessionStore[IO, String, Option[String]]) =>
            Processor.onRecord[IO, String, String, String, String]: record =>
              val result: IO[String] =
                record.value.split(':').toList match
                  case List("put", key, value, start, end)        => kept.put(session(key, start, end), Some(value)).as("put")
                  case List("putNone", key, start, end)           => kept.put(session(key, start, end), None).as("put none")
                  case List("remove", key, start, end)            => kept.remove(session(key, start, end)).as("removed")
                  case List("get", key, start, end)               => kept.fetchSession(key, at(start), at(end)).map(_.flatten.getOrElse("none"))
                  case List("fetch", key)                         => some(kept.fetch(key))
                  case List("reverseFetch", key)                  => some(kept.reverseFetch(key))
                  case List("fetchRange", first, last)            => some(kept.fetchRange(first, last))
                  case List("reverseRange", first, last)          => some(kept.reverseFetchRange(first, last))
                  case List("find", key, end, start)              => some(kept.findSessions(key, at(end), at(start)))
                  case List("reverseFind", key, end, start)       => some(kept.reverseFindSessions(key, at(end), at(start)))
                  case List("findRange", first, last, end, start) => some(kept.findSessionsRange(first, last, at(end), at(start)))
                  case List("reverseFindRange", first, last, end, start) => some(kept.reverseFindSessionsRange(first, last, at(end), at(start)))
                  case List("ending", from, to)                          => some(kept.findSessionsEnding(at(from), at(to)))
                  case other                                             => IO.raiseError(new IllegalArgumentException(s"no such command: $other"))
              result.map(found => List(record.withValue(found)))
      results(logic, script, commits)
        .map(found => assertEquals(found, sessions(retention, script), s"retention $retention, script $script, committing after $commits"))
    }

object StorePropertiesSuite:
  /** The size of the windows in a window store's scripts. */
  val WindowSize: Long = 3000L

  /** Keys whose bytes sort apart from their characters: "é" is two bytes from 0xc3, so after every one-byte key. */
  private val keys = Vector("a", "ab", "abc", "b", "z", "é")

  /** Java's order of keys: by their UTF-8 bytes, unsigned, as `Bytes` compares them. */
  val byBytes: Ordering[String] = Ordering.by[String, List[Int]](_.getBytes("UTF-8").map(_ & 0xff).toList)(using Ordering.Implicits.seqOrdering)

  private def pick[A](random: Random, among: Vector[A]): A = among(random.nextInt(among.size))

  /** Up to 60 commands, and the records after which the task commits. */
  private def scripted(random: Random)(command: Int => String): (List[String], Set[Int]) =
    val many = 1 + random.nextInt(60)
    (List.tabulate(many)(command), (0 until many).filter(_ => random.nextInt(3) == 0).toSet)

  def keyValueScripts(seed: Long, many: Int): List[(List[String], Set[Int])] =
    val random   = Random(seed)
    val prefixes = Vector("a", "ab", "é", "c")
    List.fill(many):
      scripted(random): index =>
        random.nextInt(9) match
          case 0 | 1 => s"put:${pick(random, keys)}:v$index"
          case 2     => s"delete:${pick(random, keys)}"
          case 3     => s"putIfAbsent:${pick(random, keys)}:v$index"
          case 4     => s"get:${pick(random, keys)}"
          case 5     => s"range:${pick(random, keys)}:${pick(random, keys)}"
          case 6     => s"reverseRange:${pick(random, keys)}:${pick(random, keys)}"
          case 7     => if random.nextBoolean() then "all" else "reverseAll"
          case _     => s"prefix:${pick(random, prefixes)}"

  /** Java's in-memory key-value store: keys in byte order, a range from a key after its end finding nothing. */
  def keyValue(script: List[String]): List[String] =
    def listed(entries: Iterable[(String, String)]) = entries.map((key, value) => s"$key=$value").mkString(",")
    script.foldLeft((scala.collection.immutable.TreeMap.empty[String, String](using byBytes), Vector.empty[String])):
      case ((held, done), command) => command.split(':').toList match
          case List("put", key, value)         => (held.updated(key, value), done :+ "put")
          case List("delete", key)             => (held - key, done :+ s"deleted ${held.getOrElse(key, "none")}")
          case List("putIfAbsent", key, value) =>
            (if held.contains(key) then held else held.updated(key, value), done :+ s"absent ${held.getOrElse(key, "none")}")
          case List("get", key)        => (held, done :+ held.getOrElse(key, "none"))
          case List("range", from, to) =>
            (held, done :+ listed(if byBytes.gt(from, to) then Nil else held.range(from, to) ++ held.get(to).map(to -> _)))
          case List("reverseRange", from, to) =>
            (held, done :+ listed(if byBytes.gt(from, to) then Nil else (held.range(from, to) ++ held.get(to).map(to -> _)).toList.reverse))
          case List("all")            => (held, done :+ listed(held))
          case List("reverseAll")     => (held, done :+ listed(held.toList.reverse))
          case List("prefix", prefix) => (held, done :+ listed(held.filter((key, _) => key.getBytes("UTF-8").startsWith(prefix.getBytes("UTF-8")))))
          case _                      => (held, done)
    ._2.toList

  /** Window store scripts: a retention of one, two or three window sizes, and window starts on the half second moving on through the script. */
  def windowScripts(seed: Long, many: Int): List[(Long, List[String], Set[Int])] =
    val random = Random(seed)
    List.fill(many):
      val retention         = WindowSize * (1 + random.nextInt(3))
      val (script, commits) =
        scripted(random): index =>
          def time = 500L * math.max(0, index / 2 + random.nextInt(12) - 8)
          def key  = pick(random, keys.take(5) :+ "é")
          val from = time
          random.nextInt(12) match
            case 0 | 1 | 2 => s"put:$key:v$index:$time"
            case 3         => s"delete:$key:$time"
            case 4         => s"get:$key:$time"
            case 5         => s"fetch:$key:$from:${from + 500L * random.nextInt(8)}"
            case 6         => s"reverseFetch:$key:$from:${from + 500L * random.nextInt(8)}"
            case 7         => s"range:$key:${pick(random, keys)}:$from:${from + 500L * random.nextInt(8)}"
            case 8         => s"reverse:$key:${pick(random, keys)}:$from:${from + 500L * random.nextInt(8)}"
            case 9         => s"fetchAll:$from:${from + 500L * (random.nextInt(10) - 1)}"
            case 10        => s"reverseFetchAll:$from:${from + 500L * (random.nextInt(10) - 1)}"
            case _         => if random.nextBoolean() then "all" else "reverseAll"
      (retention, script, commits)

  /** Java's in-memory window store (`InMemoryWindowStore`): its clock is the latest start written, a delete included; a window whose start is a whole
    * retention or more behind the clock is gone, and a write to one keeps nothing. Reads go by start and then key, both ways, a key range from a key
    * after its end finding nothing, and give each window its start and the store's size.
    */
  def windows(retention: Long, script: List[String]): List[String] =
    given Ordering[String] = byBytes
    type Held = Map[(String, Long), String]
    def live(held: Held, clock: Long)                     = held.filter((window, _) => window._2 > clock - retention)
    def listed(found: Iterable[((String, Long), String)]) =
      found.map { case ((key, start), value) => s"$key@$start-${start + WindowSize}=$value" }.mkString(",")
    def single(found: Iterable[((String, Long), String)]) = found.map { case ((_, start), value) => s"$start=$value" }.mkString(",")
    def ordered(held: Held)                               = held.toList.sortBy { case ((key, start), _) => (start, key) }
    def write(held: Held, clock: Long, key: String, start: Long, value: Option[String]) =
      val ticked = math.max(clock, start)
      val kept   = if start <= ticked - retention then held else value.fold(held - ((key, start)))(held.updated((key, start), _))
      (live(kept, ticked), ticked)
    script.foldLeft((Map.empty: Held, Long.MinValue, Vector.empty[String])):
      case ((held, clock, done), command) => command.split(':').toList match
          case List("put", key, value, start) =>
            val (kept, ticked) = write(held, clock, key, start.toLong, Some(value))
            (kept, ticked, done :+ "put")
          case List("delete", key, start) =>
            val (kept, ticked) = write(held, clock, key, start.toLong, None)
            (kept, ticked, done :+ "deleted")
          case List("get", key, start) => (held, clock, done :+ held.getOrElse((key, start.toLong), "none"))
          case List(read, key, from, to) if read == "fetch" || read == "reverseFetch" =>
            val found = ordered(held).filter { case ((k, start), _) => k == key && start >= from.toLong && start <= to.toLong }
            (held, clock, done :+ single(if read == "fetch" then found else found.reverse))
          case List(read, first, last, from, to) if read == "range" || read == "reverse" =>
            val found =
              if byBytes.gt(first, last) then Nil
              else
                ordered(held).filter { case ((k, start), _) =>
                  byBytes.gteq(k, first) && byBytes.lteq(k, last) && start >= from.toLong && start <= to.toLong
                }
            (held, clock, done :+ listed(if read == "range" then found else found.reverse))
          case List(read, from, to) if read == "fetchAll" || read == "reverseFetchAll" =>
            val found = ordered(held).filter { case ((_, start), _) => start >= from.toLong && start <= to.toLong }
            (held, clock, done :+ listed(if read == "fetchAll" then found else found.reverse))
          case List("all")        => (held, clock, done :+ listed(ordered(held)))
          case List("reverseAll") => (held, clock, done :+ listed(ordered(held).reverse))
          case _                  => (held, clock, done)
    ._3.toList

  /** Session store scripts: a retention of 1, 2 or 5 s, and sessions of up to 2 s ending on the half second, moving on through the script. */
  def sessionScripts(seed: Long, many: Int): List[(Long, List[String], Set[Int])] =
    val random = Random(seed)
    List.fill(many):
      val retention         = List(1000L, 2000L, 5000L)(random.nextInt(3))
      val (script, commits) =
        scripted(random): index =>
          val end = 500L * math.max(0, index / 2 + random.nextInt(10) - 6)
          def key = pick(random, keys)
          // Key ranges only the right way round: Java's session store throws for one from a key after its end (its map's subMap), where this one
          // finds nothing.
          def keyRange =
            val (one, other) = (pick(random, keys), pick(random, keys))
            if byBytes.lteq(one, other) then s"$one:$other" else s"$other:$one"
          def times = s"${math.max(0L, end - 500L * random.nextInt(5))}:$end"
          random.nextInt(13) match
            case 0 | 1 | 2 => s"put:$key:v$index:$times"
            case 3         => s"putNone:$key:$times"
            case 4         => s"remove:$key:$times"
            case 5         => s"get:$key:$times"
            case 6         => if random.nextBoolean() then s"fetch:$key" else s"reverseFetch:$key"
            case 7         => if random.nextBoolean() then s"fetchRange:$keyRange" else s"reverseRange:$keyRange"
            case 8         => s"find:$key:$end:$end"
            case 9         => s"reverseFind:$key:$end:${end + 500L * random.nextInt(4)}"
            case 10        => s"findRange:$keyRange:$end:${end + 500L * random.nextInt(4)}"
            case 11        => s"reverseFindRange:$keyRange:$end:${end + 500L * random.nextInt(4)}"
            // Never the wrong way round: Java's store throws for an end before the start (its map's subMap), where this one finds nothing.
            case _ => s"ending:$end:${end + 500L * random.nextInt(6)}"
      (retention, script, commits)

  /** Java's in-memory session store (`InMemorySessionStore`): its clock is the latest end written by a put, one of no value included, but not by a
    * remove; a session ending a whole retention or more behind the clock is gone, and a write to one does nothing. Reads go by end, then key, then
    * the latest start first, and the other way round all through when reversed; a find takes sessions ending no sooner than its earliest end and
    * starting no later than its latest start, both included, and a key range from a key after its end finds nothing.
    */
  def sessions(retention: Long, script: List[String]): List[String] =
    given Ordering[String] = byBytes
    type Held = Map[(String, Long, Long), String]
    def live(held: Held, clock: Long)                           = held.filter((session, _) => session._3 > clock - retention)
    def ordered(held: Held)                                     = held.toList.sortBy { case ((key, start, end), _) => (end, key, -start) }
    def listed(found: Iterable[((String, Long, Long), String)]) =
      found.map { case ((key, start, end), value) => s"$key@$start-$end=$value" }.mkString(",")
    def keyed(first: String, last: String)(key: String) = byBytes.lteq(first, last) && byBytes.gteq(key, first) && byBytes.lteq(key, last)
    def read(held: Held, forward: Boolean)(take: ((String, Long, Long)) => Boolean) =
      val found = ordered(held).filter((session, _) => take(session))
      listed(if forward then found else found.reverse)
    script.foldLeft((Map.empty: Held, Long.MinValue, Vector.empty[String])):
      case ((held, clock, done), command) => command.split(':').toList match
          case List(write, key, value, start, end) if write == "put" =>
            val ticked = math.max(clock, end.toLong)
            val kept   = if end.toLong <= ticked - retention then held else held.updated((key, start.toLong, end.toLong), value)
            (live(kept, ticked), ticked, done :+ "put")
          case List("putNone", key, start, end) =>
            val ticked = math.max(clock, end.toLong)
            val kept   = if end.toLong <= ticked - retention then held else held - ((key, start.toLong, end.toLong))
            (live(kept, ticked), ticked, done :+ "put none")
          case List("remove", key, start, end)   => (held - ((key, start.toLong, end.toLong)), clock, done :+ "removed")
          case List("get", key, start, end)      => (held, clock, done :+ held.getOrElse((key, start.toLong, end.toLong), "none"))
          case List("fetch", key)                => (held, clock, done :+ read(held, true)(_._1 == key))
          case List("reverseFetch", key)         => (held, clock, done :+ read(held, false)(_._1 == key))
          case List("fetchRange", first, last)   => (held, clock, done :+ read(held, true)(session => keyed(first, last)(session._1)))
          case List("reverseRange", first, last) => (held, clock, done :+ read(held, false)(session => keyed(first, last)(session._1)))
          case List(find, key, end, start) if find == "find" || find == "reverseFind" =>
            (held, clock, done :+ read(held, find == "find")((k, s, e) => k == key && e >= end.toLong && s <= start.toLong))
          case List(find, first, last, end, start) if find == "findRange" || find == "reverseFindRange" =>
            (held, clock, done :+ read(held, find == "findRange")((k, s, e) => keyed(first, last)(k) && e >= end.toLong && s <= start.toLong))
          case List("ending", from, to) => (held, clock, done :+ read(held, true)((_, _, e) => e >= from.toLong && e <= to.toLong))
          case _                        => (held, clock, done)
    ._3.toList
