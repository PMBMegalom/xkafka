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

import cats.Show
import cats.arrow.FunctionK
import cats.effect.{IO, Ref}
import cats.effect.std.Console
import cats.syntax.all.*
import fs2.Chunk
import munit.CatsEffectSuite
import xkafka.internal.streams.{Task, TaskInput, TaskOutput, TaskState}

/** What the steps given whole records read and write, through a task. */
final class RecordStepsSuite extends CatsEffectSuite:
  private val text = Serde.utf8[IO]
  private val in   = Topic.from("in").orFail
  private val out  = Topic.from("out").orFail

  private def read = KStream(Named("read"), in, text, text)

  private val traced = Headers.empty.append("trace", "t1")

  private def input(key: String, value: String, at: Long = 1000L, headers: Headers = traced): TaskInput =
    TaskInput(Some(Chunk.array(key.getBytes)), Some(Chunk.array(value.getBytes)), at, headers, "in", 3, 7L)

  /** What the output topic gets for each of `inputs`: key, value, time, and the trace header. */
  private def written(pipeline: Pipeline[IO], inputs: TaskInput*): IO[Vector[(String, String, Long, Option[String])]] =
    Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
      inputs.toList.foldLeft(IO.pure((TaskState.empty, Vector.empty[TaskOutput]))): (done, next) =>
        done.flatMap((state, so) => task.process(state, next, 0L).map(after => (after._1, so ++ after._2)))
      .map(
        _._2.filter(_.topic == out).map: output =>
          (
            output.key.fold("")(k => String(k.toArray)),
            output.value.fold("")(v => String(v.toArray)),
            output.timestamp,
            output.headers.get[String]("trace").flatMap(_.toOption)
          )
      )

  private def to(stream: KStream.Of[IO, String, String, KeyState.AsRead]) = stream.to(Named("write"), out, text, text)

  /** `serde` serializing through an effect of its own, which a task cannot write a record in one step with. */
  private def effectful[A](serde: Serde[IO, A]) = Serde(Serializer.instance[IO, A](serde.serializer.serialize), serde.deserializer)

  test("a task writes the same records to the same repartition, changelog and output topics whether its serializers have an effect or not"):
    def counting(keys: Serde[IO, String], counts: Serde[IO, Long]) =
      read.selectKey(Named("k"))((key, _) => key).groupByKey(Repartition("r"), keys, keys).count(Named("c"), Store("counts")).toStream(Named("t"))
        .to(Named("write"), out, keys, counts)
    def outputs(pipeline: Pipeline[IO], subtopology: Int, inputs: List[TaskInput]) =
      Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies(subtopology), 0).flatMap: task =>
        inputs.foldLeft(IO.pure((TaskState.empty, Vector.empty[TaskOutput]))): (done, next) =>
          done.flatMap((state, so) => task.process(state, next, 0L).map(after => (after._1, so ++ after._2)))
        .map(_._2.map(o =>
          (o.topic.value, o.partition, o.key.map(_.toList), o.value.map(_.toList), o.timestamp, o.headers, o.partitionBy.map(_.toList))
        ))
    def both(keys: Serde[IO, String], counts: Serde[IO, Long]) =
      val reads = List(input("a", "x"), input("b", "y"), input("a", "z"))
      for
        repartitioned <- outputs(counting(keys, counts), 0, reads)
        counted       <- outputs(counting(keys, counts), 1, reads.map(_.copy(topic = "app-r-repartition")))
      yield (repartitioned, counted)
    for
      pure   <- both(text, Serde.long[IO])
      effect <- both(effectful(text), effectful(Serde.long[IO]))
    yield
      assertEquals(effect, pure)
      assertEquals(pure._1.map(_._1).distinct, Vector("app-r-repartition"))
      assertEquals(pure._2.map(_._1).distinct.sorted, Vector("app-counts-changelog", "out"))
      val counts = pure._2.filter(_._1 == "out").map(_._4.map(bytes => java.nio.ByteBuffer.wrap(bytes.toArray).getLong))
      assertEquals(counts, Vector(Some(1L), Some(1L), Some(2L)))

  test(
    "a task reads the same records and fails the same ones, the key's failure first, naming the topic read, whether its deserializers have an effect or not"
  ):
    val numbers = Serde.long[IO]
    // A function mapped over a deserializer that throws, for a negative key.
    val checked = Serde(numbers.serializer, numbers.deserializer.map(n => if n < 0 then throw new IllegalStateException(s"negative $n") else n))
    def effectfulRead[A](serde: Serde[IO, A]) = Serde(serde.serializer, Deserializer.instance[IO, A](serde.deserializer.deserialize))
    def counting(keys: Serde[IO, Long], values: Serde[IO, Long]) =
      KStream(Named("read"), in, keys, values).selectKey(Named("k"))((key, _) => key).groupByKey(Repartition("r"), keys, values)
        .count(Named("c"), Store("counts")).toStream(Named("t")).to(Named("write"), out, keys, numbers)
    def long(n: Long)                                               = Chunk.array(java.nio.ByteBuffer.allocate(8).putLong(n).array)
    def bytes(size: Int)                                            = Chunk.array(Array.fill(size)(1.toByte))
    def record(key: Chunk[Byte], value: Chunk[Byte], topic: String) = TaskInput(Some(key), Some(value), 1000L, traced, topic, 3, 7L)
    def reads(topic: String)                                        =
      List(
        record(long(1), long(2), topic),
        record(bytes(3), long(2), topic),
        record(long(1), bytes(5), topic),
        record(bytes(3), bytes(5), topic),
        record(long(-4), long(2), topic)
      )
    // What each record makes from a fresh task, or the message it fails with; processing a record never throws itself.
    def outcomes(keys: Serde[IO, Long], values: Serde[IO, Long], subtopology: Int, topic: String) =
      Task.inMemory[IO]("app", Topology.of(counting(keys, values)).orFail.subtopologies(subtopology), 0).flatMap: task =>
        reads(topic).traverse: input =>
          IO(task.process(TaskState.empty, input, 0L)).flatMap(_.attempt)
            .map(_.bimap(_.getMessage, _._2.map(o => (o.topic.value, o.key.map(_.toList), o.value.map(_.toList)))))
    List(0 -> "in", 1 -> "app-r-repartition").traverse_ { (subtopology, topic) =>
      for
        pure   <- outcomes(checked, numbers, subtopology, topic)
        keys   <- outcomes(effectfulRead(checked), numbers, subtopology, topic)
        values <- outcomes(checked, effectfulRead(numbers), subtopology, topic)
      yield
        assertEquals(keys, pure, topic)
        assertEquals(values, pure, topic)
        assert(pure.head.isRight, s"$topic: ${pure.head}")
        assertEquals(
          pure.tail.map(_.left.toOption),
          List(
            Some(s"a long is 8 bytes, but a record of topic '$topic' held 3"),
            Some(s"a long is 8 bytes, but a record of topic '$topic' held 5"),
            Some(s"a long is 8 bytes, but a record of topic '$topic' held 3"),
            Some("negative -4")
          )
        )
    }

  test(
    "an aggregation skips a record whose key its serializer writes as none, as Java skips a null key, whether the serializer has an effect or not"
  ):
    def counting(keys: Serde[IO, Option[String]]): Pipeline[IO] =
      KStream(Named("read"), in, keys, text).groupByKey(keys, text).count(Named("c"), Store("counts")).toStream(Named("t"))
        .to(Named("write"), out, keys, Serde.long[IO])
    val keyless = TaskInput(None, Some(Chunk.array("y".getBytes)), 1000L, traced, "in", 3, 8L)
    for
      pure   <- written(counting(text.option), input("a", "x"), keyless, input("a", "z"))
      effect <- written(counting(effectful(text.option)), input("a", "x"), keyless, input("a", "z"))
    yield
      assertEquals(pure.map(_._1), Vector("a", "a"))
      assertEquals(effect, pure)

  test(
    "a windowed aggregation writes the same windows and changelog whether its serdes have an effect or not, and skips a record whose key is written as none"
  ):
    def counting(keys: Serde[IO, Option[String]], counts: Serde[IO, Long]): Pipeline[IO] =
      KStream(Named("read"), in, keys, text).groupByKey(keys, text).windowedBy(TimeWindows.hopping(2.seconds, 1.second, grace = 1.second))
        .aggregate(Named("c"), Store("counts"), counts)(0L)((_, _, count) => count + 1).toStream(Named("t"))
        .to(Named("write"), out, Windowed.timeSerde(keys, 2.seconds), counts)
    val keyless = TaskInput(None, Some(Chunk.array("y".getBytes)), 1500L, traced, "in", 3, 8L)
    val reads = List(input("a", "x", 1000L), keyless, input("a", "x", 2500L), input("b", "x", 1200L), input("a", "x", 9000L), input("a", "x", 1000L))
    def outputs(pipeline: Pipeline[IO]) =
      Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
        reads.foldLeft(IO.pure((TaskState.empty, Vector.empty[TaskOutput]))): (done, next) =>
          done.flatMap((state, so) => task.process(state, next, 0L).map(after => (after._1, so ++ after._2)))
        .map(_._2.map(o => (o.topic.value, o.partition, o.key.map(_.toList), o.value.map(_.toList), o.timestamp, o.headers)))
    for
      pure   <- outputs(counting(text.option, Serde.long[IO]))
      keys   <- outputs(counting(effectful(text.option), Serde.long[IO]))
      counts <- outputs(counting(text.option, effectful(Serde.long[IO])))
    yield
      assertEquals(keys, pure)
      assertEquals(counts, pure)
      val counted = pure.filter(_._1 == "out").map(o => (o._5, o._4.map(bytes => java.nio.ByteBuffer.wrap(bytes.toArray).getLong)))
      assertEquals(
        counted,
        Vector(
          (1000L, Some(1L)),
          (1000L, Some(1L)),
          (2500L, Some(2L)),
          (2500L, Some(1L)),
          (1200L, Some(1L)),
          (1200L, Some(1L)),
          (9000L, Some(1L)),
          (9000L, Some(1L))
        )
      )
      assertEquals(pure.map(_._1).distinct.sorted, Vector("app-counts-changelog", "out"))

  test("a filter or map that throws fails processing the record, which does not throw itself"):
    def throwing(name: String): Pipeline[IO] =
      val failing = (_: Any) => throw new IllegalStateException(name)
      to(
        name match
          case "filter" => read.filter(Named("f"))((_, value) => failing(value))
          case _        => read.mapValues(Named("m"))(value => failing(value))
      )
    List("filter", "map").traverse_ { name =>
      Task.inMemory[IO]("app", Topology.of(throwing(name)).orFail.subtopologies.head, 0).flatMap: task =>
        IO(task.process(TaskState.empty, input("a", "x"), 0L)).attempt.flatMap: made =>
          assert(made.isRight, s"$name: $made")
          made.toOption.get.attempt.map(processed => assertEquals(processed.void.left.map(_.getMessage), Left(name)))
    }

  test("an aggregator that throws on a key the task wrote fails processing the record, which does not throw itself, windowed or not"):
    val failing   = (kept: String, next: String) => if next == "bad" then throw new IllegalStateException(s"bad after $kept") else kept + next
    val grouped   = read.groupByKey(text, text)
    val windows   = TimeWindows.tumbling(10.seconds, grace = 0.seconds)
    val plain     = grouped.reduce(Named("r"), Store("kept"))(failing).toStream(Named("t")).to(Named("write"), out, text, text)
    val inWindows =
      grouped.windowedBy(windows).reduce(Named("r"), Store("kept"))(failing).toStream(Named("t"))
        .to(Named("write"), out, Windowed.timeSerde(text, 10.seconds), text)
    List("plain" -> plain, "windowed" -> inWindows).traverse_ { (name, pipeline) =>
      Task.inMemory[IO]("app", Topology.of(pipeline).orFail.subtopologies.head, 0).flatMap: task =>
        task.process(TaskState.empty, input("a", "x"), 0L).flatMap: (wrote, _) =>
          IO(task.process(wrote, input("a", "bad"), 0L)).attempt.flatMap: made =>
            assert(made.isRight, s"$name: $made")
            made.toOption.get.attempt.map(processed => assertEquals(processed.void.left.map(_.getMessage), Left("bad after x"), name))
    }

  test("filterRecord decides by the record's headers, time and origin, and leaves what it keeps as it is"):
    val byHeader = to(read.filterRecord(Named("f"))(_.headers.get[String]("trace").contains(Right("t1"))))
    val byTime   = to(read.filterRecord(Named("f"))(_.timestamp.epochMillis >= 2000L))
    val byOrigin = to(read.filterRecord(Named("f"))(_.origin.map(o => (o.topic, o.partition.value, o.offset.value)).contains((in, 3, 7L))))
    val others   = input("b", "y", 2000L, Headers.empty)
    for
      header <- written(byHeader, input("a", "x"), others)
      time   <- written(byTime, input("a", "x"), others)
      origin <- written(byOrigin, input("a", "x"))
    yield
      assertEquals(header, Vector(("a", "x", 1000L, Some("t1"))))
      assertEquals(time, Vector(("b", "y", 2000L, None)))
      assertEquals(origin, Vector(("a", "x", 1000L, Some("t1"))))

  test("mapRecordValue changes the value, time and headers, under the same key, and keeps what it does not change"):
    val changed =
      read.mapRecordValue(Named("m")): record =>
        record.withValue(record.value + record.headers.get[String]("trace").fold("")(_.fold(_ => "", identity)))
          .withTimestamp(Timestamp.fromEpochMillis(record.timestamp.epochMillis + 1)).withHeaders(record.headers.set("trace", "t2"))
    val valueOnly = read.mapRecordValue(Named("m"))(record => record.withValue(record.value * 2))
    for
      both <- written(to(changed), input("a", "x"))
      kept <- written(to(valueOnly), input("a", "x"))
    yield
      assertEquals(both, Vector(("a", "xt1", 1001L, Some("t2"))))
      assertEquals(kept, Vector(("a", "xx", 1000L, Some("t1"))))

  test("mapRecord can change the key, and flatMapRecord gives any number of records in order, each with its own key, time and headers"):
    val mapped = read.mapRecord(Named("m"))(record => record.withKey(record.value).withValue(record.key))
    val many   =
      read.flatMapRecord(Named("m")): record =>
        if record.value == "none" then Nil
        else
          List(
            record.withKey("k1"),
            record.withKey("k2").withTimestamp(Timestamp.fromEpochMillis(5L)),
            record.withKey("k3").withHeaders(Headers.empty)
          )
    for
      one     <- written(mapped.to(Named("write"), out, text, text), input("a", "x"))
      several <- written(many.to(Named("write"), out, text, text), input("a", "x"), input("a", "none"))
    yield
      assertEquals(one, Vector(("x", "a", 1000L, Some("t1"))))
      assertEquals(several, Vector(("k1", "x", 1000L, Some("t1")), ("k2", "x", 5L, Some("t1")), ("k3", "x", 1000L, None)))

  test("flatMapRecordValue gives any number of records in order, under the same key"):
    val many =
      read.flatMapRecordValue(Named("m")): record =>
        record.value.toList.map(letter => record.withValue(letter.toString).withHeaders(record.headers.set("trace", s"t$letter")))
    written(to(many), input("a", "xy"), input("b", "")).map: results =>
      assertEquals(results, Vector(("a", "x", 1000L, Some("tx")), ("a", "y", 1000L, Some("ty"))))

  test("peekRecord runs its effect once for each whole record, and leaves it as it is"):
    Ref.of[IO, List[(String, Long, Option[String])]](Nil).flatMap: seen =>
      val peeking =
        read.peekRecord(Named("p")): record =>
          seen.update((record.key, record.timestamp.epochMillis, record.headers.get[String]("trace").flatMap(_.toOption)) :: _)
      written(to(peeking), input("a", "x"), input("b", "y", 2000L)).flatMap: results =>
        seen.get.map: peeked =>
          assertEquals(results, Vector(("a", "x", 1000L, Some("t1")), ("b", "y", 2000L, Some("t1"))))
          assertEquals(peeked.reverse, List(("a", 1000L, Some("t1")), ("b", 2000L, Some("t1"))))

  test("the steps that run an effect give what its result says"):
    val filtered = read.evalFilterRecord(Named("e"))(record => IO.pure(record.timestamp.epochMillis < 2000L))
    val values   = read.evalMapRecordValue(Named("e"))(record => IO.pure(record.withValue(record.value.toUpperCase).withHeaders(Headers.empty)))
    val records  = read.evalMapRecord(Named("e"))(record => IO.pure(record.withKey(record.value).withValue(record.timestamp.epochMillis.toString)))
    for
      kept    <- written(to(filtered), input("a", "x"), input("b", "y", 2000L))
      changed <- written(to(values), input("a", "x"))
      rekeyed <- written(records.to(Named("write"), out, text, text), input("a", "x"))
    yield
      assertEquals(kept, Vector(("a", "x", 1000L, Some("t1"))))
      assertEquals(changed, Vector(("a", "X", 1000L, None)))
      assertEquals(rekeyed, Vector(("x", "1000", 1000L, Some("t1"))))

  test("a failing effect fails the record"):
    val failure                                                         = new RuntimeException("no")
    def failed(stream: KStream.Of[IO, String, String, KeyState.AsRead]) =
      written(to(stream), input("a", "x")).attempt.map(assertEquals(_, Left(failure)))
    failed(read.peekRecord(Named("e"))(_ => IO.raiseError(failure))) *> failed(read.evalFilterRecord(Named("e"))(_ => IO.raiseError(failure))) *>
      failed(read.evalMapRecordValue(Named("e"))(_ => IO.raiseError(failure))) *> written(
        read.evalMapRecord(Named("e"))(_ => IO.raiseError[Record[String, String]](failure)).to(Named("write"), out, text, text),
        input("a", "x")
      ).attempt.map(assertEquals(_, Left(failure)))

  test("imapK runs every step in the other effect"):
    val id    = FunctionK.id[IO]
    val steps =
      read.filterRecord(Named("a"))(_.value != "no").peekRecord(Named("b"))(_ => IO.unit).evalFilterRecord(Named("c"))(_ => IO.pure(true))
        .evalMapRecordValue(Named("d"))(record => IO.pure(record.withValue(record.value + "d")))
        .mapRecordValue(Named("e"))(record => record.withValue(record.value + "e"))
        .flatMapRecordValue(Named("f"))(record => List(record.withValue(record.value + "f")))
        .evalMapRecord(Named("g"))(record => IO.pure(record.withKey(record.key + "g")))
        .mapRecord(Named("h"))(record => record.withKey(record.key + "h")).flatMapRecord(Named("i"))(record => List(record.withKey(record.key + "i")))
        .to(Named("write"), out, text, text)
    written(steps.imapK(id)(id), input("a", "x"), input("a", "no")).map: results =>
      assertEquals(results, Vector(("aghi", "xdef", 1000L, Some("t1"))))

  test("grouping needs a repartition topic after a step that can change the key, and none after one that cannot"):
    val kept     = read.mapRecordValue(Named("a"))(identity).flatMapRecordValue(Named("b"))(List(_)).filterRecord(Named("c"))(_ => true)
    val effects  = kept.peekRecord(Named("d"))(_ => IO.unit).evalFilterRecord(Named("e"))(_ => IO.pure(true)).evalMapRecordValue(Named("f"))(IO.pure)
    val mapped   = read.mapRecord(Named("a"))(identity)
    val flat     = read.flatMapRecord(Named("a"))(List(_))
    val effected = read.evalMapRecord(Named("a"))(IO.pure)
    val _        = (effects.groupByKey(text, text), mapped, flat, effected)
    assertEquals(compileErrors("effects.groupByKey(text, text)"), "")
    assertEquals(compileErrors("""mapped.groupByKey(Repartition("r"), text, text)"""), "")
    assert(compileErrors("mapped.groupByKey(text, text)").nonEmpty)
    assert(compileErrors("flat.groupByKey(text, text)").nonEmpty)
    assert(compileErrors("effected.groupByKey(text, text)").nonEmpty)

  test("a step that can change the record's key is followed by the repartition it needs, which is not refused as unused"):
    def grouped(stream: KStream.Of[IO, String, String, KeyState.Changed]) =
      Topology.of(
        stream.groupByKey(Repartition("r"), text, text).count(Named("c"), Store("s")).toStream(Named("t")).to(Named("w"), out, text, Serde.long[IO])
      )
    List(
      read.mapRecord(Named("a"))(record => record.withKey(record.value)),
      read.flatMapRecord(Named("a"))(record => List(record.withKey(record.value))),
      read.evalMapRecord(Named("a"))(record => IO.pure(record.withKey(record.value)))
    ).foreach(stream => assertEquals(grouped(stream).map(_ => ()).left.map(_.toList), Right(())))

  test("a stream printed in a split branch is labelled by the branch, as Java names the branch's stream"):
    IO.ref(Vector.empty[String]).flatMap: lines =>
      given Console[IO] =
        new Console[IO]:
          def readLineWithCharset(charset: java.nio.charset.Charset): IO[String] = IO.raiseError(new UnsupportedOperationException("no input"))
          def print[A](a: A)(using S: Show[A]): IO[Unit]                         = IO.unit
          def println[A](a: A)(using S: Show[A]): IO[Unit]                       = lines.update(_ :+ S.show(a))
          def error[A](a: A)(using S: Show[A]): IO[Unit]                         = IO.unit
          def errorln[A](a: A)(using S: Show[A]): IO[Unit]                       = IO.unit
      val split = read.split(Named("s-")).branch(Named("a"))((_, _) => true)(_.print(Named("p"))).noDefaultBranch
      written(split, input("k", "v")) *> lines.get.map(printed => assertEquals(printed, Vector("[s-a]: k, v")))

  test("a record given to the step that keeps the key has no way to change it"):
    assertEquals(compileErrors("""read.mapRecordValue(Named("m"))(record => record.withValue("other"))"""), "")
    assert(compileErrors("""read.mapRecordValue(Named("m"))(record => record.withKey("other"))""").nonEmpty)
