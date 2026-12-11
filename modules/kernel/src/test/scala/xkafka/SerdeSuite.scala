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

import cats.{Contravariant, Functor}
import cats.arrow.FunctionK
import cats.tagless.FunctorK
import fs2.Chunk
import munit.FunSuite

final class SerdeSuite extends FunSuite:
  private type ErrorOr[A]     = Either[String, A]
  private type ThrowableOr[A] = Either[Throwable, A]

  private val topic = Topic.from("events").toOption.get
  private val bytes = Some(Chunk.array(Array[Byte](1, 2, 3)))

  private val optionToErrorOr: FunctionK[Option, ErrorOr] =
    new FunctionK[Option, ErrorOr]:
      override def apply[A](value: Option[A]): ErrorOr[A] = value.toRight("empty")

  test("a windowed key is partitioned by its key alone, through mapK, contramap and option"):
    val windowed = streams.Windowed.timeSerde(Serde.utf8[ThrowableOr], scala.concurrent.duration.Duration(1, "s")).serializer
    val key      = streams.Windowed("k", streams.Window(0L, 1000L))
    val alone    = Some(Right(Some(Chunk.array("k".getBytes))))
    def by[A](serializer: Serializer[ThrowableOr, A], value: A) = serializer.partitionedBy(topic, Headers.empty, value)
    assertEquals(by(windowed, key), alone)
    assertEquals(by(windowed.mapK(FunctionK.id[ThrowableOr]), key), alone)
    assertEquals(by(windowed.contramap[String](streams.Windowed(_, streams.Window(0L, 1000L))), "k"), alone)
    assertEquals(by(windowed.option, Some(key)), alone)
    assertEquals(by(windowed.option, None), None)
    assertEquals(by(Serializer.utf8[ThrowableOr], "k"), None)

  test("this library's serializers write as they serialize, without an effect, through mapK, contramap and option; instance's have one"):
    def same[A](serializer: Serializer[ThrowableOr, A], value: A) =
      assertEquals(
        serializer.pureSerialize.map(write => write(topic, Headers.empty, value)),
        serializer.serialize(topic, Headers.empty, value).toOption
      )
    val utf8 = Serializer.utf8[ThrowableOr]
    same(Serializer.bytes[ThrowableOr], Chunk.array(Array[Byte](1, 2)))
    same(Serializer.const[ThrowableOr, Int](bytes), 1)
    same(utf8, "abc")
    same(Serde.long[ThrowableOr].serializer, 42L)
    same(utf8.mapK(FunctionK.id[ThrowableOr]), "abc")
    same(utf8.contramap[Int](_.toString), 42)
    same(utf8.option, Some("abc"))
    same(utf8.option, None)
    assertEquals(Serializer.instance[ThrowableOr, String]((topic, headers, value) => utf8.serialize(topic, headers, value)).pureSerialize, None)

  test("this library's deserializers read as they deserialize, without an effect, through mapK, map and option, failing alike; instance's have one"):
    def same[A](deserializer: Deserializer[ThrowableOr, A], read: Option[Chunk[Byte]]) =
      assertEquals(
        deserializer.pureDeserialize.map(pure => pure(topic, Headers.empty, read).left.map(_.getMessage)),
        Some(deserializer.deserialize(topic, Headers.empty, read).left.map(_.getMessage))
      )
    val utf8 = Deserializer.utf8[ThrowableOr]
    val long = Serde.long[ThrowableOr].deserializer
    val abc  = Some(Chunk.array("abc".getBytes))
    same(Deserializer.bytes[ThrowableOr], abc)
    same(Deserializer.bytes[ThrowableOr], None)
    same(utf8, abc)
    same(long, Some(Chunk.array(java.nio.ByteBuffer.allocate(8).putLong(42L).array)))
    same(long, abc)
    same(long, None)
    same(utf8.mapK(FunctionK.id[ThrowableOr]), abc)
    same(utf8.map(_.length), abc)
    same(utf8.option, abc)
    same(utf8.option, None)
    assertEquals(Deserializer.instance[ThrowableOr, String]((topic, headers, read) => utf8.deserialize(topic, headers, read)).pureDeserialize, None)

  test("Serializer is contravariant in its input"):
    val serializer = Serializer.instance[Option, Int]((_, _, value) => Some(Some(Chunk.singleton(value.toByte))))
    val strings    = Contravariant[[A] =>> Serializer[Option, A]].contramap(serializer)((value: String) => value.length)

    assertEquals(strings.serialize(topic, Headers.empty, "abc").map(_.map(_.toList)), Some(Some(List[Byte](3))))

  test("Deserializer is covariant in its output"):
    val deserializer = Deserializer.instance[Option, Int]((_, _, value) => value.map(_.size))
    val strings      = Functor[[A] =>> Deserializer[Option, A]].map(deserializer)(_.toString)

    assertEquals(strings.deserialize(topic, Headers.empty, bytes), Some("3"))

  test("Serializer supports natural transformations of its effect"):
    val serializer  = Serializer.instance[Option, String]((_, _, _) => Some(bytes))
    val transformed = FunctorK[[F[_]] =>> Serializer[F, String]].mapK(serializer)(optionToErrorOr)

    assertEquals(transformed.serialize(topic, Headers.empty, "value").map(_.map(_.toList)), Right(Some(List[Byte](1, 2, 3))))

  test("Deserializer supports natural transformations of its effect"):
    val deserializer = Deserializer.instance[Option, Int]((_, _, value) => value.map(_.size))
    val transformed  = FunctorK[[F[_]] =>> Deserializer[F, Int]].mapK(deserializer)(optionToErrorOr)

    assertEquals(transformed.deserialize(topic, Headers.empty, bytes), Right(3))

  test("byte codecs preserve chunks and reject unexpected nulls"):
    val chunk        = Chunk.array(Array[Byte](1, 2, 3))
    val serialized   = Serializer.bytes[Option].serialize(topic, Headers.empty, chunk)
    val deserialized = Deserializer.bytes[ThrowableOr].deserialize(topic, Headers.empty, serialized.flatten)
    val nullResult   = Deserializer.bytes[ThrowableOr].deserialize(topic, Headers.empty, None)

    assertEquals(serialized, Some(Some(chunk)))
    assertEquals(deserialized, Right(chunk))
    nullResult match
      case Left(error: Deserializer.NullValueException) => assertEquals(error.topic, topic)
      case value                                        => fail(s"expected a null-value error, got $value")

  test("UTF-8 codecs round trip Unicode strings"):
    val value        = "héllø 👋"
    val serialized   = Serializer.utf8[Option].serialize(topic, Headers.empty, value)
    val deserialized = Deserializer.utf8[ThrowableOr].deserialize(topic, Headers.empty, serialized.flatten)

    assertEquals(deserialized, Right(value))

  test("option codecs preserve Kafka nulls"):
    val serializer   = Serializer.utf8[Option].option
    val deserializer = Deserializer.utf8[ThrowableOr].option

    assertEquals(serializer.serialize(topic, Headers.empty, None), Some(None))
    assertEquals(deserializer.deserialize(topic, Headers.empty, None), Right(None))
    assertEquals(deserializer.deserialize(topic, Headers.empty, Some(Chunk.array("value".getBytes("UTF-8")))), Right(Some("value")))
