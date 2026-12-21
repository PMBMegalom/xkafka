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

  test("UTF-8 deserializers read malformed bytes and a byte order mark as Java does, on every platform"):
    def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray
    // Each malformed run of bytes is read as one U+FFFD, as Java reads it.
    val cases =
      List(
        bytes()                                   -> "",
        bytes(0x61, 0xc3, 0xa9, 0xe2, 0x82, 0xac) -> "a\u00e9\u20ac",
        bytes(0xf0, 0x9d, 0x84, 0x9e)             -> "\ud834\udd1e",
        bytes(0xd0, 0x96, 0xef, 0xbf, 0xbd)       -> "\u0416\ufffd",
        bytes(0xf4, 0x8f, 0xbf, 0xbf)             -> "\udbff\udfff",
        bytes(0xef, 0xbb, 0xbf, 0x61)             -> "\ufeffa",
        bytes(0xff)                               -> "\ufffd",
        bytes(0x80, 0x61)                         -> "\ufffda",
        bytes(0xe2, 0x82)                         -> "\ufffd",
        bytes(0xe2, 0x82, 0x41)                   -> "\ufffdA",
        bytes(0xf0, 0x9f, 0x98)                   -> "\ufffd",
        bytes(0xc0, 0x80)                         -> "\ufffd\ufffd",
        bytes(0xe0, 0x80, 0x80)                   -> "\ufffd\ufffd\ufffd",
        bytes(0xf0, 0x80, 0x80, 0x80)             -> "\ufffd\ufffd\ufffd\ufffd",
        // The Unicode Standard's example of maximal subparts, in its section 3.9.
        bytes(0xc0, 0xaf, 0xe0, 0x80, 0xbf, 0xf0, 0x81, 0x82, 0x41) -> "\ufffd\ufffd\ufffd\ufffd\ufffd\ufffd\ufffd\ufffdA",
        bytes(0xf4, 0x90, 0x80, 0x80)                               -> "\ufffd\ufffd\ufffd\ufffd",
        bytes(0xed)                                                 -> "\ufffd",
        bytes(0xed, 0x9f, 0xbf)                                     -> "\ud7ff",
        // Java reads the encoding of a surrogate, whole or cut short, as one run, where JavaScript's decoder reads one per byte.
        bytes(0xed, 0xa0, 0x80)                   -> "\ufffd",
        bytes(0xed, 0xa0)                         -> "\ufffd",
        bytes(0xed, 0xa0, 0x41)                   -> "\ufffdA",
        bytes(0x61, 0xed, 0xbf, 0xbf, 0x62)       -> "a\ufffdb",
        bytes(0xed, 0xa0, 0x80, 0xed, 0xb0, 0x80) -> "\ufffd\ufffd"
      )
    cases.foreach: (input, expected) =>
      // Within a larger array as well, as a chunk of a record's bytes can be.
      val within = Chunk.array(bytes(0x7a) ++ input ++ bytes(0x7a), 1, input.length)
      assertEquals(Deserializer.utf8[ThrowableOr].deserialize(topic, Headers.empty, Some(Chunk.array(input))), Right(expected), input.toList)
      assertEquals(Deserializer.utf8[ThrowableOr].deserialize(topic, Headers.empty, Some(within)), Right(expected), input.toList)
      assertEquals(Header("k", Some(within)).as[String], Right(expected), input.toList)

  test("the UTF-8 decoder written for Scala Native reads random bytes as each platform's UTF-8 deserializer does, the JVM's being Java's own"):
    val random = new scala.util.Random(20261220L)
    // The bytes that start, continue or end each kind of sequence, and those just outside each range.
    val edges =
      Vector(
        0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xc1, 0xc2, 0xdf, 0xe0, 0xe1, 0xec, 0xed, 0xee, 0xef, 0xf0, 0xf1, 0xf3, 0xf4, 0xf5, 0xff
      )
    (1 to 100000).foreach: _ =>
      val bytes = Array.fill(random.nextInt(16))((if random.nextInt(3) == 0 then random.nextInt(256) else edges(random.nextInt(edges.length))).toByte)
      val offset = random.nextInt(bytes.length + 1)
      val length = random.nextInt(bytes.length - offset + 1)
      assertEquals(Utf8Decoder.decode(bytes, offset, length), Utf8.decode(bytes, offset, length), (bytes.toList, offset, length))

  test("option codecs preserve Kafka nulls"):
    val serializer   = Serializer.utf8[Option].option
    val deserializer = Deserializer.utf8[ThrowableOr].option

    assertEquals(serializer.serialize(topic, Headers.empty, None), Some(None))
    assertEquals(deserializer.deserialize(topic, Headers.empty, None), Right(None))
    assertEquals(deserializer.deserialize(topic, Headers.empty, Some(Chunk.array("value".getBytes("UTF-8")))), Right(Some("value")))
