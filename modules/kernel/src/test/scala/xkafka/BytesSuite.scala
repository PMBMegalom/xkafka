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

import fs2.Chunk
import munit.ScalaCheckSuite
import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.Prop.forAll

final class BytesSuite extends ScalaCheckSuite:
  private def read(chunk: Chunk[Byte]): Vector[Byte] = Bytes.read(chunk)((bytes, offset, length) => bytes.slice(offset, offset + length).toVector)

  test("a chunk built from an array is read in that array, and one that fills it is that array"):
    val bytes = Array[Byte](1, 2, 3, 4)
    assert(Bytes.read(Chunk.array(bytes))((held, _, _) => held eq bytes))
    assert(Bytes.read(Chunk.array(bytes, 1, 2))((held, offset, length) => (held eq bytes) && offset == 1 && length == 2))
    assert(Bytes.array(Chunk.array(bytes)) eq bytes)
    assertEquals(Bytes.array(Chunk.array(bytes, 1, 2)).toVector, Vector[Byte](2, 3))

  test("a chunk holding its bytes boxed in an array of objects is read as its bytes"):
    // fs2's map writes its results into an array of objects.
    val boxed = Chunk.array(Array[Byte](4, 5, 6)).map(byte => (byte + 1).toByte)
    assertEquals(read(boxed), Vector[Byte](5, 6, 7))
    assertEquals(Bytes.array(boxed).toVector, Vector[Byte](5, 6, 7))

  // Chunks as the record path makes them: from arrays, sliced, joined, single bytes, empty, and boxed.
  private val chunks: Gen[Chunk[Byte]] =
    val leaf =
      Gen.oneOf(
        Arbitrary.arbitrary[Array[Byte]].map(Chunk.array(_)),
        Arbitrary.arbitrary[Vector[Byte]].map(Chunk.from(_)),
        Arbitrary.arbitrary[Array[Byte]].map(Chunk.array(_).map(identity)),
        Arbitrary.arbitrary[Byte].map(Chunk.singleton(_)),
        Gen.const(Chunk.empty[Byte])
      )
    for
      parts <- Gen.listOf(leaf)
      drop  <- Gen.choose(0, 3)
      take  <- Gen.choose(0, 64)
    yield parts.foldLeft(Chunk.empty[Byte])(_ ++ _).drop(drop).take(take)

  property("any chunk is read, and copied into an array of its own, as the bytes it holds"):
    forAll(chunks)(chunk => read(chunk) == chunk.toVector && Bytes.array(chunk).toVector == chunk.toVector)
