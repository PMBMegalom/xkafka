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

import munit.FunSuite

/** The partition time in committed offsets' metadata, as fixed strings Java Streams writes and reads, on every platform. */
final class PartitionTimeSuite extends FunSuite:
  test("a partition time is written as base64 of version 2 and the time in eight big-endian bytes, with no processor metadata"):
    assertEquals(PartitionTime.encode(1700000000000L), "AgAAAYvP5WgA")

  test("a partition time written is read back"):
    assertEquals(PartitionTime.decode(PartitionTime.encode(1700000000000L)), Some(1700000000000L))

  test("version 1, which has only the time, is read"):
    assertEquals(PartitionTime.decode("AQAAAAAAAAAq"), Some(42L))

  test("version 2 is read with the processor metadata after the time skipped"):
    assertEquals(PartitionTime.decode("AgAAAAAAAAAqAAAAAQAAAAFhAAAAAAAAAAc="), Some(42L))

  test("metadata that is empty, of an unknown version, not base64, too short, or holding the unknown time gives no time, as Java takes it"):
    assertEquals(List("", "AwAAAAAAAAAq", "not base64!", "AgAA", "Av//////////").map(PartitionTime.decode), List.fill(5)(None))

  test("the processor metadata of a task's partitions merge to the largest value of each name, as Java merges them"):
    val first  = PartitionTime.encode(10L, Map("a" -> 5L, "b" -> 9L))
    val second = PartitionTime.encode(20L, Map("a" -> 7L, "c" -> 1L))
    assertEquals(PartitionTime.merged(List(first, second)), Map("a" -> 7L, "b" -> 9L, "c" -> 1L))
    assertEquals(PartitionTime.merged(List(second, first)), Map("a" -> 7L, "b" -> 9L, "c" -> 1L))

  test("a length past the bytes left, in processor metadata or a held change, reads as nothing, without making room for it"):
    val metadata = java.nio.ByteBuffer.allocate(17).put(2.toByte).putLong(42L).putInt(1).putInt(Int.MaxValue).array
    assertEquals(PartitionTime.processors(java.util.Base64.getEncoder.encodeToString(metadata)), Map.empty)
    val held = java.nio.ByteBuffer.allocate(20).putLong(1L).putLong(2L).putInt(Int.MaxValue).array
    assertEquals(Held.decode(fs2.Chunk.array(held)), None)

  test("a partition time is written with a store's close time as Java writes it, for any time"):
    assertEquals(PartitionTime.encode(0L, Map("counts" -> 25000L)), "AgAAAAAAAAAAAAAAAQAAAAZjb3VudHMAAAAAAABhqA==")
    assertEquals(PartitionTime.encode(42L, Map("counts" -> 25000L)), "AgAAAAAAAAAqAAAAAQAAAAZjb3VudHMAAAAAAABhqA==")
    assertEquals(PartitionTime.encode(Long.MaxValue, Map("counts" -> 25000L)), "An//////////AAAAAQAAAAZjb3VudHMAAAAAAABhqA==")

  test("every store's close time is read from what Java writes, and none from metadata without any, or from what is not base64"):
    assertEquals(PartitionTime.processors("AgAAAAAAAAAqAAAAAgAAAAVzdG9yZQAAAAAAAAAHAAAABW90aGVyAAAAAAAAAAk="), Map("store" -> 7L, "other" -> 9L))
    assertEquals(PartitionTime.decode("AgAAAAAAAAAqAAAAAgAAAAVzdG9yZQAAAAAAAAAHAAAABW90aGVyAAAAAAAAAAk="), Some(42L))
    assertEquals(PartitionTime.processors("AgAAAAAAAAAq"), Map.empty)
    assertEquals(PartitionTime.processors("not base64!"), Map.empty)
