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
package internal.streams

import fs2.Chunk
import munit.FunSuite

/** The hash and the partition it picks on every platform, against values Java's `Utils.murmur2` gives and the partition the Java producer picks. */
final class Murmur2Suite extends FunSuite:
  private val known =
    List(
      ("", 275646681, List(0, 0, 2, 9)),
      ("a", -1563381124, List(0, 1, 5, 4)),
      ("abc", 479470107, List(0, 0, 4, 3)),
      ("key-with-more-bytes", -1635976905, List(0, 2, 6, 11)),
      ("éè", -1525060724, List(0, 0, 4, 0)),
      ("k0", -704538303, List(0, 2, 2, 5)),
      ("k9", -929672844, List(0, 2, 0, 8))
    )

  known.foreach: (key, hash, partitions) =>
    test(s"the hash of \"$key\" is Java's, and so is the partition of 1, 3, 7 and 12 it goes to"):
      val bytes = Chunk.array(key.getBytes("UTF-8"))
      assertEquals(Murmur2.hash(bytes), hash)
      assertEquals(List(1, 3, 7, 12).map(Murmur2.partition(bytes, _)), partitions)
