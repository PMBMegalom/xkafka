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

import munit.FunSuite

/** The order a `java.util.HashSet` iterates names in, which sets the order of topics and stores Java describes, on every platform, against what Java
  * gives.
  */
final class JavaHashSetSuite extends FunSuite:
  private def ordered(names: Seq[String]) = JavaHashSet.ordered(names, (_: String).hashCode).toList

  private val topics = (0 until 20).map(n => s"topic-$n")

  test("names are iterated by bucket, in the table of 16 that holds up to 12 and grows to 32 past that"):
    val buckets =
      List(
        "topic-6",
        "topic-7",
        "topic-8",
        "topic-9",
        "topic-0",
        "topic-1",
        "topic-2",
        "topic-3",
        "topic-10",
        "topic-4",
        "topic-11",
        "topic-5",
        "topic-12"
      )
    assertEquals(ordered(topics.take(13)), buckets)
    assertEquals(ordered(topics), buckets ++ (13 until 20).map(n => s"topic-$n"))

  test("a ninth name in one bucket grows the table instead, as Java does to a bucket of a table under 64, which may move the earlier names"):
    assertEquals(
      ordered(List("c3", "c20", "c31", "c42", "c53", "c64", "c75", "c86", "c97")),
      List("c20", "c31", "c42", "c53", "c64", "c75", "c86", "c97", "c3")
    )

  test("a name added twice is iterated once"):
    assertEquals(ordered(List("topic-0", "topic-6", "topic-0")), List("topic-6", "topic-0"))
