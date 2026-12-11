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

import scala.jdk.CollectionConverters.*

import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}

/** The order names are iterated in, against a `java.util.HashSet` filled with them in the same order. */
final class JavaHashSetGoldenSuite extends ScalaCheckSuite:
  // Short names over a few letters share buckets often, and up to 200 of them grow the table several times.
  private val name  = Gen.choose(1, 4).flatMap(Gen.stringOfN(_, Gen.oneOf('a', 'b', 'c', 'd', 'e')))
  private val names = Gen.choose(0, 200).flatMap(Gen.listOfN(_, name))

  private def iterated(added: List[String]) =
    val set = new java.util.HashSet[String]
    added.foreach(set.add)
    set.asScala.toVector

  property("names are iterated as a Java HashSet filled with them in the same order iterates them"):
    Prop.forAll(names)(added => JavaHashSet.ordered(added, (_: String).hashCode) == iterated(added))
