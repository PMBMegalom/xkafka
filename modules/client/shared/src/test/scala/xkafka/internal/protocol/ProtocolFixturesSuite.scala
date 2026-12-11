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
package internal.protocol

import munit.FunSuite
import scodec.bits.ByteVector
import ProtocolCases.*

/** The group connection's requests and answers against the bytes the Java client writes for them, which [[ProtocolFixtures]] records, on every
  * platform.
  */
final class ProtocolFixturesSuite extends FunSuite:
  test("each request is written as the Java client writes it, in every version this codec writes"):
    written.foreach: written =>
      written.versions.foreach: version =>
        val key = ProtocolCases.key(written.name, version)
        assertEquals(Frame.request(written.request(version), version, CorrelationId, ClientId).toHex, ProtocolFixtures.requests(key), key)

  test("each answer the Java client writes is read as it says, or refused, in every version this codec reads"):
    read.foreach: read =>
      read.versions.foreach: version =>
        val key     = ProtocolCases.key(read.name, version)
        val answer  = ByteVector.fromValidHex(ProtocolFixtures.answers(key))
        val outcome = Frame.response(read.request(version), version, CorrelationId)(answer)
        assertEquals[Option[Any], Option[Any]](outcome.toOption, read.read(version), s"$key: $outcome")

  test("every fixture belongs to a case, so none is left behind when a case goes"):
    assertEquals(ProtocolFixtures.requests.keySet, written.flatMap(w => w.versions.map(ProtocolCases.key(w.name, _))).toSet)
    assertEquals(ProtocolFixtures.answers.keySet, read.flatMap(r => r.versions.map(ProtocolCases.key(r.name, _))).toSet)
