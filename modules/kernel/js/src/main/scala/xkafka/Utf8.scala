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

import scala.annotation.tailrec
import scala.scalajs.js
import scala.scalajs.js.typedarray.{byteArray2Int8Array, Int8Array}

/** Text from UTF-8 bytes, each malformed run of bytes read as U+FFFD as Java reads it, decoded by the JavaScript engine itself. Scala.js decodes
  * through a charset decoder that reads some malformed runs otherwise, and builds the string a character at a time.
  */
private[xkafka] object Utf8:
  // Java keeps a leading byte order mark, which a decoder skips unless told to keep it.
  private val decoder = js.Dynamic.newInstance(js.Dynamic.global.TextDecoder)("utf-8", js.Dynamic.literal(ignoreBOM = true))

  def decode(bytes: Array[Byte], offset: Int, length: Int): String = decoded(byteArray2Int8Array(bytes).subarray(offset, offset + length), 0, "")

  /** The decoder reads the encoding of a surrogate, ED then A0 to BF, as one malformed run per byte, where Java reads it as one run of three bytes,
    * or of two where no continuation byte follows. Ending the text before it ends any sequence it cuts short, as its lead byte would.
    */
  @tailrec
  private def decoded(view: Int8Array, from: Int, before: String): String =
    surrogate(view, from) match
      case -1 => before + text(view.subarray(from, view.length))
      case at =>
        val run = if at + 2 < view.length && (view(at + 2) & 0xc0) == 0x80 then 3 else 2
        decoded(view, at + run, before + text(view.subarray(from, at)) + "\ufffd")

  /** Where the first surrogate's encoding from `from` starts, or -1. */
  @tailrec
  private def surrogate(view: Int8Array, from: Int): Int =
    val at = view.asInstanceOf[js.Dynamic].indexOf(0xed.toByte, from).asInstanceOf[Int]
    if at < 0 || (at + 1 < view.length && (view(at + 1) & 0xe0) == 0xa0) then at else surrogate(view, at + 1)

  private def text(view: Int8Array): String = decoder.decode(view).asInstanceOf[String]
