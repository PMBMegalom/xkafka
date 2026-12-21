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

/** Text from UTF-8 bytes as Java's own decoder reads them, each malformed run of bytes read as U+FFFD. */
private[xkafka] object Utf8Decoder:
  def decode(bytes: Array[Byte], offset: Int, length: Int): String =
    val chars = new Array[Char](length)
    val end   = offset + length
    @tailrec
    def from(at: Int, written: Int): Int =
      if at == end then written
      else if bytes(at) >= 0 then
        chars(written) = bytes(at).toChar
        from(at + 1, written + 1)
      else
        sequence(bytes, at, end) match
          case 2 =>
            chars(written) = ((bytes(at) & 0x1f) << 6 | bytes(at + 1) & 0x3f).toChar
            from(at + 2, written + 1)
          case 3 =>
            chars(written) = ((bytes(at) & 0x0f) << 12 | (bytes(at + 1) & 0x3f) << 6 | bytes(at + 2) & 0x3f).toChar
            from(at + 3, written + 1)
          case 4 =>
            val point = (bytes(at) & 0x07) << 18 | (bytes(at + 1) & 0x3f) << 12 | (bytes(at + 2) & 0x3f) << 6 | bytes(at + 3) & 0x3f
            chars(written) = Character.highSurrogate(point)
            chars(written + 1) = Character.lowSurrogate(point)
            from(at + 4, written + 2)
          case malformed =>
            chars(written) = '\ufffd'
            from(at - malformed, written + 1)
    new String(chars, 0, from(offset, 0))

  /** The length of the well-formed sequence at `at`, which does not start with an ASCII byte, or minus the length of the malformed run Java reads
    * there as one U+FFFD.
    */
  private def sequence(bytes: Array[Byte], at: Int, end: Int): Int =
    def byte(index: Int)         = if index < end then bytes(index) & 0xff else -1
    def continuation(index: Int) = (byte(index) & 0xc0) == 0x80
    val lead                     = byte(at)
    if lead < 0xc2 then -1
    else if lead < 0xe0 then if continuation(at + 1) then 2 else -1
    else if lead < 0xf0 then
      val second = byte(at + 1)
      if second < (if lead == 0xe0 then 0xa0 else 0x80) || second > 0xbf then -1
      else if !continuation(at + 2) then -2
      // Java reads an encoded surrogate as one run, where the Unicode Standard suggests one U+FFFD per byte.
      else if lead == 0xed && second >= 0xa0 then -3
      else 3
    else if lead < 0xf5 then
      val second = byte(at + 1)
      if second < (if lead == 0xf0 then 0x90 else 0x80) || second > (if lead == 0xf4 then 0x8f else 0xbf) then -1
      else if !continuation(at + 2) then -2
      else if !continuation(at + 3) then -3
      else 4
    else -1
