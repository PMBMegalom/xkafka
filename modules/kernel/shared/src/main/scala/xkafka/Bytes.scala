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

import scala.reflect.ClassTag

import fs2.Chunk

/** The class tag of bytes, which Scala 3 otherwise builds anew wherever one is asked for, looking it up by class each time, as every chunk of bytes
  * built from an array or copied into one asks for it.
  */
private[xkafka] given ClassTag[Byte] = ClassTag.Byte

private[xkafka] object Bytes:
  /** `use` applied to the bytes of `chunk` as a run of an array: the array a chunk built from one holds, without a copy, or a copy of any other
    * chunk's bytes. `use` must not change the array. fs2's own conversions look the class tag up again for every chunk they copy.
    */
  inline def read[A](chunk: Chunk[Byte])(inline use: (Array[Byte], Int, Int) => A): A =
    chunk match
      // A chunk of bytes can hold them boxed in an array of objects, so the array's own class is what is tested.
      // Not taken apart by its pattern, which would cast its array to one of bytes before it is tested.
      case slice: Chunk.ArraySlice[Byte] => (slice.values: AnyRef) match
          case bytes: Array[Byte] => use(bytes, slice.offset, slice.length)
          case _                  =>
            val bytes = copied(chunk)
            use(bytes, 0, bytes.length)
      case _ =>
        val bytes = copied(chunk)
        use(bytes, 0, bytes.length)

  /** A copy of the bytes of `chunk`, made here and not where `read` is inlined, so the class tag it asks for is this file's. */
  def copied(chunk: Chunk[Byte]): Array[Byte] = chunk.toArray

  /** The bytes of `chunk` in an array of their own: the array a chunk built from one holds where it fills it, a copy otherwise. The array must not be
    * changed.
    */
  def array(chunk: Chunk[Byte]): Array[Byte] =
    read(chunk)((bytes, offset, length) =>
      if offset == 0 && length == bytes.length then bytes else java.util.Arrays.copyOfRange(bytes, offset, offset + length)
    )
