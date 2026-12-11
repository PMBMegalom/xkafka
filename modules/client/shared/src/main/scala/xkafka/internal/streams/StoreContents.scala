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

import scala.collection.immutable.TreeMap

import fs2.Chunk

/** What one store of a task holds, by serialized key, in the order of the keys' bytes taken as unsigned, which is the order a store on disk keeps
  * them in, so that all of a key's windows or sessions can be found from where they start, without going through the rest.
  */
private[xkafka] final case class StoreContents(entries: TreeMap[Chunk[Byte], Stored]):
  def get(key: Chunk[Byte]): Option[Stored] = entries.get(key)

  def apply(key: Chunk[Byte]): Stored = entries(key)

  def contains(key: Chunk[Byte]): Boolean = entries.contains(key)

  def isEmpty: Boolean = entries.isEmpty

  def updated(key: Chunk[Byte], stored: Stored): StoreContents = copy(entries = entries.updated(key, stored))

  def -(key: Chunk[Byte]): StoreContents = copy(entries = entries - key)

  def --(keys: IterableOnce[Chunk[Byte]]): StoreContents = copy(entries = entries -- keys)

  def filter(keep: (Chunk[Byte], Stored) => Boolean): StoreContents = copy(entries = entries.filter(keep(_, _)))

  /** Every key and what it holds, in order. */
  def toVector: Vector[(Chunk[Byte], Stored)] = entries.toVector

  def keysIterator: Iterator[Chunk[Byte]] = entries.keysIterator

  def keySet: Set[Chunk[Byte]] = entries.keySet.toSet

  def values: Iterable[Stored] = entries.values

  def size: Int = entries.size

  /** The keys starting with `prefix` and what they hold, in order. */
  def prefixed(prefix: Chunk[Byte]): Vector[(Chunk[Byte], Stored)] = StoreContents.starting(entries, prefix).toVector

  /** The keys from `from`, included, to `to`, left out, and what they hold, in order; a bound not given leaves that side open. */
  def range(from: Option[Chunk[Byte]], to: Option[Chunk[Byte]]): Vector[(Chunk[Byte], Stored)] =
    from.fold(entries.iterator)(entries.iteratorFrom).takeWhile((key, _) => to.forall(StoreContents.keys.lt(key, _))).toVector

  /** What it holds once `changes` are made, a key with nothing to hold being removed. */
  def after(changes: IterableOnce[(Chunk[Byte], Option[Stored])]): StoreContents =
    copy(entries =
      changes.iterator.foldLeft(entries):
        case (held, (key, Some(stored))) => held.updated(key, stored)
        case (held, (key, None))         => held - key
    )

/** Changes to a store by serialized key, in order: what a key is to hold, or nothing where it is removed. */
private[xkafka] type StoreChanges = TreeMap[Chunk[Byte], Option[Stored]]

private[xkafka] object StoreContents:
  /** Keys by their bytes taken as unsigned, a shorter key before a longer one it starts, as Java and a store on disk order them. */
  val keys: Ordering[Chunk[Byte]] =
    (a, b) =>
      // Keys read and written are held in arrays of bytes, which these are without a copy; a chunk held otherwise is copied into one.
      Bytes.read(a)((left, leftFrom, leftSize) =>
        Bytes.read(b)((right, rightFrom, rightSize) => compared(left, leftFrom, leftSize, right, rightFrom, rightSize))
      )

  /** Two runs of bytes by their bytes taken as unsigned, a shorter run before a longer one it starts. */
  private def compared(left: Array[Byte], leftFrom: Int, leftSize: Int, right: Array[Byte], rightFrom: Int, rightSize: Int): Int =
    val common = math.min(leftSize, rightSize)
    @scala.annotation.tailrec
    def from(at: Int): Int =
      if at == common then Integer.compare(leftSize, rightSize)
      else
        val order = Integer.compare(left(leftFrom + at) & 0xff, right(rightFrom + at) & 0xff)
        if order != 0 then order else from(at + 1)
    from(0)

  val empty: StoreContents = StoreContents(TreeMap.empty(using keys))

  /** No changes to a store. */
  val unchanged: StoreChanges = TreeMap.empty(using keys)

  /** The first key past every key starting with `prefix`, or none where no key is: `prefix` with its last byte below 0xff counted up by one and what
    * follows it dropped.
    */
  def past(prefix: Chunk[Byte]): Option[Chunk[Byte]] =
    val kept = prefix.toArray.reverse.dropWhile(_ == -1).reverse
    Option.when(kept.nonEmpty)(Chunk.array(kept.updated(kept.length - 1, (kept.last + 1).toByte)))

  /** The entries of `entries` whose keys start with `prefix`, in order. */
  def starting[V](entries: TreeMap[Chunk[Byte], V], prefix: Chunk[Byte]): Iterator[(Chunk[Byte], V)] =
    entries.iteratorFrom(prefix).takeWhile((key, _) => key.take(prefix.size) == prefix)

  def of(entries: Iterable[(Chunk[Byte], Stored)]): StoreContents = StoreContents(TreeMap.from(entries)(using keys))
