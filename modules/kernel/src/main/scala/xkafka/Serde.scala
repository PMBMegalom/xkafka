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

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

import cats.{Applicative, ApplicativeThrow, Contravariant, Functor}
import cats.arrow.FunctionK
import cats.tagless.FunctorK
import fs2.Chunk

trait Serializer[F[_], -A]:
  self =>

  def serialize(topic: Topic, headers: Headers, value: A): F[Option[Chunk[Byte]]]

  /** The bytes a record whose key is `value` is partitioned by, where they are not those it is written as, as Java partitions a windowed key by its
    * key alone.
    */
  private[xkafka] def partitionedBy(topic: Topic, headers: Headers, value: A): Option[F[Option[Chunk[Byte]]]] = None

  /** How it writes a value where it does so without an effect, as this library's own serializers do, so that a batch of records can be written in one
    * step; a serializer whose `serialize` has an effect has none.
    */
  private[xkafka] def pureSerialize: Option[(Topic, Headers, A) => Option[Chunk[Byte]]] = None

  final def mapK[G[_]](fk: FunctionK[F, G]): Serializer[G, A] =
    new Serializer[G, A]:
      override def serialize(topic: Topic, headers: Headers, value: A): G[Option[Chunk[Byte]]] = fk(self.serialize(topic, headers, value))
      override private[xkafka] def partitionedBy(topic: Topic, headers: Headers, value: A): Option[G[Option[Chunk[Byte]]]] =
        self.partitionedBy(topic, headers, value).map(fk(_))
      override private[xkafka] def pureSerialize: Option[(Topic, Headers, A) => Option[Chunk[Byte]]] = self.pureSerialize

  final def option(using F: Applicative[F]): Serializer[F, Option[A]] =
    new Serializer[F, Option[A]]:
      override def serialize(topic: Topic, headers: Headers, value: Option[A]): F[Option[Chunk[Byte]]] =
        value.fold(F.pure(None))(self.serialize(topic, headers, _))
      override private[xkafka] def partitionedBy(topic: Topic, headers: Headers, value: Option[A]): Option[F[Option[Chunk[Byte]]]] =
        value.flatMap(self.partitionedBy(topic, headers, _))
      override private[xkafka] def pureSerialize: Option[(Topic, Headers, Option[A]) => Option[Chunk[Byte]]] =
        self.pureSerialize.map(write => (topic, headers, value) => value.flatMap(write(topic, headers, _)))

  final def contramap[B](f: B => A): Serializer[F, B] =
    new Serializer[F, B]:
      override def serialize(topic: Topic, headers: Headers, value: B): F[Option[Chunk[Byte]]] = self.serialize(topic, headers, f(value))
      override private[xkafka] def partitionedBy(topic: Topic, headers: Headers, value: B): Option[F[Option[Chunk[Byte]]]] =
        self.partitionedBy(topic, headers, f(value))
      override private[xkafka] def pureSerialize: Option[(Topic, Headers, B) => Option[Chunk[Byte]]] =
        self.pureSerialize.map(write => (topic, headers, value) => write(topic, headers, f(value)))

object Serializer:
  given [F[_]]: Contravariant[[A] =>> Serializer[F, A]] with
    override def contramap[A, B](serializer: Serializer[F, A])(f: B => A): Serializer[F, B] = serializer.contramap(f)

  given [A]: FunctorK[[F[_]] =>> Serializer[F, A]] with
    override def mapK[F[_], G[_]](serializer: Serializer[F, A])(fk: FunctionK[F, G]): Serializer[G, A] = serializer.mapK(fk)

  def apply[F[_], A](using serializer: Serializer[F, A]): Serializer[F, A] = serializer

  def instance[F[_], A](f: (Topic, Headers, A) => F[Option[Chunk[Byte]]]): Serializer[F, A] =
    new Serializer[F, A]:
      override def serialize(topic: Topic, headers: Headers, value: A): F[Option[Chunk[Byte]]] = f(topic, headers, value)

  def const[F[_]: Applicative, A](bytes: Option[Chunk[Byte]]): Serializer[F, A] = pure((_, _, _) => bytes)

  def bytes[F[_]: Applicative]: Serializer[F, Chunk[Byte]] = pure((_, _, value) => Some(value))

  /** A serializer that writes without an effect. */
  private def pure[F[_], A](write: (Topic, Headers, A) => Option[Chunk[Byte]])(using F: Applicative[F]): Serializer[F, A] =
    new Serializer[F, A]:
      override def serialize(topic: Topic, headers: Headers, value: A): F[Option[Chunk[Byte]]]       = F.pure(write(topic, headers, value))
      override private[xkafka] def pureSerialize: Option[(Topic, Headers, A) => Option[Chunk[Byte]]] = Some(write)

  def utf8[F[_]: Applicative]: Serializer[F, String] = bytes[F].contramap(value => Chunk.array(value.getBytes(StandardCharsets.UTF_8)))

trait Deserializer[F[_], A]:
  self =>

  def deserialize(topic: Topic, headers: Headers, bytes: Option[Chunk[Byte]]): F[A]

  /** How it reads a value where it does so without an effect, as this library's own deserializers do, so that a poll's records can be read in one
    * step; a deserializer whose `deserialize` has an effect has none.
    */
  private[xkafka] def pureDeserialize: Option[(Topic, Headers, Option[Chunk[Byte]]) => Either[Throwable, A]] = None

  final def mapK[G[_]](fk: FunctionK[F, G]): Deserializer[G, A] =
    new Deserializer[G, A]:
      override def deserialize(topic: Topic, headers: Headers, bytes: Option[Chunk[Byte]]): G[A] = fk(self.deserialize(topic, headers, bytes))
      override private[xkafka] def pureDeserialize: Option[(Topic, Headers, Option[Chunk[Byte]]) => Either[Throwable, A]] = self.pureDeserialize

  final def option(using F: Applicative[F]): Deserializer[F, Option[A]] =
    new Deserializer[F, Option[A]]:
      override def deserialize(topic: Topic, headers: Headers, bytes: Option[Chunk[Byte]]): F[Option[A]] =
        if bytes.isEmpty then F.pure(None) else F.map(self.deserialize(topic, headers, bytes))(Some(_))
      override private[xkafka] def pureDeserialize: Option[(Topic, Headers, Option[Chunk[Byte]]) => Either[Throwable, Option[A]]] =
        self.pureDeserialize.map(read => (topic, headers, bytes) => if bytes.isEmpty then Right(None) else read(topic, headers, bytes).map(Some(_)))

  final def map[B](f: A => B)(using F: Functor[F]): Deserializer[F, B] =
    new Deserializer[F, B]:
      override def deserialize(topic: Topic, headers: Headers, bytes: Option[Chunk[Byte]]): F[B] = F.map(self.deserialize(topic, headers, bytes))(f)
      override private[xkafka] def pureDeserialize: Option[(Topic, Headers, Option[Chunk[Byte]]) => Either[Throwable, B]] =
        self.pureDeserialize.map(read => (topic, headers, bytes) => read(topic, headers, bytes).map(f))

object Deserializer:
  final class NullValueException(val topic: Topic) extends RuntimeException(s"cannot deserialize a null value from topic '${topic.value}'")

  given [F[_]: Functor]: Functor[[A] =>> Deserializer[F, A]] with
    override def map[A, B](deserializer: Deserializer[F, A])(f: A => B): Deserializer[F, B] = deserializer.map(f)

  given [A]: FunctorK[[F[_]] =>> Deserializer[F, A]] with
    override def mapK[F[_], G[_]](deserializer: Deserializer[F, A])(fk: FunctionK[F, G]): Deserializer[G, A] = deserializer.mapK(fk)

  def apply[F[_], A](using deserializer: Deserializer[F, A]): Deserializer[F, A] = deserializer

  def instance[F[_], A](f: (Topic, Headers, Option[Chunk[Byte]]) => F[A]): Deserializer[F, A] =
    new Deserializer[F, A]:
      override def deserialize(topic: Topic, headers: Headers, bytes: Option[Chunk[Byte]]): F[A] = f(topic, headers, bytes)

  def bytes[F[_]: ApplicativeThrow]: Deserializer[F, Chunk[Byte]] = pure((topic, _, value) => value.toRight(new NullValueException(topic)))

  /** A deserializer that reads without an effect. */
  private[xkafka] def pure[F[_], A](
      read: (Topic, Headers, Option[Chunk[Byte]]) => Either[Throwable, A]
  )(using F: ApplicativeThrow[F]): Deserializer[F, A] =
    new Deserializer[F, A]:
      override def deserialize(topic: Topic, headers: Headers, bytes: Option[Chunk[Byte]]): F[A] = F.fromEither(read(topic, headers, bytes))
      override private[xkafka] def pureDeserialize: Option[(Topic, Headers, Option[Chunk[Byte]]) => Either[Throwable, A]] = Some(read)

  def utf8[F[_]: ApplicativeThrow]: Deserializer[F, String] = bytes[F].map(value => Bytes.read(value)(new String(_, _, _, StandardCharsets.UTF_8)))

/** How a program writes and reads one type, as a streams program needs for the topics it both writes and reads. */
final case class Serde[F[_], A](serializer: Serializer[F, A], deserializer: Deserializer[F, A]):
  def mapK[G[_]](fk: FunctionK[F, G]): Serde[G, A] = Serde(serializer.mapK(fk), deserializer.mapK(fk))

  /** Values that may be absent, written as no value at all, as a tombstone. */
  def option(using F: cats.Applicative[F]): Serde[F, Option[A]] = Serde(serializer.option, deserializer.option)

object Serde:
  given [A]: FunctorK[[F[_]] =>> Serde[F, A]] with
    override def mapK[F[_], G[_]](serde: Serde[F, A])(fk: FunctionK[F, G]): Serde[G, A] = serde.mapK(fk)

  /** Bytes as they are. */
  def bytes[F[_]: ApplicativeThrow]: Serde[F, Chunk[Byte]] = Serde(Serializer.bytes[F], Deserializer.bytes[F])

  /** Text as UTF-8, as Java's `Serdes.String()` writes it. */
  def utf8[F[_]: ApplicativeThrow]: Serde[F, String] = Serde(Serializer.utf8[F], Deserializer.utf8[F])

  /** A number as eight big-endian bytes, as Java's `Serdes.Long()` writes it. */
  def long[F[_]](using F: ApplicativeThrow[F]): Serde[F, Long] =
    val serializer   = Serializer.bytes[F].contramap[Long](value => Chunk.array(ByteBuffer.allocate(8).putLong(value).array))
    val deserializer =
      Deserializer.pure[F, Long]: (topic, _, value) =>
        value match
          case Some(read) if read.size == 8 => Right(Bytes.read(read)(ByteBuffer.wrap(_, _, _).getLong))
          case Some(read) => Left(new IllegalArgumentException(s"a long is 8 bytes, but a record of topic '${topic.value}' held ${read.size}"))
          case None       => Left(new Deserializer.NullValueException(topic))
    Serde(serializer, deserializer)
