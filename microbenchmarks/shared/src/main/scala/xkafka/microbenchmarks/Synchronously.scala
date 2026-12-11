package xkafka
package microbenchmarks

import cats.effect.IO

/** The result of `io`, run on the calling thread as far as it goes without an asynchronous boundary, which a record path never reaches, the same way
  * on every platform, Scala.js too, where nothing else blocks for a result.
  */
def synchronously[A](io: IO[A]): A =
  io.syncStep(Int.MaxValue).unsafeRunSync().fold(_ => throw new IllegalStateException("the measured path reached an asynchronous boundary"), identity)
