package xkafka
package microbenchmarks

import scala.concurrent.duration.*

import cats.effect.IO
import xkafka.streams.{KStream, Named, Store, TimeWindows, Topology, Windowed}

/** The end-to-end benchmark's programs, reading `in` and writing `out`. */
object Topologies:
  private val utf8 = Serde.utf8[IO]
  private val in   = Topic.from("in").toOption.get
  private val out  = Topic.from("out").toOption.get

  /** The program a name stands for: `stateless`, `counting` in a store, or counting in one-second `windowed` counts. */
  def of(name: String): Topology[IO] =
    val read     = KStream(Named("read"), in, utf8, utf8)
    val pipeline =
      name match
        case "stateless" => read.filter(Named("keep"))((_, value) => value.nonEmpty).mapValues(Named("shorten"))(_.take(10))
            .to(Named("write"), out, utf8, utf8)
        case "counting" => read.groupByKey(utf8, utf8).count(Named("count"), Store("counts")).toStream(Named("changes"))
            .to(Named("write"), out, utf8, Serde.long[IO])
        case "windowed" => read.groupByKey(utf8, utf8).windowedBy(TimeWindows.tumbling(1.second, grace = 1.hour))
            .count(Named("count"), Store("window-counts")).toStream(Named("changes"))
            .to(Named("write"), out, Windowed.timeSerde(utf8, 1.second), Serde.long[IO])
    Topology.of(pipeline).toOption.get

  /** How many records the program writes for each it reads: each goes on downstream, and a counting program counts it also to its changelog. */
  def writesPerRecord(name: String): Int = if name == "stateless" then 1 else 2
