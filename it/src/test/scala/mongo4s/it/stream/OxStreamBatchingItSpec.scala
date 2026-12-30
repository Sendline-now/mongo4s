package mongo4s.it.stream

import ox.supervised

import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.ox.OxInstances.given

final class OxStreamBatchingItSpec extends RuntimeStreamBatchingItSpec[Direct, DirectFlow]:
  protected def runtimeName: String = "ox"

  protected def effectInstance: Effect[Direct]                               = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[Direct, DirectFlow] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[DirectFlow, Person]                   = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  protected def read(stream: DirectFlow[Person], first: Option[Int]): List[Person] =
    supervised(first.fold(stream.runToList())(n => stream.take(n).runToList()))
