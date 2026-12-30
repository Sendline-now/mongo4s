package mongo4s.repositories

import ox.supervised

import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.{RsBridge, RsBridgeConfig, Streamable}

import mongo4s.ox.OxInstances.given

final class OxRsBridgeBackendSpec extends RsBridgeBackendSpec[Direct, DirectFlow]:

  protected def bridgeWith(config: RsBridgeConfig): RsBridge[Direct, DirectFlow] =
    given RsBridgeConfig = config
    summon

  protected def streamableInt: Streamable[DirectFlow, Int] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  protected def takeFromStream(stream: DirectFlow[Int], n: Int): List[Int] = supervised(stream.take(n).runToList())

  protected def drainStream(stream: DirectFlow[Int]): List[Int] = supervised(stream.runToList())
