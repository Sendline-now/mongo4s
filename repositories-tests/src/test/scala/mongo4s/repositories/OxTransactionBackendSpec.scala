package mongo4s.repositories

import ox.supervised

import mongo4s.{Effect, RsBridge}
import mongo4s.ox.{Direct, DirectFlow}

import mongo4s.ox.OxInstances.given

final class OxTransactionBackendSpec extends TransactionBackendSpec[Direct, DirectFlow]:
  protected def effectInstance: Effect[Direct] = summon

  protected def bridgeInstance: RsBridge[Direct, DirectFlow] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)
