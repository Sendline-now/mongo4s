package mongo4s.repositories

import ox.supervised

import mongo4s.Effect
import mongo4s.ox.Direct

import mongo4s.ox.OxInstances.given

final class OxLeaseHoldBackendSpec extends LeaseHoldBackendSpec[Direct]:
  protected def effectInstance: Effect[Direct] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)
