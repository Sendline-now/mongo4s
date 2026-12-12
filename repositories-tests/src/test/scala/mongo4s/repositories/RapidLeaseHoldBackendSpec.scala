package mongo4s.repositories

import rapid.Task

import mongo4s.Effect

import mongo4s.rapid.RapidInstances.given

final class RapidLeaseHoldBackendSpec extends LeaseHoldBackendSpec[Task]:
  protected def effectInstance: Effect[Task] = summon

  protected def run[A](fa: Task[A]): A = fa.sync()
