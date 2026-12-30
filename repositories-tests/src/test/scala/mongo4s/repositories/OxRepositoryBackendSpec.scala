package mongo4s.repositories

import ox.supervised

import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.{Effect, RsBridge, Streamable}

import mongo4s.ox.OxInstances.given

final class OxRepositoryBackendSpec extends RepositoryBackendSpec[Direct, DirectFlow]:
  protected def effectInstance: Effect[Direct] = summon

  protected def streamable: Streamable[DirectFlow, RepositoryBackendSpec.Person] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  protected def drain(stream: DirectFlow[RepositoryBackendSpec.Person]): List[RepositoryBackendSpec.Person] =
    supervised(stream.runToList())

  protected def bridgeInstance: RsBridge[Direct, DirectFlow] = summon
