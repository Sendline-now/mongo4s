package mongo4s.it

import ox.supervised

import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.{Effect, RsBridge, Streamable}

import mongo4s.ox.OxInstances.given

import DirectRepositoryItSpec.Person

final class OxDirectRepositoryItSpec extends DirectRepositoryItSpec[Direct, DirectFlow]:
  protected def effectInstance: Effect[Direct]             = summon
  protected def rsBridge: RsBridge[Direct, DirectFlow]     = summon
  protected def streamable: Streamable[DirectFlow, Person] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  protected def drain(stream: DirectFlow[Person]): List[Person] = supervised(stream.runToList())
