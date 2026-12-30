package mongo4s.it.stream

import ox.supervised

import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.ox.OxInstances.given

final class OxLoadItSpec extends RuntimeLoadItSpec[Direct, DirectFlow]:
  protected def runtimeName: String = "ox"

  protected def effectInstance: Effect[Direct]                               = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[Direct, DirectFlow] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[DirectFlow, Person]                   = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  protected def starting(fa: Direct[Unit]): () => Unit =
    val thread = Thread.ofVirtual().start { () =>
      try supervised(fa)
      catch case _: InterruptedException => ()
    }
    () =>
      thread.interrupt()
      thread.join()

  protected def draining(stream: DirectFlow[Person]): Direct[Unit]       = stream.runDrain()
  protected def taking(stream: DirectFlow[Person], n: Int): Direct[Unit] = stream.take(n).runDrain()
