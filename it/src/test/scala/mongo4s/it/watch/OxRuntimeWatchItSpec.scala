package mongo4s.it.watch

import java.util.concurrent.TimeUnit

import ox.supervised

import mongo4s.changestream.ChangeEvent
import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.{Effect, RsBridge, Streamable}

import mongo4s.ox.OxInstances.given

import WatchFixture.Person

final class OxRuntimeWatchItSpec extends RuntimeWatchItSpec[Direct, DirectFlow]:
  protected def runtimeName: String = "ox"

  protected def effectInstance: Effect[Direct]                          = summon
  protected def rsBridge: RsBridge[Direct, DirectFlow]                  = summon
  protected def streamable: Streamable[DirectFlow, ChangeEvent[Person]] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  protected def takeEvents(stream: DirectFlow[ChangeEvent[Person]], n: Int): List[ChangeEvent[Person]] =
    supervised(stream.take(n).runToList())

  protected def stopsWhenCancelled(stream: DirectFlow[ChangeEvent[Person]], whileRunning: => Unit): Boolean =
    val thread = Thread.ofVirtual().start { () =>
      try supervised(stream.runDrain())
      catch case _: InterruptedException => ()
    }

    whileRunning
    thread.interrupt()
    thread.join(TimeUnit.SECONDS.toMillis(10))
    !thread.isAlive
