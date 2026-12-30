package mongo4s.it.stream

import rapid.Task

import mongo4s.rapid.RapidStream
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.rapid.RapidInstances.given

final class RapidLoadItSpec extends RuntimeLoadItSpec[Task, RapidStream]:
  protected def runtimeName: String = "rapid"

  protected def effectInstance: Effect[Task]                                = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[Task, RapidStream] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[RapidStream, Person]                 = summon

  protected def run[A](fa: Task[A]): A = fa.sync()

  protected def starting(fa: Task[Unit]): () => Unit =
    val fiber = fa.start.sync()
    () => fiber.cancel.sync(): Unit

  protected def draining(stream: RapidStream[Person]): Task[Unit]       = stream.drain
  protected def taking(stream: RapidStream[Person], n: Int): Task[Unit] = stream.take(n).drain
