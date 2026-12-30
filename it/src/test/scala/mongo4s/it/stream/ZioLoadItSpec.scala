package mongo4s.it.stream

import zio.{Fiber, Runtime, Task, Unsafe}

import mongo4s.zio.ZioStream
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.zio.ZioInstances.given

final class ZioLoadItSpec extends RuntimeLoadItSpec[Task, ZioStream]:
  protected def runtimeName: String = "ZIO"

  protected def effectInstance: Effect[Task]                              = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[Task, ZioStream] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[ZioStream, Person]                 = summon

  protected def run[A](fa: Task[A]): A = Unsafe.unsafe(u ?=> Runtime.default.unsafe.run(fa).getOrThrow())

  protected def starting(fa: Task[Unit]): () => Unit =
    val fiber: Fiber[Throwable, Unit] = run(fa.forkDaemon)
    () => run(fiber.interrupt.unit)

  protected def draining(stream: ZioStream[Person]): Task[Unit]       = stream.runDrain
  protected def taking(stream: ZioStream[Person], n: Int): Task[Unit] = stream.take(n.toLong).runDrain
