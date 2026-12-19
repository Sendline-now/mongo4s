package mongo4s.it.stream

import zio.{Runtime, Task, Unsafe}

import mongo4s.zio.ZioStream
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.zio.ZioInstances.given

final class ZioStreamBatchingItSpec extends RuntimeStreamBatchingItSpec[Task, ZioStream]:
  protected def runtimeName: String = "ZIO"

  protected def effectInstance: Effect[Task]                              = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[Task, ZioStream] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[ZioStream, Person]                 = summon

  protected def run[A](fa: Task[A]): A = Unsafe.unsafe(u ?=> Runtime.default.unsafe.run(fa).getOrThrow())

  protected def read(stream: ZioStream[Person], first: Option[Int]): List[Person] =
    run(first.fold(stream)(n => stream.take(n.toLong)).runCollect.map(_.toList))
