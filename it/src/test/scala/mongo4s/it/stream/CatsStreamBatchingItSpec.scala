package mongo4s.it.stream

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import mongo4s.cats.CatsStream
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.cats.CatsInstances.given

final class CatsStreamBatchingItSpec extends RuntimeStreamBatchingItSpec[IO, CatsStream[IO]]:
  protected def runtimeName: String = "cats-effect"

  protected def effectInstance: Effect[IO]                                   = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[IO, CatsStream[IO]] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[CatsStream[IO], Person]               = summon

  protected def run[A](fa: IO[A]): A = fa.unsafeRunSync()

  protected def read(stream: CatsStream[IO][Person], first: Option[Int]): List[Person] =
    first.fold(stream)(n => stream.take(n.toLong)).compile.toList.unsafeRunSync()
