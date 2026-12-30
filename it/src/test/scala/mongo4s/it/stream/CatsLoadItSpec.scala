package mongo4s.it.stream

import cats.effect.IO
import cats.effect.unsafe.implicits.global

import mongo4s.cats.CatsStream
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import mongo4s.cats.CatsInstances.given

final class CatsLoadItSpec extends RuntimeLoadItSpec[IO, CatsStream[IO]]:
  protected def runtimeName: String = "cats-effect"

  protected def effectInstance: Effect[IO]                                   = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[IO, CatsStream[IO]] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[CatsStream[IO], Person]               = summon

  protected def run[A](fa: IO[A]): A = fa.unsafeRunSync()

  protected def starting(fa: IO[Unit]): () => Unit =
    val fiber = fa.start.unsafeRunSync()
    () => fiber.cancel.unsafeRunSync()

  protected def draining(stream: CatsStream[IO][Person]): IO[Unit]       = stream.compile.drain
  protected def taking(stream: CatsStream[IO][Person], n: Int): IO[Unit] = stream.take(n.toLong).compile.drain
