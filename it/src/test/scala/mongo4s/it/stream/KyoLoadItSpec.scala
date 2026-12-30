package mongo4s.it.stream

import kyo.{AllowUnsafe, Duration as KyoDuration, Fiber, KyoApp, Sync as KyoSync}

import mongo4s.kyo.{KIO, KStream}
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import scala.concurrent.duration.given
import mongo4s.kyo.KyoInstances.given

final class KyoLoadItSpec extends RuntimeLoadItSpec[KIO, KStream]:
  protected def runtimeName: String = "kyo"

  protected def effectInstance: Effect[KIO]                            = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[KIO, KStream] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[KStream, Person]                = summon

  private given AllowUnsafe = AllowUnsafe.embrace.danger

  protected def run[A](fa: KIO[A]): A =
    KyoSync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(60.seconds))(fa))

  protected def starting(fa: KIO[Unit]): () => Unit =
    val fiber = run(Fiber.initUnscoped(fa))
    () => run(fiber.interrupt): Unit

  protected def draining(stream: KStream[Person]): KIO[Unit]       = stream.discard
  protected def taking(stream: KStream[Person], n: Int): KIO[Unit] = stream.take(n).discard
