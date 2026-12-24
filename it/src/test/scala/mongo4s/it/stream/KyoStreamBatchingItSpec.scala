package mongo4s.it.stream

import kyo.{AllowUnsafe, Duration as KyoDuration, KyoApp, Sync as KyoSync}

import mongo4s.kyo.{KIO, KStream}
import mongo4s.it.watch.WatchFixture.Person
import mongo4s.{Effect, RsBridge, RsBridgeConfig, Streamable}

import scala.concurrent.duration.given
import mongo4s.kyo.KyoInstances.given

final class KyoStreamBatchingItSpec extends RuntimeStreamBatchingItSpec[KIO, KStream]:
  protected def runtimeName: String = "kyo"

  protected def effectInstance: Effect[KIO]                            = summon
  protected def bridge(config: RsBridgeConfig): RsBridge[KIO, KStream] =
    given RsBridgeConfig = config
    summon
  protected def streamable: Streamable[KStream, Person]                = summon

  private given AllowUnsafe = AllowUnsafe.embrace.danger

  protected def run[A](fa: KIO[A]): A =
    KyoSync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(60.seconds))(fa))

  protected def read(stream: KStream[Person], first: Option[Int]): List[Person] =
    run(first.fold(stream)(n => stream.take(n)).run).toList
