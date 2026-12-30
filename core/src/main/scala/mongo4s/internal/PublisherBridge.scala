package mongo4s.internal

import java.util.concurrent.CompletableFuture

import org.reactivestreams.Publisher

import bridge4s.streams.StreamBridge
import mongo4s.{Effect, RsBridge, RsBridgeConfig, RsBridgeError, Streamable}

private[mongo4s] final class PublisherBridge[F[*], S[*]](using F: Effect[F], S: StreamBridge[F, S], config: RsBridgeConfig) extends RsBridge[F, S]:

  def list[A](publisher: => Publisher[A]): F[List[A]] = collect(publisher, Int.MaxValue)

  def unit[A](publisher: => Publisher[A]): F[Unit] = awaiting(PublisherCollector.drain(RsBridgeSupport.translating(publisher)))

  def one[A](publisher: => Publisher[A]): F[A] =
    F.flatMap(collect(publisher, RsBridgeSupport.SingleResultProbe)) { found =>
      F.fromEither(RsBridgeSupport.selectOne(found, config.strictSingleResult))
    }

  def option[A](publisher: => Publisher[A]): F[Option[A]] =
    F.flatMap(collect(publisher, RsBridgeSupport.SingleResultProbe)) { found =>
      F.fromEither(RsBridgeSupport.selectOption(found, config.strictSingleResult))
    }

  def stream[A](publisher: => Publisher[A])(using Streamable[S, A]): S[A] =
    pulled(RsBridgeSupport.streaming(publisher, config), whole = true)

  override def liveStream[A](publisher: => Publisher[A])(using Streamable[S, A]): S[A] =
    pulled(RsBridgeSupport.translating(publisher), whole = false)

  def foldChunks[A, B](elements: S[A], chunkSize: Int, initial: B)(step: (B, List[A]) => F[B])(using Effect[F], Streamable[S, A]): F[B] =
    S.foldChunks(elements, chunkSize, initial)((done, chunk) => step(done, chunk.toList))

  private def pulled[A](publisher: => Publisher[A], whole: Boolean)(using Streamable[S, A]): S[A] =
    S.unfoldChunks[ChunkPull[A], A] {
      F.delay {
        val pull       = ChunkPull[A](config.bufferSize, whole)
        var subscribed = false
        try
          publisher.subscribe(pull)
          subscribed = true
        finally if !subscribed then pull.cancel()
        pull
      }
    }((pull, _) => F.delay(pull.cancel()))(pull => F.fromCompletableFuture(pull.next()))

  private def collect[A](publisher: => Publisher[A], limit: Int): F[List[A]] =
    awaiting(PublisherCollector.collect(RsBridgeSupport.translating(publisher), limit))

  private def awaiting[A](future: => CompletableFuture[A]): F[A] =
    val waiting = F.fromCompletableFuture(future)

    config.timeout match
      case None        => waiting
      case Some(limit) =>
        F.flatMap(F.race(waiting, F.sleep(limit))) {
          case Left(value) => F.pure(value)
          case Right(_)    => F.raiseError(RsBridgeError.Timeout(limit))
        }
  end awaiting
