package mongo4s.kyo

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicReference

import kyo.*
import kyo.Sync
import kyo.interop.reactivestreams.fromPublisher
import org.reactivestreams.Publisher

import mongo4s.internal.{CancellablePublisher, PublisherCollector, RsBridgeSupport}
import mongo4s.{Effect, RsBridge, RsBridgeConfig, RsBridgeError, Streamable}

trait KyoBridgeInstance:

  given [A] => (emitTag: Tag[Emit[Chunk[A]]]) => (pollTag: Tag[Poll[Chunk[A]]]) => Streamable[KStream, A] =
    KyoBridgeInstance.KyoStreamable(emitTag, pollTag)

  given (config: RsBridgeConfig) => RsBridge[KIO, KStream] = new RsBridge[KIO, KStream]:
    private def liftEither[A](either: Either[RsBridgeError, A]): KIO[A] =
      either match
        case Right(a)    => a
        case Left(error) => Abort.fail[Throwable](error)

    private def withTimeout[A](kio: KIO[A]): KIO[A] =
      config.timeout match
        case Some(d) => Async.timeoutWithError(Duration.fromScala(d), Result.Failure(RsBridgeError.Timeout(d)))(kio)
        case None    => kio

    private def awaiting[A, B](publisher: => Publisher[A])(future: Publisher[A] => CompletableFuture[B]): KIO[B] =
      withTimeout(
        Sync.defer {
          Abort.catching[Throwable] {
            val source = CancellablePublisher(RsBridgeSupport.translating(publisher))
            Sync.ensure(Sync.defer(source.cancel())) {
              Sync.defer(Abort.catching[Throwable](Async.fromCompletableFuture(future(source))))
            }
          }
        }
      )

    private def collect[A](publisher: => Publisher[A], limit: Int): KIO[List[A]] =
      awaiting(publisher)(PublisherCollector.collect(_, limit))

    def list[A](publisher: => Publisher[A]): KIO[List[A]] = collect(publisher, Int.MaxValue)

    def one[A](publisher: => Publisher[A]): KIO[A] =
      collect(publisher, RsBridgeSupport.SingleResultProbe)
        .flatMap(xs => liftEither(RsBridgeSupport.selectOne(xs, config.strictSingleResult)))

    def option[A](publisher: => Publisher[A]): KIO[Option[A]] =
      collect(publisher, RsBridgeSupport.SingleResultProbe)
        .flatMap(xs => liftEither(RsBridgeSupport.selectOption(xs, config.strictSingleResult)))

    def unit[A](publisher: => Publisher[A]): KIO[Unit] =
      awaiting(publisher)(PublisherCollector.drain)

    private def tagsOf[A](ev: Streamable[KStream, A]): KyoBridgeInstance.KyoStreamable[A] =
      ev match
        case derived: KyoBridgeInstance.KyoStreamable[A @unchecked] => derived
        case _                                                      =>
          throw UnsupportedOperationException(
            "mongo4s-kyo streams need the Streamable it derives itself, which carries the kyo Tag for the element " +
              "type; Streamable.instance carries no Tag and cannot drive a kyo Stream. Call the streaming method at " +
              "a concrete element type so the given can be derived."
          )

    def stream[A](publisher: => Publisher[A])(using ev: Streamable[KStream, A]): KStream[A] =
      buffered(RsBridgeSupport.streaming(publisher, config))

    override def liveStream[A](publisher: => Publisher[A])(using ev: Streamable[KStream, A]): KStream[A] =
      buffered(RsBridgeSupport.translating(publisher))

    private def buffered[A](publisher: => Publisher[A])(using ev: Streamable[KStream, A]): KStream[A] =
      val streamable = tagsOf(ev)

      given Tag[Emit[Chunk[A]]] = streamable.emitTag
      given Tag[Poll[Chunk[A]]] = streamable.pollTag

      val opened = Sync.defer {
        Abort.catching[Throwable] {
          val source = CancellablePublisher(publisher)
          Scope.ensure(Sync.defer(source.cancel())).andThen(fromPublisher(source, config.bufferSize))
        }
      }

      Stream.unwrap(opened).handle(Scope.run)
    end buffered

    override def foldChunks[A, B](elements: KStream[A], chunkSize: Int, initial: B)(step: (B, List[A]) => KIO[B])(using Effect[KIO], Streamable[KStream, A]): KIO[B] =
      given Tag[Emit[Chunk[A]]] = tagsOf(summon[Streamable[KStream, A]]).emitTag

      Sync.defer {
        val done = AtomicReference(initial)
        elements.rechunk(chunkSize).foreachChunk(chunk => step(done.get, chunk.toList).map(done.set)).andThen(done.get)
      }
    end foldChunks

object KyoBridgeInstance extends KyoBridgeInstance:
  private[kyo] final case class KyoStreamable[A](
      emitTag: Tag[Emit[Chunk[A]]],
      pollTag: Tag[Poll[Chunk[A]]],
  ) extends Streamable[KStream, A]
