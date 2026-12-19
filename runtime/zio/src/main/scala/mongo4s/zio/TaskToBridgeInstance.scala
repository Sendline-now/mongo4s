package mongo4s.zio

import java.util.concurrent.CompletableFuture

import zio.stream.ZStream
import zio.{Duration, Task, ZIO}
import zio.interop.reactivestreams.publisherToStream
import org.reactivestreams.Publisher

import mongo4s.internal.{PublisherCollector, RsBridgeSupport}
import mongo4s.{Effect, RsBridge, RsBridgeConfig, RsBridgeError, Streamable}

trait TaskToBridgeInstance:

  given streamable: [A] => Streamable[ZioStream, A] = Streamable.instance

  given taskBridge: (config: RsBridgeConfig) => RsBridge[Task, ZioStream]:
    private def withTimeout[A](task: Task[A]): Task[A] =
      config.timeout match
        case Some(d) => task.timeoutFail(RsBridgeError.Timeout(d))(Duration.fromScala(d))
        case None    => task

    private def awaiting[A](future: => CompletableFuture[A]): Task[A] =
      withTimeout(
        ZIO.uninterruptibleMask { restore =>
          ZIO.attempt(future).flatMap { started =>
            restore(ZIO.fromCompletionStage(started)).onInterrupt(ZIO.succeed(started.cancel(false)))
          }
        }
      )

    private def collect[A](publisher: => Publisher[A], limit: Int): Task[List[A]] =
      awaiting(PublisherCollector.collect(RsBridgeSupport.translating(publisher), limit))

    def list[A](publisher: => Publisher[A]): Task[List[A]] = collect(publisher, Int.MaxValue)

    def unit[A](publisher: => Publisher[A]): Task[Unit] =
      awaiting(PublisherCollector.drain(RsBridgeSupport.translating(publisher)))

    def one[A](publisher: => Publisher[A]): Task[A] =
      collect(publisher, RsBridgeSupport.SingleResultProbe)
        .flatMap(xs => ZIO.fromEither(RsBridgeSupport.selectOne(xs, config.strictSingleResult)))

    def option[A](publisher: => Publisher[A]): Task[Option[A]] =
      collect(publisher, RsBridgeSupport.SingleResultProbe)
        .flatMap(xs => ZIO.fromEither(RsBridgeSupport.selectOption(xs, config.strictSingleResult)))

    def stream[A](publisher: => Publisher[A])(using Streamable[ZioStream, A]): ZStream[Any, Throwable, A] =
      if config.maxBufferSize > config.bufferSize
      then buffered(RsBridgeSupport.streaming(publisher, config), math.max(1, config.bufferSize / 2))
      else buffered(RsBridgeSupport.translating(publisher), config.bufferSize)

    override def liveStream[A](publisher: => Publisher[A])(using Streamable[ZioStream, A]): ZStream[Any, Throwable, A] =
      buffered(RsBridgeSupport.translating(publisher), config.bufferSize)

    private def buffered[A](publisher: => Publisher[A], queued: Int): ZStream[Any, Throwable, A] =
      ZStream.unwrap(
        ZIO.attempt(publisher).map { publisher =>
          publisherToStream(publisher).toZIOStream(queued)
        }
      )

    override def foldChunks[A, B](elements: ZStream[Any, Throwable, A], chunkSize: Int, initial: B)(
        step: (B, List[A]) => Task[B]
    )(using Effect[Task], Streamable[ZioStream, A]): Task[B] =
      elements.grouped(chunkSize).runFoldZIO(initial)((done, chunk) => step(done, chunk.toList))

object TaskToBridgeInstance extends TaskToBridgeInstance
