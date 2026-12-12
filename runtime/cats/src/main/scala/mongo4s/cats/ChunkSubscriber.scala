package mongo4s.cats

import fs2.{Chunk, Stream}
import cats.effect.kernel.Async
import org.reactivestreams.{Publisher, Subscriber, Subscription}

private[cats] final class ChunkSubscriber[A] private (chunkSize: Int) extends Subscriber[A]:
  import ChunkSubscriber.Ending

  private type Waiting = Either[Throwable, Option[Chunk[A]]] => Unit

  private var subscription = Option.empty[Subscription]
  private var waiting      = Option.empty[Waiting]
  private var ending       = Option.empty[Ending]
  private var buffer       = new Array[Any](chunkSize)
  private var filled       = 0

  def onSubscribe(incoming: Subscription): Unit =
    val next = synchronized {
      if ending.isDefined || subscription.isDefined
      then () => incoming.cancel()
      else
        subscription = Some(incoming)
        if waiting.isDefined then () => incoming.request(chunkSize.toLong) else () => ()
    }
    next()
  end onSubscribe

  def onNext(value: A): Unit =
    val next = synchronized {
      if ending.isDefined
      then () => ()
      else if waiting.isEmpty
      then
        ending = Some(Left(IllegalStateException("the publisher sent an element nobody had requested")))
        () => subscription.foreach(_.cancel())
      else
        buffer(filled) = value
        filled += 1
        if filled == chunkSize then answering(Right(Some(takeBuffered()))) else () => ()
    }
    next()
  end onNext

  def onError(error: Throwable): Unit = end(Left(error))

  def onComplete(): Unit = end(Right(None))

  private def end(how: Ending): Unit =
    val next = synchronized {
      if ending.isDefined
      then () => ()
      else
        ending = Some(how)
        if how.isRight && filled > 0 then answering(Right(Some(takeBuffered()))) else answering(how)
    }
    next()
  end end

  private def cancel(): Unit =
    val toCancel = synchronized {
      val active = if ending.isEmpty then subscription else None
      ending = ending.orElse(Some(Right(None)))
      waiting = None
      active
    }
    toCancel.foreach(_.cancel())
  end cancel

  private def await(callback: Waiting): Unit =
    val next = synchronized {
      ending match
        case Some(how) => () => callback(how)
        case None      =>
          waiting = Some(callback)
          () => subscription.foreach(_.request(chunkSize.toLong))
    }
    next()
  end await

  private def answering(answer: Either[Throwable, Option[Chunk[A]]]): () => Unit =
    val callback = waiting
    waiting = None
    () => callback.foreach(_(answer))

  private def takeBuffered(): Chunk[A] =
    val chunk = Chunk.array(buffer, 0, filled).asInstanceOf[Chunk[A]]
    buffer = new Array[Any](chunkSize)
    filled = 0
    chunk

private[cats] object ChunkSubscriber:
  private type Ending = Either[Throwable, None.type]

  def stream[F[*], A](publisher: Publisher[A], chunkSize: Int)(using F: Async[F]): Stream[F, A] =
    Stream.eval(F.delay(ChunkSubscriber[A](math.max(1, chunkSize)))).flatMap { subscriber =>
      val next = F.async[Option[Chunk[A]]] { callback =>
        F.delay {
          subscriber.await(callback)
          Some(F.delay(subscriber.cancel()))
        }
      }

      Stream.bracket(F.delay(publisher.subscribe(subscriber)))(_ => F.delay(subscriber.cancel())) >> Stream.repeatEval(next).unNoneTerminate.unchunks
    }
