package mongo4s.internal

import java.util.concurrent.CompletableFuture

import scala.collection.immutable.ArraySeq

import org.reactivestreams.{Subscriber, Subscription}

private[mongo4s] final class ChunkPull[A](chunkSize: Int, whole: Boolean) extends Subscriber[A]:
  import ChunkPull.Ending

  private type Answer = Option[IndexedSeq[A]]

  private var subscription = Option.empty[Subscription]
  private var waiting      = Option.empty[CompletableFuture[Answer]]
  private var ending       = Option.empty[Ending]
  private var buffer       = new Array[Any](chunkSize)
  private var filled       = 0
  private var requested    = 0

  def next(): CompletableFuture[Answer] =
    val future = CompletableFuture[Answer]()
    val action = synchronized {
      waiting = Some(future)
      if ready then answering() else requesting()
    }
    action()
    future
  end next

  def cancel(): Unit =
    val active = synchronized {
      val current = if ending.isEmpty then subscription else None
      ending = ending.orElse(Some(Right(())))
      waiting = None
      current
    }
    active.foreach(_.cancel())
  end cancel

  def onSubscribe(incoming: Subscription): Unit =
    val action = synchronized {
      if ending.isDefined || subscription.isDefined
      then () => incoming.cancel()
      else
        subscription = Some(incoming)
        if waiting.isDefined then requesting() else ChunkPull.Nothing
    }
    action()
  end onSubscribe

  def onNext(value: A): Unit =
    val action = synchronized {
      if ending.isDefined
      then ChunkPull.Nothing
      else if requested == 0
      then
        ending = Some(Left(IllegalStateException("the publisher sent an element nobody had requested")))
        val cancelling = subscription
        val answered   = if ready then answering() else ChunkPull.Nothing
        () =>
          cancelling.foreach(_.cancel())
          answered()
      else
        buffer(filled) = value
        filled += 1
        requested -= 1
        if ready then answering() else ChunkPull.Nothing
    }
    action()
  end onNext

  def onError(error: Throwable): Unit = end(Left(error))

  def onComplete(): Unit = end(Right(()))

  private def end(how: Ending): Unit =
    val action = synchronized {
      if ending.isDefined
      then ChunkPull.Nothing
      else
        ending = Some(how)
        if ready then answering() else ChunkPull.Nothing
    }
    action()
  end end

  private def ready: Boolean =
    waiting.isDefined && (ending.isDefined || filled == chunkSize || (!whole && filled > 0))

  private def requesting(): () => Unit =
    val missing = chunkSize - filled - requested
    subscription match
      case Some(active) if missing > 0 =>
        requested += missing
        () => active.request(missing.toLong)
      case _                           => ChunkPull.Nothing
  end requesting

  private def answering(): () => Unit =
    val future = waiting
    waiting = None
    if filled > 0
    then
      val chunk = takeBuffered()
      () => future.foreach(_.complete(Some(chunk)))
    else
      ending match
        case Some(Left(error)) => () => future.foreach(_.completeExceptionally(error))
        case _                 => () => future.foreach(_.complete(None))
  end answering

  private def takeBuffered(): IndexedSeq[A] =
    val taken = if filled == chunkSize then buffer else java.util.Arrays.copyOf(buffer.asInstanceOf[Array[AnyRef]], filled)
    buffer = new Array[Any](chunkSize)
    filled = 0
    ArraySeq.unsafeWrapArray(taken).asInstanceOf[IndexedSeq[A]]

private[mongo4s] object ChunkPull:
  private type Ending = Either[Throwable, Unit]

  private val Nothing: () => Unit = () => ()
