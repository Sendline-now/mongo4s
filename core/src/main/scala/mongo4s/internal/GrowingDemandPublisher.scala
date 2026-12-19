package mongo4s.internal

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}

import org.reactivestreams.{Publisher, Subscriber, Subscription}

private[mongo4s] final class GrowingDemandPublisher[A](source: Publisher[A], first: Int, most: Int) extends Publisher[A]:

  def subscribe(downstream: Subscriber[? >: A]): Unit =
    source.subscribe(GrowingDemandPublisher.Relay[A](downstream, math.max(1, first), math.max(first, most)))

private[mongo4s] object GrowingDemandPublisher:

  private final class Relay[A](downstream: Subscriber[? >: A], first: Int, most: Int) extends Subscriber[A], Subscription:

    private val upstream = AtomicReference[Subscription]()
    private val held     = ConcurrentLinkedQueue[A]()
    private val wanted   = AtomicLong(0L)
    private val working  = AtomicInteger(0)

    @volatile private var cancelled = false
    @volatile private var finished  = false
    @volatile private var failure   = Option.empty[Throwable]

    private var asked  = 0L
    private var handed = 0L
    private var window = 0
    private var closed = false

    def onSubscribe(subscription: Subscription): Unit =
      if upstream.compareAndSet(null, subscription)
      then downstream.onSubscribe(this)
      else subscription.cancel()

    def onNext(value: A): Unit =
      if !cancelled
      then
        held.add(value): Unit
        drain()

    def onError(error: Throwable): Unit =
      failure = Some(error)
      finished = true
      drain()
    end onError

    def onComplete(): Unit =
      finished = true
      drain()

    def request(n: Long): Unit =
      if n <= 0
      then
        upstream.get.cancel()
        held.clear()
        onError(IllegalArgumentException(s"a subscriber must request a positive number of elements, got $n"))
      else
        wanted.getAndUpdate(current => if current + n < 0 then Long.MaxValue else current + n): Unit
        drain()

    def cancel(): Unit =
      cancelled = true
      upstream.get.cancel()
      drain()
    end cancel

    private def drain(): Unit =
      if working.getAndIncrement() == 0
      then
        var missed = 1
        while missed != 0 do
          pass()
          missed = working.addAndGet(-missed)
    end drain

    private def pass(): Unit =
      if cancelled
      then held.clear()
      else if !closed
      then
        val demand = wanted.get
        var sent   = 0L
        var more   = true

        while more do
          val ending = finished
          val value  = if sent < demand then held.poll() else null

          if cancelled
          then more = false
          else if value != null
          then
            downstream.onNext(value.asInstanceOf[A])
            sent += 1
          else
            more = false
            if ending && held.isEmpty then close()
        end while

        if sent > 0
        then
          handed += sent
          if demand != Long.MaxValue then wanted.addAndGet(-sent): Unit

        if !closed && !cancelled && !finished && handed == asked && wanted.get > 0
        then
          window = if asked == 0 then first else math.min(most.toLong, window.toLong * 2).toInt
          asked += window
          upstream.get.request(window.toLong)
    end pass

    private def close(): Unit =
      closed = true
      failure match
        case Some(error) => downstream.onError(error)
        case None        => downstream.onComplete()
    end close
