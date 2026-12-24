package mongo4s.internal

import org.reactivestreams.{Publisher, Subscriber, Subscription}

private[mongo4s] final class ScopedPublisher[A](source: Publisher[A], scope: TransactionScope) extends Publisher[A]:

  def subscribe(downstream: Subscriber[? >: A]): Unit =
    if scope.enter()
    then
      var subscribed = false
      try
        source.subscribe(ScopedPublisher.Scoped[A](downstream, scope))
        subscribed = true
      finally if !subscribed then scope.leave()
    else
      downstream.onSubscribe(ScopedPublisher.Refused)
      downstream.onError(IllegalStateException("The transaction is being rolled back, so nothing more can run in it"))

private[mongo4s] object ScopedPublisher:

  private object Refused extends Subscription:
    def request(n: Long): Unit = ()
    def cancel(): Unit         = ()

  private final class Scoped[A](downstream: Subscriber[? >: A], scope: TransactionScope) extends Subscriber[A], Subscription:
    private var upstream: Subscription = Refused
    private var awaited                = 0L
    private var answered               = false
    private var canceled               = false
    private var left                   = false

    def onSubscribe(subscription: Subscription): Unit =
      upstream = subscription
      downstream.onSubscribe(this)

    def request(n: Long): Unit =
      val wanted = synchronized {
        if !canceled then awaited = if awaited + n < 0 then Long.MaxValue else awaited + n
        !canceled
      }
      if wanted then upstream.request(n)

    def onNext(value: A): Unit =
      val abandoned = synchronized {
        answered = true
        if awaited != Long.MaxValue then awaited -= 1
        canceled
      }
      if abandoned
      then stop()
      else downstream.onNext(value)
    end onNext

    def onError(error: Throwable): Unit =
      leave()
      if !synchronized(canceled) then downstream.onError(error)

    def onComplete(): Unit =
      leave()
      if !synchronized(canceled) then downstream.onComplete()

    def cancel(): Unit =
      val (first, idle, unasked) = synchronized {
        val first = !canceled
        canceled = true
        (first, answered && awaited == 0, awaited == 0)
      }
      if first
      then
        if idle
        then stop()
        else if unasked then upstream.request(1)
    end cancel

    private def stop(): Unit =
      upstream.cancel()
      leave()

    private def leave(): Unit =
      val first = synchronized {
        val first = !left
        left = true
        first
      }
      if first then scope.leave()
    end leave
