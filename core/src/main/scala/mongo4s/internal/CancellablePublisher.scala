package mongo4s.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import org.reactivestreams.{Publisher, Subscriber, Subscription}

private[mongo4s] final class CancellablePublisher[A](source: Publisher[A]) extends Publisher[A]:

  private val subscribed = AtomicReference[Subscription]()
  private val cancelled  = AtomicBoolean(false)

  def subscribe(downstream: Subscriber[? >: A]): Unit =
    source.subscribe(
      new Subscriber[A]:
        def onSubscribe(subscription: Subscription): Unit =
          subscribed.set(subscription)
          downstream.onSubscribe(subscription)
          if cancelled.get then subscription.cancel()
        end onSubscribe

        def onNext(value: A): Unit          = downstream.onNext(value)
        def onError(error: Throwable): Unit = downstream.onError(error)
        def onComplete(): Unit              = downstream.onComplete()
    )

  def cancel(): Unit =
    cancelled.set(true)
    Option(subscribed.get).foreach(_.cancel())
