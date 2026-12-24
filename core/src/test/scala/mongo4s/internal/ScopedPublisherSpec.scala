package mongo4s.internal

import scala.collection.mutable.ListBuffer

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import org.reactivestreams.{Publisher, Subscriber, Subscription}

final class ScopedPublisherSpec extends AnyWordSpec, Matchers:

  final private class Source extends Publisher[Int], Subscription:
    var downstream: Option[Subscriber[? >: Int]] = None
    var requested: Long                          = 0
    var canceled: Boolean                        = false

    def subscribe(subscriber: Subscriber[? >: Int]): Unit =
      downstream = Some(subscriber)
      subscriber.onSubscribe(this)

    def request(n: Long): Unit = requested += n
    def cancel(): Unit         = canceled = true

    def emit(value: Int): Unit = downstream.foreach(_.onNext(value))
    def complete(): Unit       = downstream.foreach(_.onComplete())
    def fail(): Unit           = downstream.foreach(_.onError(RuntimeException("failed")))
  end Source

  final private class Reader(demand: Long) extends Subscriber[Int]:
    val signals: ListBuffer[String] = ListBuffer.empty
    var subscription: Subscription  = null

    def onSubscribe(s: Subscription): Unit =
      subscription = s
      if demand > 0 then s.request(demand)

    def onNext(value: Int): Unit        = signals += s"next $value": Unit
    def onError(error: Throwable): Unit = signals += "error": Unit
    def onComplete(): Unit              = signals += "complete": Unit
  end Reader

  private def reading(demand: Long): (TransactionScope, Source, Reader) =
    val scope  = TransactionScope()
    val source = Source()
    val reader = Reader(demand)
    ScopedPublisher(source, scope).subscribe(reader)
    (scope, source, reader)

  "ScopedPublisher" should {

    "pass everything through and leave the scope settled" in {
      val (scope, source, reader) = reading(demand = 2)
      source.emit(1)
      source.complete()

      reader.signals.toList shouldBe List("next 1", "complete")
      scope.settle().isDone shouldBe true
    }

    "keep the scope waiting for a canceled operation until the driver is done with it" in {
      val (scope, source, reader) = reading(demand = 1)
      reader.subscription.cancel()
      val settled                 = scope.settle()

      source.canceled shouldBe false
      settled.isDone shouldBe false

      source.emit(1)
      source.canceled shouldBe true
      settled.isDone shouldBe true
      reader.signals.toList shouldBe Nil
    }

    "settle when a canceled operation fails, without a word to who canceled it" in {
      val (scope, source, reader) = reading(demand = 1)
      reader.subscription.cancel()
      source.fail()

      scope.settle().isDone shouldBe true
      reader.signals.toList shouldBe Nil
    }

    "ask for the answer of an operation canceled before anything was requested" in {
      val (scope, source, reader) = reading(demand = 0)
      reader.subscription.cancel()

      source.requested shouldBe 1
      scope.settle().isDone shouldBe false
      source.complete()
      scope.settle().isDone shouldBe true
    }

    "close a cursor at once when no batch is on its way" in {
      val (scope, source, reader) = reading(demand = 1)
      source.emit(1)
      reader.subscription.cancel()

      source.canceled shouldBe true
      scope.settle().isDone shouldBe true
    }

    "refuse to start anything once the scope is settling" in {
      val scope  = TransactionScope()
      val source = Source()
      val reader = Reader(1)
      scope.settle(): Unit
      ScopedPublisher(source, scope).subscribe(reader)

      source.downstream shouldBe None
      reader.signals.toList shouldBe List("error")
    }
  }
