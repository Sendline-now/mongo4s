package mongo4s.ox

import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.TimeoutException

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import ox.{forkCancellable, supervised, timeout}
import org.reactivestreams.{Publisher, Subscriber, Subscription}

import mongo4s.{Effect, RsBridge, RsBridgeConfig, RsBridgeError}

import mongo4s.ox.OxInstances.given
import scala.concurrent.duration.given

object OxBridgeSpec:
  final class ListPublisher[A](items: List[A]) extends Publisher[A]:
    def subscribe(subscriber: Subscriber[? >: A]): Unit =
      var index     = 0
      var cancelled = false
      subscriber.onSubscribe(
        new Subscription:
          def request(n: Long): Unit =
            var remaining = n
            while remaining > 0 && index < items.size && !cancelled do
              subscriber.onNext(items(index))
              index += 1
              remaining -= 1
            if index >= items.size && !cancelled then subscriber.onComplete()
          def cancel(): Unit         = cancelled = true
      )

  final class NeverPublisher[A] extends Publisher[A]:
    def subscribe(subscriber: Subscriber[? >: A]): Unit =
      subscriber.onSubscribe(
        new Subscription:
          def request(n: Long): Unit = ()
          def cancel(): Unit         = ()
      )

  final class IdlePublisher[A](first: A*) extends Publisher[A]:
    val cancelled: CountDownLatch = CountDownLatch(1)
    val waiting: CountDownLatch   = CountDownLatch(1)

    def subscribe(subscriber: Subscriber[? >: A]): Unit =
      var left = first.toList
      subscriber.onSubscribe(
        new Subscription:
          def request(n: Long): Unit =
            val (now, later) = left.splitAt(n.min(Int.MaxValue.toLong).toInt)
            left = later
            now.foreach(subscriber.onNext)
            if now.size < n then waiting.countDown()
          def cancel(): Unit         = cancelled.countDown()
      )

final class OxBridgeSpec extends AnyWordSpec, Matchers:
  import OxBridgeSpec.{IdlePublisher, ListPublisher, NeverPublisher}

  private val bridge = summon[RsBridge[Direct, DirectFlow]]
  private val effect = summon[Effect[Direct]]

  "ox RsBridge" should {
    "collect a list" in {
      supervised(bridge.list(ListPublisher(List(1, 2, 3)))) shouldBe List(1, 2, 3)
    }
    "take the first element" in {
      supervised(bridge.one(ListPublisher(List(10, 20)))) shouldBe 10
    }
    "return None for an empty option" in {
      supervised(bridge.option(ListPublisher(List.empty[Int]))) shouldBe None
    }
    "drain to unit" in {
      supervised(bridge.unit(ListPublisher(List(1, 2)))) shouldBe ()
    }
    "expose a stream" in {
      supervised(bridge.stream(ListPublisher(List(1, 2, 3))).runToList()) shouldBe List(1, 2, 3)
    }
    "run an operation where it is written, and a stream each time it is read" in {
      var built = 0

      supervised {
        val list   = bridge.list { built += 1; ListPublisher(List(1, 2)) }
        val before = built
        val stream = bridge.stream { built += 1; ListPublisher(List(3, 4)) }
        val opened = built

        (list, before, opened, stream.runToList(), stream.runToList(), built)
      } shouldBe (List(1, 2), 1, 1, List(3, 4), List(3, 4), 3)
    }
  }

  "an ox flow whose publisher has gone quiet" should {
    "stop when its fork is cancelled, rather than at the next element" in {
      val publisher = IdlePublisher(1)

      supervised {
        val fork = forkCancellable(bridge.liveStream(publisher).runDrain())
        publisher.waiting.await(5, TimeUnit.SECONDS) shouldBe true
        fork.cancel().left.map(_.getClass) shouldBe Left(classOf[InterruptedException])
      }

      publisher.cancelled.getCount shouldBe 0
    }

    "stop at an ox timeout" in {
      val publisher = IdlePublisher(1)

      a[TimeoutException] should be thrownBy supervised(timeout(100.millis)(bridge.liveStream(publisher).runDrain()))

      publisher.cancelled.getCount shouldBe 0
    }
  }

  "ox RsBridge with strictSingleResult" should {
    given RsBridgeConfig = RsBridgeConfig.default.withStrictSingleResult
    val strictBridge     = summon[RsBridge[Direct, DirectFlow]]

    "fail one with TooManyResults for a 2-element publisher" in {
      intercept[RsBridgeError.TooManyResults](supervised(strictBridge.one(ListPublisher(List(1, 2))))) shouldBe RsBridgeError.TooManyResults()
    }
    "fail one with EmptyResult for an empty publisher" in {
      intercept[RsBridgeError.EmptyResult](supervised(strictBridge.one(ListPublisher(List.empty[Int])))) shouldBe RsBridgeError.EmptyResult()
    }
  }

  "ox RsBridge with a timeout" should {
    given RsBridgeConfig = RsBridgeConfig.default.withTimeout(50.millis)
    val timeoutBridge    = summon[RsBridge[Direct, DirectFlow]]

    "fail with RsBridgeError.Timeout when the publisher never completes" in {
      intercept[RsBridgeError.Timeout](supervised(timeoutBridge.list(NeverPublisher[Int]()))) shouldBe RsBridgeError.Timeout(50.millis)
    }
  }

  "ox Effect" should {
    "sequence pure/map/flatMap" in {
      supervised(effect.flatMap(effect.pure(2))(a => effect.map(effect.pure(3))(_ * a))) shouldBe 6
    }
    "raise and surface errors" in {
      assertThrows[RuntimeException](supervised(effect.raiseError[Int](new RuntimeException("boom"))))
    }
  }
