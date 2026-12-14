package mongo4s.zio

import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import zio.{Exit, FiberId, Promise, Runtime, Task, Unsafe, ZIO}
import org.reactivestreams.{Publisher, Subscriber, Subscription}

import mongo4s.{Effect, ExitCase, RsBridge, RsBridgeConfig, RsBridgeError}

import scala.concurrent.duration.given
import mongo4s.zio.ZioInstances.given

object ZioBridgeSpec:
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

  final class NeverPublisher[A]() extends Publisher[A]:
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

  final class InterruptingPublisher[A] extends Publisher[A]:
    val cancelled: CountDownLatch       = CountDownLatch(1)
    @volatile var interrupt: () => Unit = () => ()

    def subscribe(subscriber: Subscriber[? >: A]): Unit =
      subscriber.onSubscribe(
        new Subscription:
          def request(n: Long): Unit = interrupt()
          def cancel(): Unit         = cancelled.countDown()
      )

final class ZioBridgeSpec extends AnyWordSpec, Matchers:
  import ZioBridgeSpec.{IdlePublisher, InterruptingPublisher, ListPublisher, NeverPublisher}

  private val bridge = summon[RsBridge[Task, ZioStream]]
  private val effect = summon[Effect[Task]]

  private def run[A](task: Task[A]): A =
    Unsafe.unsafe(unsafe ?=> Runtime.default.unsafe.run(task).getOrThrow())

  "zio RsBridge" should {
    "collect a list" in {
      run(bridge.list(ListPublisher(List(1, 2, 3)))) shouldBe List(1, 2, 3)
    }
    "take the first element" in {
      run(bridge.one(ListPublisher(List(10, 20)))) shouldBe 10
    }
    "return None for an empty option" in {
      run(bridge.option(ListPublisher(List.empty[Int]))) shouldBe None
    }
    "drain to unit" in {
      run(bridge.unit(ListPublisher(List(1, 2)))) shouldBe ()
    }
    "expose a stream" in {
      run(bridge.stream(ListPublisher(List(1, 2, 3))).runCollect).toList shouldBe List(1, 2, 3)
    }
    "build each publisher when the effect or stream runs, not when it is defined" in {
      var built  = 0
      val list   = bridge.list { built += 1; ListPublisher(List(1, 2)) }
      val stream = bridge.stream { built += 1; ListPublisher(List(1, 2)) }

      built shouldBe 0
      run(list) shouldBe List(1, 2)
      run(stream.runCollect).toList shouldBe List(1, 2)
      built shouldBe 2
    }
  }

  "a zio stream whose publisher has gone quiet" should {
    "stop when its fiber is interrupted, rather than at the next element" in {
      val publisher = IdlePublisher(1)

      val stopped = run(
        for
          fiber <- bridge.liveStream(publisher).runDrain.fork
          _     <- ZIO.sleep(zio.Duration.fromMillis(100))
          ended <- fiber.interrupt.disconnect.timeout(zio.Duration.fromMillis(5000))
        yield ended.isDefined
      )

      (stopped, publisher.cancelled.await(1, TimeUnit.SECONDS)) shouldBe (true, true)
    }
  }

  "a zio operation that waits for a server which does not answer" should {
    "stop when its fiber is interrupted, and cancel the subscription" in {
      val operations = List[Publisher[Int] => Task[Any]](bridge.one(_), bridge.option(_), bridge.list(_), bridge.unit(_))

      operations.foreach { operation =>
        val publisher = IdlePublisher[Int]()

        val stopped = run(
          for
            fiber <- operation(publisher).fork
            _     <- ZIO.attemptBlocking(publisher.waiting.await(5, TimeUnit.SECONDS))
            ended <- fiber.interrupt.disconnect.timeout(zio.Duration.fromMillis(5000))
          yield ended.exists(_.isInterrupted)
        )

        (stopped, publisher.cancelled.await(1, TimeUnit.SECONDS)) shouldBe (true, true)
      }
    }

    "cancel the subscription even when the interruption lands while it is being made" in {
      val operations = List[Publisher[Int] => Task[Any]](bridge.one(_), bridge.option(_), bridge.list(_), bridge.unit(_))

      operations.foreach { operation =>
        val publisher = InterruptingPublisher[Int]()

        val stopped = run(
          for
            ready <- Promise.make[Nothing, Unit]
            fiber <- (ready.await *> operation(publisher)).fork
            _     <- ZIO.succeed { publisher.interrupt = () => run(fiber.interruptAsFork(FiberId.None)) }
            _     <- ready.succeed(())
            exit  <- fiber.await
          yield exit.isInterrupted
        )

        (stopped, publisher.cancelled.await(1, TimeUnit.SECONDS)) shouldBe (true, true)
      }
    }

    "fail, not die, when the publisher cannot be built" in {
      val boom = IllegalArgumentException("boom")

      run(bridge.one[Int](throw boom).either) shouldBe Left(boom)
      run(bridge.unit[Int](throw boom).either) shouldBe Left(boom)
    }
  }

  "zio RsBridge with strictSingleResult" should {
    given RsBridgeConfig = RsBridgeConfig.default.withStrictSingleResult
    val strictBridge     = summon[RsBridge[Task, ZioStream]]

    "fail one with TooManyResults for a 2-element publisher" in {
      run(strictBridge.one(ListPublisher(List(1, 2))).either) shouldBe Left(RsBridgeError.TooManyResults())
    }
    "fail one with EmptyResult for an empty publisher" in {
      run(strictBridge.one(ListPublisher(List.empty[Int])).either) shouldBe Left(RsBridgeError.EmptyResult())
    }
  }

  "zio RsBridge with strictSingleResult disabled (default)" should {
    "still return the first element for a 2-element publisher (regression guard)" in {
      run(bridge.one(ListPublisher(List(1, 2)))) shouldBe 1
    }
  }

  "zio RsBridge with a timeout" should {
    given RsBridgeConfig = RsBridgeConfig.default.withTimeout(50.millis)
    val timeoutBridge    = summon[RsBridge[Task, ZioStream]]

    "fail with RsBridgeError.Timeout when the publisher never completes" in {
      run(timeoutBridge.list(NeverPublisher[Int]()).either) shouldBe Left(RsBridgeError.Timeout(50.millis))
    }
  }

  "zio Effect" should {
    "sequence pure/map/flatMap" in {
      run(effect.flatMap(effect.pure(2))(a => effect.map(effect.pure(3))(_ * a))) shouldBe 6
    }
    "raise and surface errors" in {
      run(effect.raiseError[Int](new RuntimeException("boom")).either).isLeft shouldBe true
    }

    "fail, not die, when a function given to flatMap or suspend throws, so ZIO's own either sees it" in {
      val boom = IllegalStateException("boom")

      run(effect.map(effect.pure(1))(_ => throw boom).either) shouldBe Left(boom)
      run(effect.flatMap(effect.pure(1))(_ => throw boom).either) shouldBe Left(boom)
      run(effect.suspend[Int](throw boom).either) shouldBe Left(boom)
    }

    "leave a defect a defect, rather than recover it as an error" in {
      val boom = IllegalStateException("boom")

      run(effect.attempt(ZIO.die(boom)).exit) match
        case Exit.Failure(cause) => cause.dieOption shouldBe Some(boom)
        case other               => fail(s"expected the defect to pass through attempt, got $other")
    }

    "still show a finalizer the defect, so a transaction rolls back on it" in {
      val boom = IllegalStateException("boom")
      var seen = Option.empty[ExitCase]

      run(effect.guaranteeCase(ZIO.die(boom))(exitCase => ZIO.succeed { seen = Some(exitCase) }).exit)

      seen shouldBe Some(ExitCase.Errored(boom))
    }

    "report a body that is interrupted to guaranteeCase as Canceled" in {
      var seen = List.empty[ExitCase]

      run(effect.guaranteeCase(ZIO.never)(exitCase => ZIO.succeed { seen = seen :+ exitCase }).timeout(zio.Duration.fromMillis(50)))

      seen shouldBe List(ExitCase.Canceled)
    }
  }
