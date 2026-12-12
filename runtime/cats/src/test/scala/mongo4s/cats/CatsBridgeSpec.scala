package mongo4s.cats

import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec

import cats.effect.IO
import org.reactivestreams.{Publisher, Subscriber, Subscription}

import mongo4s.{Effect, ExitCase, RsBridge, RsBridgeConfig, RsBridgeError}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given

object CatsBridgeSpec:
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

final class CatsBridgeSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  import CatsBridgeSpec.{IdlePublisher, ListPublisher, NeverPublisher}

  private val bridge = summon[RsBridge[IO, CatsStream[IO]]]
  private val effect = summon[Effect[IO]]

  "cats RsBridge" should {
    "collect a list" in {
      bridge.list(ListPublisher(List(1, 2, 3))).asserting(_ shouldBe List(1, 2, 3))
    }
    "take the first element" in {
      bridge.one(ListPublisher(List(10, 20))).asserting(_ shouldBe 10)
    }
    "return None for an empty option" in {
      bridge.option(ListPublisher(List.empty[Int])).asserting(_ shouldBe None)
    }
    "drain to unit" in {
      bridge.unit(ListPublisher(List(1, 2))).asserting(_ shouldBe ())
    }
    "expose a stream" in {
      bridge.stream(ListPublisher(List(1, 2, 3))).compile.toList.asserting(_ shouldBe List(1, 2, 3))
    }
    "build each publisher when the effect or stream runs, not when it is defined" in {
      var built  = 0
      val list   = bridge.list { built += 1; ListPublisher(List(1, 2)) }
      val stream = bridge.stream { built += 1; ListPublisher(List(1, 2)) }

      for
        before <- IO(built)
        listed <- list
        all    <- stream.compile.toList
      yield (before, listed, all, built) shouldBe (0, List(1, 2), List(1, 2), 2)
    }
  }

  "a cats stream whose publisher has gone quiet" should {
    def quietly(open: Publisher[Int] => CatsStream[IO][Int])(stop: IO[Unit] => IO[Unit]) =
      val publisher = IdlePublisher(1)

      for
        seen    <- IO.ref(List.empty[Int])
        stopped <- stop(open(publisher).evalMap(n => seen.update(_ :+ n)).compile.drain).timeoutAndForget(5.seconds).attempt
        values  <- seen.get
        freed   <- IO.blocking(publisher.cancelled.await(1, TimeUnit.SECONDS))
      yield (stopped.isRight, values, freed) shouldBe (true, List(1), true)

    def cancelling(running: IO[Unit]): IO[Unit] = running.start.flatMap(fiber => IO.sleep(100.millis) *> fiber.cancel)

    "stop when its fiber is cancelled, rather than at the next element" in quietly(bridge.liveStream(_))(cancelling)

    "stop on a timeout" in quietly(bridge.liveStream(_))(_.timeout(100.millis).voidError)

    "stop on interruptWhen, which ends the stream rather than the fiber" in
      quietly(bridge.liveStream(_).interruptAfter(100.millis))(identity)
  }

  "a cats stream over a finite publisher" should {
    given RsBridgeConfig = RsBridgeConfig.default.withBufferSize(2)
    val small            = summon[RsBridge[IO, CatsStream[IO]]]

    "stop while it waits for the rest of a chunk" in {
      val publisher = IdlePublisher(1, 2, 3)

      for
        fiber <- small.stream(publisher).compile.drain.start
        _     <- IO.blocking(publisher.waiting.await(5, TimeUnit.SECONDS))
        done  <- fiber.cancel.timeoutAndForget(5.seconds).attempt
        freed <- IO.blocking(publisher.cancelled.await(1, TimeUnit.SECONDS))
      yield (done.isRight, freed) shouldBe (true, true)
    }

    "keep whole chunks, with the remainder last" in {
      small.stream(ListPublisher(List(1, 2, 3, 4, 5))).chunks.map(_.toList).compile.toList.asserting(_ shouldBe List(List(1, 2), List(3, 4), List(5)))
    }
  }

  "cats RsBridge with strictSingleResult" should {
    given RsBridgeConfig = RsBridgeConfig.default.withStrictSingleResult
    val strictBridge     = summon[RsBridge[IO, CatsStream[IO]]]

    "fail one with TooManyResults for a 2-element publisher" in {
      strictBridge.one(ListPublisher(List(1, 2))).attempt.asserting(_ shouldBe Left(RsBridgeError.TooManyResults()))
    }
    "fail one with EmptyResult for an empty publisher" in {
      strictBridge.one(ListPublisher(List.empty[Int])).attempt.asserting(_ shouldBe Left(RsBridgeError.EmptyResult()))
    }
  }

  "cats RsBridge with strictSingleResult disabled (default)" should {
    "still return the first element for a 2-element publisher (regression guard)" in {
      bridge.one(ListPublisher(List(1, 2))).asserting(_ shouldBe 1)
    }
  }

  "cats RsBridge with a timeout" should {
    given RsBridgeConfig = RsBridgeConfig.default.withTimeout(50.millis)
    val timeoutBridge    = summon[RsBridge[IO, CatsStream[IO]]]

    "fail with RsBridgeError.Timeout when the publisher never completes" in {
      timeoutBridge.list(NeverPublisher[Int]()).attempt.asserting(_ shouldBe Left(RsBridgeError.Timeout(50.millis)))
    }
  }

  "cats Effect" should {
    "sequence pure/map/flatMap" in {
      val program = effect.flatMap(effect.pure(2))(a => effect.map(effect.pure(3))(_ * a))
      program.asserting(_ shouldBe 6)
    }
    "raise and surface errors" in {
      effect.raiseError[Int](new RuntimeException("boom")).attempt.asserting(_.isLeft shouldBe true)
    }

    "report a body that is canceled to guaranteeCase as Canceled" in {
      for
        seen  <- IO.ref(List.empty[ExitCase])
        _     <- effect.guaranteeCase(IO.never[Int])(exitCase => seen.update(_ :+ exitCase)).timeout(50.millis).attempt
        ended <- seen.get
      yield ended shouldBe List(ExitCase.Canceled)
    }
  }
