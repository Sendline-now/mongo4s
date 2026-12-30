package mongo4s.internal

import java.util.concurrent.ExecutionException
import java.util.concurrent.atomic.AtomicBoolean

import org.reactivestreams.Subscription
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

object ChunkPullSpec:
  final class Demand extends Subscription:
    var requests: List[Long]   = Nil
    val cancelled              = AtomicBoolean(false)
    def request(n: Long): Unit = requests = requests :+ n
    def cancel(): Unit         = cancelled.set(true)

final class ChunkPullSpec extends AnyWordSpec, Matchers:
  import ChunkPullSpec.Demand

  private def subscribed(whole: Boolean): (ChunkPull[Int], Demand) =
    val pull   = ChunkPull[Int](4, whole)
    val demand = Demand()
    pull.onSubscribe(demand)
    (pull, demand)

  "a pull of a stream that ends" should {
    "answer with whole chunks, then the rest, then the end" in {
      val (pull, demand) = subscribed(whole = true)

      demand.requests shouldBe Nil
      val first = pull.next()
      (1 to 3).foreach(pull.onNext)
      first.isDone shouldBe false
      pull.onNext(4)
      first.get shouldBe Some(Vector(1, 2, 3, 4))

      val second = pull.next()
      pull.onNext(5)
      pull.onComplete()
      second.get shouldBe Some(Vector(5))
      pull.next().get shouldBe None
      demand.requests shouldBe List(4L, 4L)
    }
  }

  "a pull of a live stream" should {
    "answer with what is there, and never ask for more than it can hold" in {
      val (pull, demand) = subscribed(whole = false)

      val first = pull.next()
      pull.onNext(1)
      first.get shouldBe Some(Vector(1))
      (2 to 3).foreach(pull.onNext)
      pull.next().get shouldBe Some(Vector(2, 3))

      val third = pull.next()
      demand.requests shouldBe List(4L, 3L)
      (4 to 7).foreach(pull.onNext)
      third.get shouldBe Some(Vector(4))
      pull.next().get shouldBe Some(Vector(5, 6, 7))
    }
  }

  "a pull" should {
    "wait for a subscription that comes late" in {
      val pull   = ChunkPull[Int](4, whole = true)
      val demand = Demand()
      val first  = pull.next()

      pull.onSubscribe(demand)
      demand.requests shouldBe List(4L)
      (1 to 4).foreach(pull.onNext)
      first.get shouldBe Some(Vector(1, 2, 3, 4))
    }

    "hand over what came before an error, then the error" in {
      val boom      = IllegalStateException("boom")
      val (pull, _) = subscribed(whole = true)
      val first     = pull.next()

      pull.onNext(1)
      pull.onError(boom)
      first.get shouldBe Some(Vector(1))
      intercept[ExecutionException](pull.next().get).getCause shouldBe boom
    }

    "cancel a publisher that sends more than was asked" in {
      val (pull, demand) = subscribed(whole = true)
      pull.onNext(1)

      demand.cancelled.get shouldBe true
      intercept[ExecutionException](pull.next().get).getCause.getMessage should include("nobody had requested")
    }

    "cancel a subscription that comes after it was canceled" in {
      val pull   = ChunkPull[Int](4, whole = true)
      val demand = Demand()

      pull.cancel()
      pull.onSubscribe(demand)
      demand.cancelled.get shouldBe true
    }
  }
