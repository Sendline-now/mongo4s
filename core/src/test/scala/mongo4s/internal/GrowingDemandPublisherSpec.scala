package mongo4s.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{ConcurrentLinkedQueue, Executors, LinkedBlockingQueue, TimeUnit}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import org.reactivestreams.{Publisher, Subscriber, Subscription}

import scala.jdk.CollectionConverters.given

final class GrowingDemandPublisherSpec extends AnyWordSpec, Matchers:
  import GrowingDemandPublisherSpec.{Feed, Sink, ThreadedFeed}

  private def wired(first: Int, most: Int): (Feed[Int], Sink[Int]) =
    val feed = Feed[Int]()
    val sink = Sink[Int]()

    GrowingDemandPublisher(feed, first, most).subscribe(sink)
    (feed, sink)
  end wired

  "GrowingDemandPublisher" should {

    "ask for the first buffer, then for twice as much each time the last was taken whole, up to the most" in {
      val (feed, sink) = wired(2, 8)

      sink.request(100)
      feed.requests shouldBe List(2L)

      feed.push(1, 2)
      feed.requests shouldBe List(2L, 4L)

      feed.push(3, 4, 5, 6)
      feed.requests shouldBe List(2L, 4L, 8L)

      feed.push(7 to 14*)
      feed.requests shouldBe List(2L, 4L, 8L, 8L)
      sink.received shouldBe (1 to 14).toList
    }

    "ask for no more while an element it holds is unclaimed, or while nobody wants one" in {
      val (feed, sink) = wired(2, 8)

      sink.request(1)
      feed.push(1, 2)
      sink.received shouldBe List(1)
      feed.requests shouldBe List(2L)

      sink.request(1)
      sink.received shouldBe List(1, 2)
      feed.requests shouldBe List(2L)

      sink.request(1)
      feed.requests shouldBe List(2L, 4L)
    }

    "ask for nothing before its subscriber does" in {
      val (feed, sink) = wired(2, 8)

      feed.requests shouldBe Nil
      sink.received shouldBe Nil
    }

    "complete after the last element it holds, and not before" in {
      val (feed, sink) = wired(4, 8)

      sink.request(1)
      feed.push(1, 2)
      feed.complete()
      sink.ended shouldBe None

      sink.request(1)
      sink.received shouldBe List(1, 2)
      sink.ended shouldBe Some(None)
    }

    "complete a source that had nothing, without being asked for an element" in {
      val (feed, sink) = wired(4, 8)

      feed.complete()
      sink.ended shouldBe Some(None)
    }

    "pass a failure on after the elements that came before it" in {
      val (feed, sink) = wired(4, 8)
      val down         = RuntimeException("cursor lost")

      sink.request(1)
      feed.push(1, 2)
      feed.fail(down)
      sink.ended shouldBe None

      sink.request(5)
      sink.received shouldBe List(1, 2)
      sink.ended shouldBe Some(Some(down))
    }

    "cancel the source and hand on nothing after its subscriber cancels" in {
      val (feed, sink) = wired(4, 8)

      sink.request(1)
      feed.push(1, 2)
      sink.cancel()
      sink.request(5)
      feed.push(3)

      feed.cancelled shouldBe true
      sink.received shouldBe List(1)
      sink.ended shouldBe None
    }

    "cancel the source and fail a subscriber that asks for no elements at all" in {
      val (feed, sink) = wired(4, 8)

      sink.request(0)

      feed.cancelled shouldBe true
      sink.ended.flatten.map(_.getClass) shouldBe Some(classOf[IllegalArgumentException])
    }

    "ask for one fixed size when the first buffer is also the most" in {
      val (feed, sink) = wired(3, 3)

      sink.request(100)
      feed.push(1, 2, 3)
      feed.push(4, 5, 6)

      feed.requests shouldBe List(3L, 3L, 3L)
    }

    "lose nothing and keep the order when the source and the subscriber each run on a thread of their own" in {
      val total = 200000
      val feed  = ThreadedFeed(total)
      val taken = LinkedBlockingQueue[Int]()
      val ended = AtomicBoolean(false)
      val held  = AtomicReference[Subscription]()

      GrowingDemandPublisher(feed, 16, 1024).subscribe {
        new Subscriber[Int]:
          def onSubscribe(subscription: Subscription): Unit = held.set(subscription)
          def onNext(value: Int): Unit                      = taken.put(value)
          def onError(error: Throwable): Unit               = ended.set(true)
          def onComplete(): Unit                            = ended.set(true)
      }

      try
        val received = List.newBuilder[Int]
        var count    = 0
        var step     = 1

        while count < total do
          val asking = math.min(step, total - count)
          held.get.request(asking.toLong)
          (0 until asking).foreach(_ => received += taken.poll(20, TimeUnit.SECONDS))
          count += asking
          step = step % 700 + 37
        end while

        received.result() shouldBe (0 until total).toList
        feed.requests.take(8) shouldBe List(16L, 32L, 64L, 128L, 256L, 512L, 1024L, 1024L)
        feed.requests.sum shouldBe >=(total.toLong)
        feed.mostAhead should be <= 1024
      finally feed.close()
      end try
    }
  }

object GrowingDemandPublisherSpec:

  final class Feed[A] extends Publisher[A]:
    private val subscriber = AtomicReference[Subscriber[? >: A]]()
    private val asked      = ConcurrentLinkedQueue[Long]()
    private val stopped    = AtomicBoolean(false)

    def subscribe(downstream: Subscriber[? >: A]): Unit =
      subscriber.set(downstream)
      downstream.onSubscribe {
        new Subscription:
          def request(n: Long): Unit = asked.add(n): Unit
          def cancel(): Unit         = stopped.set(true)
      }
    end subscribe

    def push(values: A*): Unit       = values.foreach(value => subscriber.get.onNext(value))
    def complete(): Unit             = subscriber.get.onComplete()
    def fail(error: Throwable): Unit = subscriber.get.onError(error)

    def requests: List[Long] = asked.asScala.toList
    def cancelled: Boolean   = stopped.get

  final class Sink[A] extends Subscriber[A]:
    private val subscription = AtomicReference[Subscription]()
    private val elements     = ConcurrentLinkedQueue[A]()
    private val ending       = AtomicReference(Option.empty[Option[Throwable]])

    def onSubscribe(incoming: Subscription): Unit = subscription.set(incoming)
    def onNext(value: A): Unit                    = elements.add(value): Unit
    def onError(error: Throwable): Unit           = ending.set(Some(Some(error)))
    def onComplete(): Unit                        = ending.set(Some(None))

    def request(n: Long): Unit = subscription.get.request(n)
    def cancel(): Unit         = subscription.get.cancel()

    def received: List[A]                = elements.asScala.toList
    def ended: Option[Option[Throwable]] = ending.get

  final class ThreadedFeed(total: Int) extends Publisher[Int]:
    private val driver  = Executors.newSingleThreadExecutor()
    private val asked   = ConcurrentLinkedQueue[Long]()
    private val sent    = AtomicInteger(0)
    private val pending = AtomicInteger(0)
    private val ahead   = AtomicInteger(0)

    def subscribe(downstream: Subscriber[? >: Int]): Unit =
      downstream.onSubscribe {
        new Subscription:
          def request(n: Long): Unit =
            asked.add(n)
            ahead.accumulateAndGet(pending.addAndGet(n.toInt), math.max): Unit
            driver.execute { () =>
              var left = n
              while left > 0 && sent.get < total do
                pending.decrementAndGet()
                downstream.onNext(sent.getAndIncrement())
                left -= 1
              if sent.get == total && left > 0 then downstream.onComplete()
            }
          end request

          def cancel(): Unit = ()
      }

    def requests: List[Long] = asked.asScala.toList
    def mostAhead: Int       = ahead.get
    def close(): Unit        = driver.shutdownNow(): Unit
