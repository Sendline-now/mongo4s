package mongo4s.repositories

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import cats.syntax.all.*
import cats.effect.IO
import cats.effect.unsafe.implicits.given

import mongo4s.testkit.FakeLeases

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given

final class FakeLeasesSpec extends AnyWordSpec, Matchers:

  private final class Clock:
    private val now = AtomicReference(Instant.parse("2026-12-03T10:00:00Z"))

    def apply(): Instant = now.get

    def advance(by: FiniteDuration): Unit =
      now.updateAndGet(_.plusMillis(by.toMillis)): Unit

  private def leases: (Clock, FakeLeases[IO]) =
    val clock = Clock()
    (clock, FakeLeases.withClock[IO](() => clock()))

  "a fake lease" should {
    "go to the first owner, with token one, and to nobody else while it lasts" in {
      val (clock, fake) = leases

      val first = fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync()
      first shouldBe Some(Lease("digest", "pod-a", 1L, clock().plusSeconds(30)))
      fake.acquire("digest", "pod-b", 30.seconds).unsafeRunSync() shouldBe None
      fake.current("digest").unsafeRunSync() shouldBe first
    }

    "extend for the same owner without a new token" in {
      val (clock, fake) = leases
      fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync()
      clock.advance(10.seconds)

      fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync() shouldBe Some(Lease("digest", "pod-a", 1L, clock().plusSeconds(30)))
    }

    "pass to another owner with the next token once it expires" in {
      val (clock, fake) = leases
      fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync()
      clock.advance(30.seconds)

      fake.current("digest").unsafeRunSync() shouldBe None
      fake.acquire("digest", "pod-b", 30.seconds).unsafeRunSync().map(_.token) shouldBe Some(2L)
    }

    "renew only for the holder of that token" in {
      val (clock, fake) = leases
      val stale         = fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync().get
      clock.advance(31.seconds)
      val taken         = fake.acquire("digest", "pod-b", 30.seconds).unsafeRunSync().get

      fake.renew(stale, 30.seconds).unsafeRunSync() shouldBe None
      clock.advance(5.seconds)
      fake.renew(taken, 30.seconds).unsafeRunSync() shouldBe Some(taken.copy(expiresAt = clock().plusSeconds(30)))
    }

    "free the lease on release, so the next owner takes it at once with the next token" in {
      val (_, fake) = leases
      val held      = fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync().get

      fake.release(held).unsafeRunSync() shouldBe true
      fake.release(held.copy(owner = "pod-b")).unsafeRunSync() shouldBe false
      fake.acquire("digest", "pod-b", 30.seconds).unsafeRunSync().map(_.token) shouldBe Some(2L)
    }

    "not be renewed or released again once released" in {
      val (_, fake) = leases
      val held      = fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync().get
      fake.release(held).unsafeRunSync()

      fake.renew(held, 30.seconds).unsafeRunSync() shouldBe None
      fake.release(held).unsafeRunSync() shouldBe false
      fake.acquire("digest", "pod-b", 30.seconds).unsafeRunSync().map(_.owner) shouldBe Some("pod-b")
    }

    "get a new token when the same owner takes it again after it expired, out of reach of the old one" in {
      val (clock, fake) = leases
      val old           = fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync().get
      clock.advance(30.seconds)

      fake.renew(old, 30.seconds).unsafeRunSync() shouldBe None
      fake.acquire("digest", "pod-a", 30.seconds).unsafeRunSync().map(_.token) shouldBe Some(2L)
      fake.release(old).unsafeRunSync() shouldBe false
      fake.acquire("digest", "pod-b", 30.seconds).unsafeRunSync() shouldBe None
    }

    "hand one lease to exactly one of many owners racing for it" in {
      val (_, fake) = leases

      val granted = (1 to 50).toList.parTraverse(i => fake.acquire("digest", s"pod-$i", 30.seconds)).unsafeRunSync()

      granted.flatten.map(_.token) shouldBe List(1L)
    }

    "refuse a ttl below a millisecond" in {
      val (_, fake) = leases

      an[IllegalArgumentException] should be thrownBy fake.acquire("digest", "pod-a", 0.seconds).unsafeRunSync()
    }
  }
