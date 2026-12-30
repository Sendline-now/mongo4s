package mongo4s.repositories

import java.time.Instant
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration.FiniteDuration

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import mongo4s.Effect
import mongo4s.testkit.FakeLeases

import scala.concurrent.duration.given

object LeaseHoldBackendSpec:

  def steadyLeases[F[*]](using Effect[F]): FakeLeases[F] =
    FakeLeases.withClock[F](() => Instant.ofEpochSecond(0, System.nanoTime()))

  final class Renewing[F[*]](leases: Leases[F], outcome: (Lease, FiniteDuration) => F[Option[Lease]]) extends Leases[F]:
    val renewals = AtomicInteger(0)

    def acquire(name: String, owner: String, ttl: FiniteDuration): F[Option[Lease]] = leases.acquire(name, owner, ttl)
    def release(lease: Lease): F[Boolean]                                           = leases.release(lease)
    def current(name: String): F[Option[Lease]]                                     = leases.current(name)

    def renew(lease: Lease, ttl: FiniteDuration): F[Option[Lease]] =
      renewals.incrementAndGet(): Unit
      outcome(lease, ttl)

trait LeaseHoldBackendSpec[F[*]] extends AnyWordSpec, Matchers:
  import LeaseHoldBackendSpec.{Renewing, steadyLeases}

  protected def effectInstance: Effect[F]

  protected def run[A](fa: F[A]): A

  private given Effect[F]  = effectInstance
  private def F: Effect[F] = effectInstance

  private def finishing(after: FiniteDuration, flag: AtomicBoolean): F[Unit] =
    F.flatMap(F.sleep(after))(_ => F.delay(flag.set(true)))

  private def eventually(condition: => Boolean): Boolean =
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
    while !condition && System.nanoTime() < deadline do Thread.sleep(20)
    condition

  "holding a lease" should {
    "give the job its lease, return what it returned, and free the lease" in {
      val leases = steadyLeases[F]

      run(leases.hold("digest", "pod-a", 30.seconds)(lease => F.pure((lease.owner, lease.token)))) shouldBe Some(("pod-a", 1L))
      run(leases.current("digest")) shouldBe None
    }

    "run nothing while somebody else holds it" in {
      val leases = steadyLeases[F]
      val ran    = AtomicBoolean(false)
      run(leases.acquire("digest", "pod-b", 30.seconds)): Unit

      run(leases.hold("digest", "pod-a", 30.seconds)(_ => F.delay(ran.set(true)))) shouldBe None
      ran.get shouldBe false
      run(leases.current("digest")).map(_.owner) shouldBe Some("pod-b")
    }

    "not start the job when the answer to acquire comes after the ttl" in {
      val fake = steadyLeases[F]
      val late = new Leases[F]:
        def renew(lease: Lease, ttl: FiniteDuration): F[Option[Lease]] = fake.renew(lease, ttl)
        def release(lease: Lease): F[Boolean]                          = fake.release(lease)
        def current(name: String): F[Option[Lease]]                    = fake.current(name)

        def acquire(name: String, owner: String, ttl: FiniteDuration): F[Option[Lease]] =
          F.flatMap(fake.acquire(name, owner, ttl)) { granted =>
            F.flatMap(F.sleep(ttl * 2))(_ => F.map(fake.acquire(name, "pod-b", 30.seconds))(_ => granted))
          }

      val started  = AtomicInteger(0)
      val outcomes = List.tabulate(10)(i => run(F.attempt(late.hold(s"digest-$i", "pod-a", 20.millis)(_ => F.delay(started.incrementAndGet())))))

      all(outcomes.map(_.left.toOption.get)) shouldBe a[LeaseLost]
      started.get shouldBe 0
      run(fake.current("digest-0")).map(_.owner) shouldBe Some("pod-b")
    }

    "report a release that fails, and still return what the job returned" in {
      val fake     = steadyLeases[F]
      val network  = RuntimeException("network")
      val reported = AtomicReference(List.empty[Throwable])
      val leases   = new Leases[F]:
        def acquire(name: String, owner: String, ttl: FiniteDuration): F[Option[Lease]] = fake.acquire(name, owner, ttl)
        def renew(lease: Lease, ttl: FiniteDuration): F[Option[Lease]]                  = fake.renew(lease, ttl)
        def current(name: String): F[Option[Lease]]                                     = fake.current(name)
        def release(lease: Lease): F[Boolean]                                           = F.raiseError(network)

      def report(error: Throwable): F[Unit] = F.delay(reported.updateAndGet(_ :+ error): Unit)

      run(leases.hold("digest", "pod-a", 30.seconds, report)(_ => F.pure("done"))) shouldBe Some("done")
      run(leases.hold("digest", "pod-a", 30.seconds)(_ => F.pure("done"))) shouldBe Some("done")
      reported.get shouldBe List(network)
    }

    "keep the lease for a job that outlasts its ttl" in {
      val leases = steadyLeases[F]
      val job    = F.flatMap(F.sleep(4.seconds))(_ => leases.acquire("digest", "pod-b", 1.second))

      run(leases.hold("digest", "pod-a", 3.seconds)(_ => job)) shouldBe Some(None)
    }

    "free the lease and raise the job's own error when the job fails" in {
      val leases = steadyLeases[F]
      val boom   = RuntimeException("job")

      run(F.attempt(leases.hold("digest", "pod-a", 30.seconds)(_ => F.raiseError[Int](boom)))) shouldBe Left(boom)
      run(F.attempt(leases.hold[Int]("digest", "pod-a", 30.seconds)(_ => throw boom))) shouldBe Left(boom)
      run(leases.current("digest")) shouldBe None
    }

    "stop the job with LeaseLost once the lease is somebody else's" in {
      val leases   = Renewing[F](steadyLeases[F], (_, _) => F.pure(None))
      val finished = AtomicBoolean(false)

      val held = run(F.attempt(leases.hold("digest", "pod-a", 300.millis)(_ => finishing(3.seconds, finished))))

      held.left.map { case lost: LeaseLost => (lost.lease.token, lost.getCause) } shouldBe Left((1L, null))
      Thread.sleep(3500)
      finished.get shouldBe false
    }

    "outlive a renewal that fails, as long as a later one succeeds in time" in {
      val fake                                                          = steadyLeases[F]
      val failures                                                      = AtomicInteger(0)
      lazy val leases                                                   = Renewing[F](fake, renewing)
      def renewing(lease: Lease, ttl: FiniteDuration): F[Option[Lease]] =
        if failures.getAndIncrement() == 0
        then F.raiseError(RuntimeException("network"))
        else fake.renew(lease, ttl)

      run(leases.hold("digest", "pod-a", 3.seconds)(_ => F.map(F.sleep(4.seconds))(_ => "done"))) shouldBe Some("done")
      leases.renewals.get should be >= 2
    }

    "stop the job when renewals keep failing until the lease runs out, with the failure as the cause" in {
      val network = RuntimeException("network")
      val leases  = Renewing[F](steadyLeases[F], (_, _) => F.raiseError(network))

      val held = run(F.attempt(leases.hold("digest", "pod-a", 300.millis)(_ => F.sleep(20.seconds))))

      held.left.map { case lost: LeaseLost => lost.getCause } shouldBe Left(network)
    }

    "not wait for a renewal that hangs past the end of the lease" in {
      val leases = Renewing[F](steadyLeases[F], (_, _) => F.map(F.sleep(20.seconds))(_ => None))

      val (held, took) =
        run(F.flatMap(F.monotonic) { start =>
          F.flatMap(F.attempt(leases.hold("digest", "pod-a", 300.millis)(_ => F.sleep(20.seconds)))) { held =>
            F.map(F.monotonic)(end => (held, end - start))
          }
        })

      held.left.map(_.getClass) shouldBe Left(classOf[LeaseLost])
      took should be < 5.seconds
    }

    "stop the job, stop renewing and free the lease when it is stopped from outside" in {
      val fake     = steadyLeases[F]
      val leases   = Renewing[F](fake, fake.renew)
      val finished = AtomicBoolean(false)

      run(F.race(leases.hold("digest", "pod-a", 3.seconds)(_ => finishing(3.seconds, finished)), F.sleep(1500.millis))) shouldBe Right(())

      eventually(run(leases.current("digest")).isEmpty) shouldBe true
      val renewed = leases.renewals.get
      Thread.sleep(2500)
      (finished.get, leases.renewals.get) shouldBe (false, renewed)
    }
  }
