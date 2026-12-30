package mongo4s.repositories

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.{FiniteDuration, given}

import ox.supervised

import bridge4s.DelegatingEffect
import mongo4s.Effect
import mongo4s.ox.Direct

import mongo4s.ox.OxInstances.given

object OxLeaseHoldBackendSpec:

  final class MeasuringStack(effect: Effect[Direct]) extends DelegatingEffect[Direct](effect):
    val depths = AtomicReference(Vector.empty[Int])

    override def monotonic: Direct[FiniteDuration] =
      val depth = Thread.currentThread().getStackTrace.length
      depths.updateAndGet(_ :+ depth): Unit
      effect.monotonic

final class OxLeaseHoldBackendSpec extends LeaseHoldBackendSpec[Direct]:
  protected def effectInstance: Effect[Direct] = summon

  protected def run[A](fa: Direct[A]): A = supervised(fa)

  "holding a lease in direct style" should {
    "not grow the stack with every renewal" in {
      val measuring = OxLeaseHoldBackendSpec.MeasuringStack(effectInstance)
      val leases    = LeaseHoldBackendSpec.steadyLeases[Direct](using measuring)

      run(leases.hold(using measuring)("digest", "pod-a", 300.millis)(_ => effectInstance.sleep(1500.millis))) shouldBe Some(())

      measuring.depths.get.size should be > 15
      measuring.depths.get.takeRight(8).distinct.size should be <= 2
    }
  }
