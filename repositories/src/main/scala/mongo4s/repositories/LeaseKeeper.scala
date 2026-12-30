package mongo4s.repositories

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration.{Duration, FiniteDuration}

import mongo4s.Effect

private[repositories] final class LeaseKeeper[F[*]](leases: Leases[F], ttl: FiniteDuration, onReleaseFailure: Throwable => F[Unit])(using F: Effect[F]):
  import LeaseKeeper.Held

  private val term  = FiniteDuration(ttl.toMillis, TimeUnit.MILLISECONDS)
  private val pause = term / LeaseKeeper.RenewalsPerTtl

  def hold[A](name: String, owner: String)(job: Lease => F[A]): F[Option[A]] =
    F.flatMap(F.monotonic) { asked =>
      F.bracket(leases.acquire(name, owner, ttl)) {
        case Some(lease) => F.map(running(lease, asked)(job))(Some(_))
        case None        => F.pure(None)
      } {
        case Some(lease) =>
          val released = F.handleErrorWith(F.void(leases.release(lease)))(onReleaseFailure)
          F.void(F.attempt(released))
        case None        => F.unit
      }
    }

  private def running[A](lease: Lease, asked: FiniteDuration)(job: Lease => F[A]): F[A] =
    F.suspend {
      val finished = AtomicBoolean(false)
      val raced    = F.race(starting(lease, asked)(job), keeping(lease, finished, asked))

      F.flatMap(F.guarantee(raced)(F.delay(finished.set(true)))) {
        case Left(result) => F.pure(result)
        case Right(lost)  => F.raiseError(lost)
      }
    }

  private def starting[A](lease: Lease, asked: FiniteDuration)(job: Lease => F[A]): F[A] =
    F.flatMap(F.monotonic) { now =>
      if asked + term > now
      then job(lease)
      else F.raiseError(LeaseLost(lease, None))
    }

  private def keeping(lease: Lease, finished: AtomicBoolean, asked: FiniteDuration): F[LeaseLost] =
    F.tailRecM(Held(asked, None)) { held =>
      whileValid(lease, held) { (_, left) =>
        F.flatMap(F.sleep(pause.min(left))) { _ =>
          if finished.get
          then F.pure(Right(LeaseLost(lease, held.failure)))
          else renewing(lease, held)
        }
      }
    }

  private def renewing(lease: Lease, held: Held): F[Either[Held, LeaseLost]] =
    whileValid(lease, held) { (asked, left) =>
      F.map(F.race(F.attempt(leases.renew(lease, ttl)), F.sleep(left))) {
        case Left(Right(Some(_))) => Left(Held(asked, None))
        case Left(Right(None))    => Right(LeaseLost(lease, None))
        case Left(Left(error))    => Left(held.copy(failure = Some(error)))
        case Right(_)             => Right(LeaseLost(lease, held.failure))
      }
    }

  private def whileValid(lease: Lease, held: Held)(
      continue: (FiniteDuration, FiniteDuration) => F[Either[Held, LeaseLost]]
  ): F[Either[Held, LeaseLost]] =
    F.flatMap(F.monotonic) { now =>
      val left = held.confirmed + term - now

      if left > Duration.Zero
      then continue(now, left)
      else F.pure(Right(LeaseLost(lease, held.failure)))
    }

private[repositories] object LeaseKeeper:
  val RenewalsPerTtl: Long = 3L

  private final case class Held(confirmed: FiniteDuration, failure: Option[Throwable])
