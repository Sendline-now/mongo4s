package mongo4s.testkit

import java.time.Instant
import java.util.concurrent.locks.ReentrantLock

import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration

import mongo4s.Effect
import mongo4s.repositories.{Lease, Leases}

final class FakeLeases[F[*]](clock: () => Instant)(using F: Effect[F]) extends Leases[F]:

  private val lock   = ReentrantLock()
  private val leases = mutable.Map.empty[String, Lease]

  def acquire(name: String, owner: String, ttl: FiniteDuration): F[Option[Lease]] =
    withTtl(ttl) { now =>
      val granted =
        leases.get(name) match
          case Some(held) if !held.expiresAt.isAfter(now) => Some(Lease(name, owner, held.token + 1, now.plusMillis(ttl.toMillis)))
          case Some(held) if held.owner == owner          => Some(held.copy(expiresAt = now.plusMillis(ttl.toMillis)))
          case Some(_)                                    => None
          case None                                       => Some(Lease(name, owner, 1L, now.plusMillis(ttl.toMillis)))

      granted.foreach(leases.update(name, _))
      granted
    }

  def renew(lease: Lease, ttl: FiniteDuration): F[Option[Lease]] =
    withTtl(ttl) { now =>
      val renewed = leases.get(lease.name).filter(held(lease, now)).map(_.copy(expiresAt = now.plusMillis(ttl.toMillis)))
      renewed.foreach(leases.update(lease.name, _))
      renewed
    }

  def release(lease: Lease): F[Boolean] =
    locked { now =>
      val released = leases.get(lease.name).filter(held(lease, now)).map(_.copy(expiresAt = now))
      released.foreach(leases.update(lease.name, _))
      released.isDefined
    }

  def current(name: String): F[Option[Lease]] =
    locked(now => leases.get(name).filter(_.expiresAt.isAfter(now)))

  private def held(lease: Lease, now: Instant)(stored: Lease): Boolean =
    stored.owner == lease.owner && stored.token == lease.token && stored.expiresAt.isAfter(now)

  private def withTtl[A](ttl: FiniteDuration)(f: Instant => A): F[A] =
    if ttl.toMillis < 1
    then F.raiseError(IllegalArgumentException(s"a lease lasts at least a millisecond, got a ttl of $ttl"))
    else locked(f)

  private def locked[A](f: Instant => A): F[A] =
    F.delay {
      lock.lock()
      try f(clock())
      finally lock.unlock()
    }

object FakeLeases:

  def apply[F[*]]()(using F: Effect[F]): FakeLeases[F] =
    new FakeLeases[F](() => Instant.now())

  def withClock[F[*]](clock: () => Instant)(using F: Effect[F]): FakeLeases[F] =
    new FakeLeases[F](clock)
