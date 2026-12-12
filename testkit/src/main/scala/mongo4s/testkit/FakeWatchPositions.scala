package mongo4s.testkit

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import org.bson.BsonTimestamp

import mongo4s.Effect
import mongo4s.repositories.{WatchPosition, WatchPositions}

final class FakeWatchPositions[F[*], S[*]](clock: () => Instant)(using F: Effect[F]) extends WatchPositions[F, S]:

  private val positions = AtomicReference(Map.empty[String, WatchPosition])

  def begin(name: String): F[WatchPosition] =
    F.delay {
      val now = WatchPosition.At(BsonTimestamp(clock().getEpochSecond.toInt, 1))
      positions.updateAndGet(stored => stored.updated(name, stored.getOrElse(name, now)))(name)
    }

  def current(name: String): F[Option[WatchPosition]] =
    F.delay(positions.get.get(name))

  def save(name: String, position: WatchPosition): F[Unit] =
    F.delay(positions.updateAndGet(_.updated(name, position)): Unit)

  def clear(name: String): F[Boolean] =
    F.delay(positions.getAndUpdate(_ - name).contains(name))

object FakeWatchPositions:

  def apply[F[*], S[*]]()(using F: Effect[F]): FakeWatchPositions[F, S] =
    new FakeWatchPositions[F, S](() => Instant.now())

  def withClock[F[*], S[*]](clock: () => Instant)(using F: Effect[F]): FakeWatchPositions[F, S] =
    new FakeWatchPositions[F, S](clock)
