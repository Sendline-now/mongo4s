package mongo4s.testkit

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import org.bson.BsonTimestamp
import org.bson.types.ObjectId

import mongo4s.Effect
import mongo4s.repositories.{WatchPosition, WatchPositions, WatchRun}

final class FakeWatchPositions[F[*], S[*]](clock: () => Instant)(using F: Effect[F]) extends WatchPositions[F, S]:

  private val positions = AtomicReference(Map.empty[String, WatchRun])

  def begin(name: String, start: Option[WatchPosition]): F[WatchRun] =
    F.delay {
      val id    = ObjectId()
      val first = start.getOrElse(WatchPosition.At(BsonTimestamp(clock().getEpochSecond.toInt, 1)))
      positions.updateAndGet(stored => stored.updated(name, WatchRun(name, id, stored.get(name).fold(first)(_.position))))(name)
    }

  def current(name: String): F[Option[WatchPosition]] =
    F.delay(positions.get.get(name).map(_.position))

  def save(run: WatchRun, position: WatchPosition): F[Boolean] =
    F.delay {
      val before = positions.getAndUpdate { stored =>
        if stored.get(run.name).exists(_.id == run.id)
        then stored.updated(run.name, run.copy(position = position))
        else stored
      }
      before.get(run.name).exists(_.id == run.id)
    }

  def clear(name: String): F[Boolean] =
    F.delay(positions.getAndUpdate(_ - name).contains(name))

object FakeWatchPositions:

  def apply[F[*], S[*]]()(using F: Effect[F]): FakeWatchPositions[F, S] =
    new FakeWatchPositions[F, S](() => Instant.now())

  def withClock[F[*], S[*]](clock: () => Instant)(using F: Effect[F]): FakeWatchPositions[F, S] =
    new FakeWatchPositions[F, S](clock)
