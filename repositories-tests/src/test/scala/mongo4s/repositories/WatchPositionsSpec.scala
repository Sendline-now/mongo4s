package mongo4s.repositories

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import fs2.Stream
import cats.effect.IO
import cats.effect.unsafe.implicits.given
import com.mongodb.client.model.changestream.OperationType
import org.bson.types.ObjectId
import org.bson.{BsonDocument, BsonInt32, BsonObjectId, BsonString, BsonTimestamp}

import mongo4s.cats.CatsStream
import mongo4s.testkit.FakeWatchPositions
import mongo4s.changestream.{ChangeEvent, WatchOptions}

import mongo4s.cats.CatsInstances.given

final class WatchPositionsSpec extends AnyWordSpec, Matchers:

  private type S[A] = CatsStream[IO][A]

  private val clock = Instant.parse("2026-12-12T10:00:00Z")
  private val time  = BsonTimestamp(clock.getEpochSecond.toInt, 1)
  private val now   = WatchPosition.At(time)

  private def positions: FakeWatchPositions[IO, S] = FakeWatchPositions.withClock[IO, S](() => clock)

  private def token(n: Int): BsonDocument = BsonDocument("_data", BsonString(n.toString))

  private def event(n: Int): ChangeEvent[Int] =
    ChangeEvent(OperationType.INSERT, None, None, None, Some(n), None, None, token(n), None, None, None)

  private final class Recording(fake: FakeWatchPositions[IO, S]) extends WatchPositions[IO, S]:
    val saved = AtomicReference(List.empty[WatchPosition])

    def begin(name: String, start: Option[WatchPosition]): IO[WatchRun] = fake.begin(name, start)
    def current(name: String): IO[Option[WatchPosition]]                = fake.current(name)
    def clear(name: String): IO[Boolean]                                = fake.clear(name)
    def save(run: WatchRun, position: WatchPosition): IO[Boolean]       =
      IO(saved.updateAndGet(_ :+ position)) *> fake.save(run, position)

  private def after(ns: Int*): List[WatchPosition] = ns.toList.map(n => WatchPosition.After(token(n)))

  "following a change stream" should {
    "save the server's time before the first event, and start there" in {
      val fake   = positions
      val opened = AtomicReference(Option.empty[WatchOptions[Int]])

      fake.follow[Int, Int]("feed") { options => opened.set(Some(options)); Stream.empty }(_ => IO.unit).unsafeRunSync()

      opened.get.flatMap(_.startAtOperationTime) shouldBe Some(time)
      fake.current("feed").unsafeRunSync() shouldBe Some(now)
    }

    "start after the saved token, whatever start the options name" in {
      val fake   = positions
      val opened = AtomicReference(Option.empty[WatchOptions[Int]])
      fake.begin("feed", Some(WatchPosition.After(token(7)))).unsafeRunSync()

      fake
        .follow[Int, Int]("feed", WatchOptions.default[Int].startingAt(BsonTimestamp(1, 1))) { options => opened.set(Some(options)); Stream.empty }(_ => IO.unit)
        .unsafeRunSync()

      opened.get.map(options => (options.startAfter, options.startAtOperationTime)) shouldBe Some((Some(token(7)), None))
    }

    "start where the options say when nothing is saved yet, and save that" in {
      val fake   = positions
      val opened = AtomicReference(Option.empty[WatchOptions[Int]])

      fake
        .follow[Int, Int]("feed", WatchOptions.default[Int].startingAt(BsonTimestamp(1, 1))) { options => opened.set(Some(options)); Stream.empty }(_ => IO.unit)
        .unsafeRunSync()

      opened.get.flatMap(_.startAtOperationTime) shouldBe Some(BsonTimestamp(1, 1))
      fake.current("feed").unsafeRunSync() shouldBe Some(WatchPosition.At(BsonTimestamp(1, 1)))
    }

    "stop, and leave the position alone, once another reader has begun under its name" in {
      val recording = Recording(positions)
      val handled   = AtomicReference(List.empty[Int])
      val taken     = AtomicReference(Option.empty[WatchRun])

      def handle(event: ChangeEvent[Int]): IO[Unit] =
        IO(handled.updateAndGet(_ ++ event.fullDocument)) *>
          IO.whenA(event.fullDocument.contains(2))(recording.begin("feed").flatMap(run => IO(taken.set(Some(run)))))

      val stopped = recording.follow[Int, Int]("feed")(_ => Stream.range(1, 5).map(event))(handle).attempt.unsafeRunSync()

      stopped.left.map { case taken: WatchPositionTaken => taken.name } shouldBe Left("feed")
      handled.get shouldBe List(1, 2)
      recording.saved.get shouldBe after(1, 2)
      recording.current("feed").unsafeRunSync().toList shouldBe after(1)
      recording.save(taken.get.get, after(9).head).unsafeRunSync() shouldBe true
    }

    "stop when its position is cleared under it" in {
      val fake = positions

      val stopped = fake.follow[Int, Int]("feed")(_ => Stream.range(1, 5).map(event))(_ => fake.clear("feed").void).attempt.unsafeRunSync()

      stopped.left.toOption.get shouldBe a[WatchPositionTaken]
      fake.current("feed").unsafeRunSync() shouldBe None
    }

    "save a position only after its event is handled" in {
      val recording = Recording(positions)
      val down      = RuntimeException("down")

      recording
        .follow[Int, Int]("feed")(_ => Stream.range(1, 5).map(event))(event => IO.raiseWhen(event.fullDocument.contains(3))(down))
        .attempt
        .unsafeRunSync() shouldBe Left(down)

      recording.saved.get shouldBe after(1, 2)
    }

    "save once in so many events, and what is left when it ends" in {
      val recording = Recording(positions)

      recording.follow[Int, Int]("feed", saveEvery = 3)(_ => Stream.range(1, 9).map(event))(_ => IO.unit).unsafeRunSync()

      recording.saved.get shouldBe after(3, 6, 8)
    }

    "refuse to save less often than never" in {
      positions.follow[Int, Int]("feed", saveEvery = 0)(_ => Stream.empty)(_ => IO.unit).attempt.unsafeRunSync().left.map(_.getClass) shouldBe
        Left(classOf[IllegalArgumentException])
    }
  }

  "a saved position" should {
    "read back as it was written" in {
      val saved = List(SavedPosition("a", ObjectId(), WatchPosition.After(token(1))), SavedPosition("b", ObjectId(), now))

      saved.map(SavedPosition.codec.encode).map(SavedPosition.codec.decode) shouldBe saved.map(Right(_))
    }

    "be refused when it holds neither a token nor a time" in {
      val unplaced = BsonDocument("_id", BsonString("a")).append("run", BsonObjectId(ObjectId()))

      SavedPosition.codec.decode(unplaced).isLeft shouldBe true
      SavedPosition.codec.decode(unplaced.append("token", BsonInt32(1))).isLeft shouldBe true
    }
  }
