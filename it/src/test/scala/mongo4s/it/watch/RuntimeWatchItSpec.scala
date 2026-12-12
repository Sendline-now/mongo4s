package mongo4s.it.watch

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CompletableFuture, Executor, TimeUnit}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import org.bson.BsonDocument
import com.mongodb.client.model.changestream.OperationType

import mongo4s.operations.Stage
import mongo4s.changestream.{ChangeEvent, WatchOptions}
import mongo4s.repositories.{MongoWatchPositions, WatchPosition}
import mongo4s.{Effect, Field, MongoClient, RsBridge, Streamable}

import mongo4s.bson.BsonInstances.given

trait RuntimeWatchItSpec[F[*], S[*]] extends AnyWordSpec, Matchers:
  import WatchFixture.Person
  import WatchFixture.Person.given

  protected def runtimeName: String

  protected def effectInstance: Effect[F]
  protected def rsBridge: RsBridge[F, S]
  protected def streamable: Streamable[S, ChangeEvent[Person]]

  protected def run[A](fa: F[A]): A
  protected def takeEvents(stream: S[ChangeEvent[Person]], n: Int): List[ChangeEvent[Person]]

  protected def stopsWhenCancelled(stream: S[ChangeEvent[Person]], whileRunning: => Unit): Boolean

  private def collecting(n: Int)(stream: => S[ChangeEvent[Person]])(writes: => Unit): List[ChangeEvent[Person]] =
    val daemon: Executor = task => Thread.ofPlatform().daemon().start(task): Unit
    val result           = CompletableFuture.supplyAsync(() => takeEvents(stream, n), daemon)

    writes

    result.get(40, TimeUnit.SECONDS)
  end collecting

  s"$runtimeName change streams" should {

    "deliver events without waiting for the 256-element buffer to fill" in {
      given Effect[F]                          = effectInstance
      given RsBridge[F, S]                     = rsBridge
      given Streamable[S, ChangeEvent[Person]] = streamable

      val client     = run(MongoClient.fromConnectionString[F, S](WatchFixture.connectionString))
      val database   = run(client.getDatabase(s"runtime_watch_${runtimeName.toLowerCase}"))
      val collection = run(database.getCollection[Person]("events"))
      val now        = run(database.runCommand(WatchFixture.Hello)).getTimestamp("operationTime")

      val events = collecting(2)(collection.watch(WatchOptions.default[Person].startingAt(now))) {
        run(collection.insertOne(Person("bob", 30)))
        run(collection.updateOne(Field.of[Person, String](_.name).equalTo("bob"), Field.of[Person, Int](_.age).set(31)))
        run(collection.insertOne(Person("carol", 41))): Unit
      }

      run(client.close)

      events.map(_.operationType) shouldBe List(OperationType.INSERT, OperationType.UPDATE)
      events.flatMap(_.fullDocument) shouldBe List(Person("bob", 30), Person("bob", 31))
    }

    "stop when cancelled with nothing happening, and close the cursor on the server" in {
      given Effect[F]                          = effectInstance
      given RsBridge[F, S]                     = rsBridge
      given Streamable[S, ChangeEvent[Person]] = streamable

      val client     = run(MongoClient.fromConnectionString[F, S](WatchFixture.connectionString))
      val database   = run(client.getDatabase(s"runtime_watch_${runtimeName.toLowerCase}"))
      val admin      = run(client.getDatabase("admin"))
      val collection = run(database.getCollection[Person]("quiet"))
      val mark       = s"quiet-$runtimeName"
      val operations = Seq(Stage.raw[BsonDocument](BsonDocument.parse("""{"$currentOp": {"allUsers": true, "idleCursors": true}}""")))

      def open: Boolean = run(admin.aggregate[BsonDocument](operations).all).exists(_.toJson.contains(mark))

      def eventually(condition: => Boolean): Boolean =
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
        while !condition && System.nanoTime() < deadline do Thread.sleep(100)
        condition

      val stopped = stopsWhenCancelled(collection.watch(WatchOptions.default[Person].withComment(mark)), (eventually(open) shouldBe true): Unit)
      val closed  = eventually(!open)

      run(client.close)

      (stopped, closed) shouldBe (true, true)
    }

    "follow a whole database without meeting the positions it saves there, and go on past an invalidate" in {
      given F: Effect[F]                       = effectInstance
      given RsBridge[F, S]                     = rsBridge
      given Streamable[S, ChangeEvent[Person]] = streamable

      val client    = run(MongoClient.fromConnectionString[F, S](WatchFixture.connectionString))
      val database  = run(client.getDatabase(s"runtime_watch_whole_${runtimeName.toLowerCase}"))
      val people    = run(database.getCollection[Person]("people"))
      val others    = run(database.getCollection[BsonDocument]("others"))
      val positions = run(MongoWatchPositions.create[F, S](run(client.getDatabase(s"runtime_positions_${runtimeName.toLowerCase}"))))
      val beside    = run(MongoWatchPositions.create[F, S](database))
      val down      = RuntimeException("handler down")

      def follow(kept: MongoWatchPositions[F, S], options: WatchOptions[Person], last: String): List[String] =
        val seen   = AtomicReference(List.empty[String])
        val reader = kept.follow("people", options)(database.watchAs[Person](_)) { event =>
          F.flatMap(F.delay(seen.updateAndGet(_ :+ event.fullDocument.fold(event.operationType.getValue)(_.name)))) { names =>
            if names.lastOption.contains(last) then F.raiseError(down) else F.unit
          }
        }

        run(F.attempt(reader)): Unit
        seen.get

      val only = WatchOptions.default[Person].withCollections("people")

      List(beside, positions).foreach(kept => run(kept.begin("people")): Unit)
      run(people.insertMany(List(Person("a", 1), Person("b", 2)))): Unit
      val own      = follow(beside, WatchOptions.default[Person], "b")
      run(others.insertOne(BsonDocument("_id", org.bson.BsonInt32(1)))): Unit
      val chosen   = follow(positions, only, "b")
      run(database.drop)
      val ended    = follow(positions, only, "none")
      run(people.insertOne(Person("c", 3))): Unit
      val restarts = follow(positions, only, "c")

      run(client.close)

      own shouldBe List("a", "b")
      chosen shouldBe List("a", "b")
      ended.lastOption shouldBe Some("invalidate")
      restarts shouldBe List("c")
    }

    "go on from a saved position after the reader fails, losing nothing written before its first event or while it was away" in {
      given F: Effect[F]                       = effectInstance
      given RsBridge[F, S]                     = rsBridge
      given Streamable[S, ChangeEvent[Person]] = streamable

      val client     = run(MongoClient.fromConnectionString[F, S](WatchFixture.connectionString))
      val database   = run(client.getDatabase(s"runtime_watch_${runtimeName.toLowerCase}"))
      val collection = run(database.getCollection[Person]("followed"))
      val positions  = run(MongoWatchPositions.create[F, S](database))
      val down       = RuntimeException("handler down")

      def followUntil(last: String): List[String] =
        val seen   = AtomicReference(List.empty[String])
        val reader = positions.follow("people", WatchOptions.default[Person])(collection.watch(_)) { event =>
          F.flatMap(F.delay(seen.updateAndGet(_ ++ event.fullDocument.map(_.name)))) { names =>
            if names.lastOption.contains(last) then F.raiseError(down) else F.unit
          }
        }

        run(F.attempt(reader)) shouldBe Left(down)
        seen.get

      val begun  = run(positions.begin("people"))
      run(collection.insertMany(List(Person("a", 1), Person("b", 2), Person("c", 3)))): Unit
      val first  = followUntil("c")
      val saved  = run(positions.current("people"))
      run(collection.insertOne(Person("d", 4))): Unit
      val second = followUntil("d")
      val kept   = run(positions.begin("people"))
      val exists = run(positions.clear("people"))
      val gone   = run(positions.current("people"))

      run(client.close)

      begun shouldBe a[WatchPosition.At]
      first shouldBe List("a", "b", "c")
      saved.get shouldBe a[WatchPosition.After]
      second shouldBe List("c", "d")
      kept shouldBe a[WatchPosition.After]
      (exists, gone) shouldBe (true, None)
    }
  }
