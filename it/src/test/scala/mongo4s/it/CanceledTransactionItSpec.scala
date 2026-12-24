package mongo4s.it

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import cats.effect.IO
import cats.effect.std.Random
import cats.syntax.traverse.given
import cats.effect.implicits.concurrentParTraverseOps
import org.bson.{BsonDocument, BsonInt32}
import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.event.{ConnectionCheckOutStartedEvent, ConnectionPoolListener}

import mongo4s.cats.CatsStream
import mongo4s.it.TransactionItSpec.Person
import mongo4s.operations.Filter
import mongo4s.{Field, MongoClient, MongoCollection}

import scala.concurrent.duration.given
import mongo4s.bson.BsonInstances.given
import mongo4s.cats.CatsInstances.given

object CanceledTransactionItSpec:
  type S[A] = CatsStream[IO][A]

  final private class CheckOuts extends ConnectionPoolListener:
    private val started = AtomicInteger(0)

    override def connectionCheckOutStarted(event: ConnectionCheckOutStartedEvent): Unit = started.incrementAndGet(): Unit

    def reached(count: Int): IO[Unit] = IO(started.get >= count).flatMap(IO.unlessA(_)(IO.sleep(5.millis) *> reached(count)))
    def current: IO[Int]              = IO(started.get)

final class CanceledTransactionItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import CanceledTransactionItSpec.*

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  private val age: Field[Person, Int]      = Field.of[Person, Int](_.age)
  private val named: Field[Person, String] = Field.of[Person, String](_.name)

  private def connected[A](connections: Int)(test: (MongoClient[IO, S], CheckOuts) => IO[A]): IO[A] =
    val checkOuts = CheckOuts()
    val settings  = MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(container.getConnectionString))
      .applyToConnectionPoolSettings(pool => pool.maxSize(connections).addConnectionPoolListener(checkOuts): Unit)
      .build()

    MongoClient.fromSettings[IO, S](settings).flatMap(client => test(client, checkOuts).guarantee(client.close)).timeout(90.seconds)

  private def people(client: MongoClient[IO, S], database: String): IO[MongoCollection[IO, S, Person]] =
    client.getDatabase(database).flatMap(_.getCollection[Person]("people"))

  private def openTransactions(client: MongoClient[IO, S]): IO[Long] =
    client
      .getDatabase("admin")
      .flatMap(_.runCommand(BsonDocument("serverStatus", BsonInt32(1))))
      .map(_.getDocument("transactions").getNumber("currentOpen").longValue)

  private def slowRead(collection: MongoCollection[IO, S, Person]): IO[Unit] =
    collection.find(Filter.Raw[Person](BsonDocument.parse("""{"$where": "sleep(1500) || true"}"""))).all.void

  "A canceled client.withTransaction" should {

    "never send the write that was still waiting for a connection" in {
      connected(connections = 1) { (client, checkOuts) =>
        for
          collection <- people(client, "canceled-first")
          _          <- collection.insertOne(Person("seed", 1))
          before     <- checkOuts.current
          reading    <- slowRead(collection).start
          _          <- checkOuts.reached(before + 1)
          writing    <- client.withTransaction(collection.insertOne(Person("late", 2)).void).start
          _          <- checkOuts.reached(before + 2)
          _          <- writing.cancel
          _          <- reading.joinWithNever
          _          <- IO.sleep(300.millis)
          names      <- collection.find().all.map(_.map(_.name))
          open       <- openTransactions(client)
        yield
          names shouldBe List("seed")
          open shouldBe 0L
      }
    }

    "roll back what it had already written when its next write never got a connection" in {
      connected(connections = 1) { (client, checkOuts) =>
        for
          collection <- people(client, "canceled-second")
          _          <- collection.insertOne(Person("seed", 1))
          before     <- checkOuts.current
          writing    <- client.withTransaction {
                          collection.insertOne(Person("first", 2)) *>
                            slowRead(collection).start *>
                            checkOuts.reached(before + 2) *>
                            collection.insertOne(Person("second", 3)).void
                        }.start
          _          <- checkOuts.reached(before + 3)
          _          <- writing.cancel
          _          <- IO.sleep(300.millis)
          names      <- collection.find().all.map(_.map(_.name))
          open       <- openTransactions(client)
        yield
          names shouldBe List("seed")
          open shouldBe 0L
      }
    }

    "keep every transfer whole, whatever moment it is canceled at" in {
      connected(connections = 32) { (client, _) =>
        def transfer(accounts: MongoCollection[IO, S, Person], n: Int): IO[Unit] =
          client.withTransaction {
            accounts.updateOne(named.equalTo(s"account-${n % 8}"), age.inc(-1)) *>
              accounts.updateOne(named.equalTo(s"account-${8 + n % 8}"), age.inc(1)).void
          }

        for
          random   <- Random.scalaUtilRandom[IO]
          accounts <- people(client, "canceled-transfers")
          _        <- accounts.insertMany((0 until 16).map(n => Person(s"account-$n", 1000)))
          _        <- (0 until 2400).toList.parTraverseN(8) { n =>
                        for
                          fiber <- transfer(accounts, n).start
                          pause <- random.betweenLong(0, 10000)
                          _     <- IO.sleep(pause.micros)
                          _     <- fiber.cancel
                        yield ()
                      }
          _        <- IO.sleep(500.millis)
          open     <- openTransactions(client)
          balances <- accounts.find().all.map(_.map(_.age))
        yield
          open shouldBe 0L
          balances.sum shouldBe 16000
      }
    }
  }

  "A client.withTransaction" should {

    "run its next write after a stream of the same transaction was stopped early" in {
      connected(connections = 4) { (client, _) =>
        for
          collection <- people(client, "stopped-stream")
          _          <- collection.insertMany((1 to 5000).map(n => Person(s"person-$n", n)))
          outcomes   <- (0 until 200).toList.traverse { n =>
                          client.withTransaction {
                            collection.find().batchSize(20).stream.take(1L + n % 50).compile.drain *>
                              collection.updateOne(named.equalTo("person-1"), age.inc(1)).void
                          }.attempt
                        }
          open       <- openTransactions(client)
          updated    <- collection.find(named.equalTo("person-1")).first
        yield
          outcomes.collect { case Left(error) => error.toString }.distinct shouldBe Nil
          open shouldBe 0L
          updated.map(_.age) shouldBe Some(201)
      }
    }
  }
