package mongo4s.it.stream

import java.util.concurrent.{Callable, Executors, ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import org.bson.{BsonDocument, BsonInt32}
import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.event.{ConnectionCheckedInEvent, ConnectionCheckedOutEvent, ConnectionPoolListener}

import mongo4s.operations.Stage
import mongo4s.it.watch.WatchFixture
import mongo4s.{Effect, Field, MongoClient, MongoCollection, MongoDatabase, RsBridge, RsBridgeConfig, RsBridgeError, Streamable}

import mongo4s.bson.BsonInstances.given

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.given

trait RuntimeLoadItSpec[F[*], S[*]] extends AnyWordSpec, Matchers:
  import WatchFixture.Person
  import WatchFixture.Person.given
  import RuntimeLoadItSpec.*

  protected def runtimeName: String

  protected def effectInstance: Effect[F]
  protected def bridge(config: RsBridgeConfig): RsBridge[F, S]
  protected def streamable: Streamable[S, Person]

  protected def run[A](fa: F[A]): A
  protected def starting(fa: F[Unit]): () => Unit
  protected def draining(stream: S[Person]): F[Unit]
  protected def taking(stream: S[Person], n: Int): F[Unit]

  private val age: Field[Person, Int]      = Field.of[Person, Int](_.age)
  private val named: Field[Person, String] = Field.of[Person, String](_.name)

  final private class Server(val client: MongoClient[F, S], val database: MongoDatabase[F, S], connections: Connections):
    val people: MongoCollection[F, S, Person] = run(database.getCollection[Person]("people"))

    private def cursors(mark: String): Int =
      val admin = run(client.getDatabase("admin"))
      run(admin.aggregate[BsonDocument](Seq(Stage.raw[BsonDocument](CurrentOp))).all).count(_.toJson.contains(mark))

    def openTransactions: Long =
      val status = run(run(client.getDatabase("admin")).runCommand(BsonDocument("serverStatus", BsonInt32(1))))
      status.getDocument("transactions").getNumber("currentOpen").longValue

    def left(mark: String): (Int, Int) =
      eventually(connections.busy == 0 && Iterator.fill(5)(cursors(mark)).forall(_ == 0)): Unit
      (connections.busy, cursors(mark))
  end Server

  private def loading[A](test: Server => A): A =
    given Effect[F]      = effectInstance
    given RsBridge[F, S] = bridge(RsBridgeConfig.default)

    val connections = Connections()
    val settings    = MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(WatchFixture.connectionString))
      .applyToConnectionPoolSettings(pool => pool.addConnectionPoolListener(connections): Unit)
      .build()
    val client      = run(MongoClient.fromSettings[F, S](settings))

    try
      val server = Server(client, run(client.getDatabase(s"load_${runtimeName.toLowerCase}")), connections)
      if run(server.people.count()) != Stored.toLong then
        run(server.people.drop)
        (0 until Stored).grouped(5000).foreach(ages => run(server.people.insertMany(ages.map(n => Person(s"person-$n", n)))): Unit)
      test(server)
    finally run(client.close)
    end try
  end loading

  s"$runtimeName under load" should {

    "leave no cursor and no busy connection behind long reads canceled at any moment" in {
      given Streamable[S, Person] = streamable

      loading { server =>
        val F        = effectInstance
        val mark     = s"canceled-$runtimeName"
        val finished = AtomicInteger(0)

        together(8, 320) { _ =>
          val reading = draining(server.people.find().comment(mark).stream)
          val cancel  = starting(F.map(reading)(_ => finished.incrementAndGet(): Unit))
          pause(60.millis)
          cancel()
        }

        server.left(mark) shouldBe (0, 0)
        finished.get should be < 320
        run(server.people.find().all).map(_.age).toSet should have size Stored.toLong
      }
    }

    "leave no cursor and no busy connection behind reads that stop early" in {
      given Streamable[S, Person] = streamable

      loading { server =>
        val mark = s"stopped-$runtimeName"

        together(16, 480)(n => run(taking(server.people.find().comment(mark).stream, 1 + n)))

        server.left(mark) shouldBe (0, 0)
      }
    }

    "give the connection back when a read takes longer than its limit" in {
      loading { server =>
        val F        = effectInstance
        val mark     = s"late-$runtimeName"
        val limited  = run(MongoClient.fromClient[F, S](server.client.underlying)(using F, bridge(RsBridgeConfig.default.withTimeout(3.millis))))
        val people   = run(F.flatMap(limited.getDatabase(server.database.name))(_.getCollection[Person]("people")))
        val outcomes = together(8, 160)(_ => run(F.attempt(people.find().comment(mark).all)))

        outcomes.collect { case Left(error) => error }.foreach(_ shouldBe a[RsBridgeError.Timeout])
        outcomes.count(_.isLeft) should be > 100
        server.left(mark) shouldBe (0, 0)
      }
    }

    "keep every transfer whole when its transaction is canceled at any moment" in {
      loading { server =>
        given F: Effect[F]   = effectInstance
        given RsBridge[F, S] = bridge(RsBridgeConfig.default)

        val accounts = run(server.database.getCollection[Person]("accounts"))
        run(accounts.drop)
        run(accounts.insertMany((0 until 16).map(n => Person(s"account-$n", 1000)))): Unit

        together(8, 320) { n =>
          val (from, to) = (s"account-${n % 8}", s"account-${8 + n % 8}")
          val transfer   = server.client.withTransaction {
            F.flatMap(accounts.updateOne(named.equalTo(from), age.inc(-1)))(_ => F.void(accounts.updateOne(named.equalTo(to), age.inc(1))))
          }
          val cancel     = starting(transfer)
          pause(40.millis)
          cancel()
        }

        eventually(server.openTransactions == 0) shouldBe true
        server.left("no cursor here")._1 shouldBe 0

        val balances = run(accounts.find().all).map(_.age)
        balances.sum shouldBe 16000
        balances.toSet should not be Set(1000)
      }
    }

    "write whole chunks when copying one collection into another is canceled" in {
      given Streamable[S, Person] = streamable

      loading { server =>
        given F: Effect[F]   = effectInstance
        given RsBridge[F, S] = bridge(RsBridgeConfig.default)

        val mark    = s"copied-$runtimeName"
        val written = together(4, 24) { n =>
          val copy   = run(server.database.getCollection[Person](s"copy_$n"))
          run(copy.drop)
          val cancel = starting(F.void(copy.insertAll(server.people.find().comment(mark).stream, 500)))
          pause(200.millis)
          cancel()
          eventually(run(copy.count()) % 500 == 0) shouldBe true
          run(copy.count())
        }

        server.left(mark) shouldBe (0, 0)
        written.max should be > 0L
        written.min should be < Stored.toLong
      }
    }

    "answer each of many concurrent callers with its own document" in {
      loading { server =>
        val written = run(server.database.getCollection[Person]("written"))
        run(written.drop)

        val found = together(64, 3200) { n =>
          val name = s"writer-$n"
          run(written.insertOne(Person(name, n))): Unit
          run(written.updateOne(named.equalTo(name), age.inc(1))): Unit
          (n, run(server.people.find(age.equalTo(n)).first).map(_.name), run(written.find(age.equalTo(n + 1)).all).exists(_.name == name))
        }

        found.filterNot((n, person, own) => person.contains(s"person-$n") && own) shouldBe Nil
        run(written.count()) shouldBe 3200L
        server.left("no cursor here")._1 shouldBe 0
      }
    }
  }

object RuntimeLoadItSpec:
  val Stored: Int = 20000

  private val CurrentOp = BsonDocument.parse("""{"$currentOp": {"allUsers": true, "idleCursors": true}}""")

  final class Connections extends ConnectionPoolListener:
    private val out = AtomicInteger(0)

    override def connectionCheckedOut(event: ConnectionCheckedOutEvent): Unit = out.incrementAndGet(): Unit
    override def connectionCheckedIn(event: ConnectionCheckedInEvent): Unit   = out.decrementAndGet(): Unit

    def busy: Int = out.get

  private def pause(longest: FiniteDuration): Unit =
    TimeUnit.NANOSECONDS.sleep(ThreadLocalRandom.current().nextLong(longest.toNanos))

  private def eventually(condition: => Boolean): Boolean =
    val deadline = System.nanoTime() + 20.seconds.toNanos
    var met      = condition

    while !met && System.nanoTime() < deadline do
      Thread.sleep(50)
      met = condition

    met
  end eventually

  private def together[A](callers: Int, calls: Int)(call: Int => A): List[A] =
    val pool = Executors.newFixedThreadPool(callers)
    try
      val tasks = (0 until calls).map[Callable[A]](n => () => call(n))
      pool.invokeAll(tasks.asJava, 120, TimeUnit.SECONDS).asScala.map(_.get()).toList
    finally pool.shutdownNow(): Unit
