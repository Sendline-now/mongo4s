package mongo4s.it.stream

import java.util.concurrent.ConcurrentLinkedQueue

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.event.{CommandListener, CommandStartedEvent}

import mongo4s.it.watch.WatchFixture
import mongo4s.{Effect, MongoClient, MongoCollection, RsBridge, RsBridgeConfig, Streamable}

import scala.jdk.CollectionConverters.given

trait RuntimeStreamBatchingItSpec[F[*], S[*]] extends AnyWordSpec, Matchers:
  import WatchFixture.Person
  import WatchFixture.Person.given
  import RuntimeStreamBatchingItSpec.{Commands, Stored}

  protected def runtimeName: String

  protected def effectInstance: Effect[F]
  protected def bridge(config: RsBridgeConfig): RsBridge[F, S]
  protected def streamable: Streamable[S, Person]

  protected def run[A](fa: F[A]): A
  protected def read(stream: S[Person], first: Option[Int]): List[Person]

  private def reading[A](config: RsBridgeConfig)(test: (MongoCollection[F, S, Person], Commands) => A): A =
    given Effect[F]      = effectInstance
    given RsBridge[F, S] = bridge(config)

    val commands = Commands()
    val settings = MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(WatchFixture.connectionString))
      .addCommandListener(commands)
      .build()
    val client   = run(MongoClient.fromSettings[F, S](settings))

    try
      val database   = run(client.getDatabase(s"stream_batching_${runtimeName.toLowerCase}"))
      val collection = run(database.getCollection[Person]("people"))

      if run(collection.count()) != Stored.toLong
      then
        run(collection.drop)
        (0 until Stored).grouped(5000).foreach(ages => run(collection.insertMany(ages.map(age => Person(s"person-$age", age)))): Unit)

      test(collection, commands)
    finally run(client.close)
    end try
  end reading

  s"a $runtimeName stream" should {

    "ask for more with every round trip, so that a long read takes few of them" in {
      given Streamable[S, Person] = streamable

      reading(RsBridgeConfig.default) { (collection, commands) =>
        val people = read(collection.find().stream, None)

        people.map(_.age).sorted shouldBe (0 until Stored).toList
        commands.batchSizes("find") shouldBe List(Some(256))
        commands.batchSizes("getMore") shouldBe List(512, 1024, 2048, 4096, 4096, 4096, 4096).map(Some(_))
      }
    }

    "read no more than the first buffer when only the first document is wanted" in {
      given Streamable[S, Person] = streamable

      reading(RsBridgeConfig.default) { (collection, commands) =>
        read(collection.find().stream, Some(1)) should have size 1

        commands.batchSizes("find") shouldBe List(Some(256))
        commands.batchSizes("getMore") shouldBe Nil
      }
    }

    "keep to one buffer size when it is told to" in {
      given Streamable[S, Person] = streamable

      reading(RsBridgeConfig.default.withBufferSize(1000)) { (collection, commands) =>
        read(collection.find().stream, None) should have size Stored.toLong

        commands.batchSizes("find") shouldBe List(Some(1000))
        commands.batchSizes("getMore").distinct shouldBe List(Some(1000))
      }
    }

    "leave the batch size to the query that sets one" in {
      given Streamable[S, Person] = streamable

      reading(RsBridgeConfig.default) { (collection, commands) =>
        read(collection.find().batchSize(3000).stream, None) should have size Stored.toLong

        commands.batchSizes("find") shouldBe List(Some(3000))
        commands.batchSizes("getMore").distinct shouldBe List(Some(3000))
      }
    }
  }

object RuntimeStreamBatchingItSpec:
  val Stored: Int = 20000

  final class Commands extends CommandListener:
    private val started = ConcurrentLinkedQueue[(String, Option[Int])]()

    override def commandStarted(event: CommandStartedEvent): Unit =
      event.getCommandName match
        case name @ ("find" | "getMore") =>
          started.add(name -> Option(event.getCommand.get("batchSize")).map(_.asNumber.intValue)): Unit
        case _                           => ()

    def batchSizes(command: String): List[Option[Int]] =
      started.asScala.toList.collect { case (`command`, size) => size }
