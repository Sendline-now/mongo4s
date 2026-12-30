package mongo4s.it

import java.util.concurrent.atomic.AtomicReference

import scala.util.Try
import scala.concurrent.TimeoutException

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.mongodb.MongoDBContainer

import com.mongodb.reactivestreams.client.ClientSession
import ox.{Ox, par, supervised, timeout}

import mongo4s.{MongoClient, MongoCollection}
import mongo4s.ox.{Direct, DirectFlow, MongoClientResource}

import scala.concurrent.duration.given
import mongo4s.ox.OxInstances.given

import TransactionItSpec.Person

final class OxTransactionItSpec extends AnyWordSpec, Matchers, BeforeAndAfterAll:

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  private def connected[A](test: Ox ?=> MongoClient[Direct, DirectFlow] => A): A =
    supervised(test(MongoClientResource.fromConnectionString(container.getConnectionString)))

  private def people(client: MongoClient[Direct, DirectFlow], name: String)(using Ox): MongoCollection[Direct, DirectFlow, Person] =
    client.getDatabase("ox_tx_it").getCollection[Person](name)

  private def closed(session: ClientSession): Boolean = Try(session.getServerSession).isFailure

  "MongoClient.withTransaction on ox" should {

    "commit every statement of a body written as plain code" in connected { client =>
      val collection = people(client, "commit")

      val inside = client.withTransaction {
        val _ = collection.insertOne(Person("carol", 40))
        val _ = collection.insertOne(Person("dave", 50))
        collection.count()
      }

      (inside, collection.count()) shouldBe (2L, 2L)
    }

    "roll back what was written before the body throws" in connected { client =>
      val collection = people(client, "abort")
      val boom       = RuntimeException("boom")

      the[RuntimeException] thrownBy client.withTransaction[Unit] {
        val _ = collection.insertOne(Person("erin", 60))
        throw boom
      } should be theSameInstanceAs boom

      collection.count() shouldBe 0L
    }

    "roll back at an ox timeout, and leave the document free to write" in connected { client =>
      val collection = people(client, "late")

      a[TimeoutException] should be thrownBy timeout(500.millis) {
        client.withTransaction {
          val _ = collection.insertOne(Person("frank", 70))
          Thread.sleep(60000)
        }
      }

      collection.count() shouldBe 0L
      val _ = timeout(5.seconds)(collection.insertOne(Person("frank", 70)))
      collection.count() shouldBe 1L
    }

    "roll back when a sibling computation fails" in connected { client =>
      val collection = people(client, "sibling")
      val boom       = RuntimeException("sibling")

      def write(): Unit =
        client.withTransaction {
          val _ = collection.insertOne(Person("grace", 80))
          Thread.sleep(60000)
        }

      def fail(): Unit =
        Thread.sleep(300)
        throw boom

      the[RuntimeException] thrownBy par(write(), fail()) should be theSameInstanceAs boom

      collection.count() shouldBe 0L
    }
  }

  "MongoClient.withSession on ox" should {
    "close its session after a body that succeeds, one that fails and one that is interrupted" in connected { client =>
      val seen = AtomicReference[List[ClientSession]](Nil)

      def remember()(using session: Option[ClientSession]): Unit = seen.updateAndGet(session.toList ++ _): Unit

      client.withSession(remember())
      a[RuntimeException] should be thrownBy client.withSession[Unit] { remember(); throw RuntimeException("boom") }
      a[TimeoutException] should be thrownBy timeout(200.millis)(client.withSession { remember(); Thread.sleep(60000) })

      seen.get.map(closed) shouldBe List(true, true, true)
    }
  }
