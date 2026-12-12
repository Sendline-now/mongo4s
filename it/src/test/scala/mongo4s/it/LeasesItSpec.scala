package mongo4s.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import cats.effect.IO
import cats.syntax.all.*
import org.bson.BsonDocument

import mongo4s.cats.CatsStream
import mongo4s.{MongoClient, MongoDatabase}
import mongo4s.repositories.{Lease, MongoLeases}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given

final class LeasesItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]

  private def withLeases[A](name: String)(use: (MongoLeases[IO, S], MongoDatabase[IO, S]) => IO[A]): IO[A] =
    MongoClient
      .fromConnectionString[IO, S](container.getConnectionString)
      .flatMap { client =>
        client
          .getDatabase(name)
          .flatMap(database => MongoLeases.create[IO, S](database).flatMap(use(_, database)))
          .guarantee(client.close)
      }
      .timeout(30.seconds)

  "MongoLeases" should {
    "grant the first owner token one, expiring on the server's clock, and nobody else while it lasts" in {
      withLeases("leases_first") { (leases, _) =>
        for
          before  <- IO.realTimeInstant
          first   <- leases.acquire("digest", "pod-a", 30.seconds)
          after   <- IO.realTimeInstant
          second  <- leases.acquire("digest", "pod-b", 30.seconds)
          current <- leases.current("digest")
        yield
          first.map(lease => (lease.name, lease.owner, lease.token)) shouldBe Some(("digest", "pod-a", 1L))
          first.get.expiresAt.isAfter(before.plusSeconds(25)) shouldBe true
          first.get.expiresAt.isBefore(after.plusSeconds(35)) shouldBe true
          second shouldBe None
          current shouldBe first
      }
    }

    "store one document per name, with the expiry as a BSON date" in {
      withLeases("leases_shape") { (leases, database) =>
        for
          _        <- leases.acquire("digest", "pod-a", 30.seconds)
          raw      <- database.getCollection[BsonDocument](MongoLeases.DefaultCollection)
          document <- raw.find().first
        yield
          document.map(_.keySet.toArray.toList) shouldBe Some(List("_id", "owner", "token", "expiresAt"))
          document.exists(_.get("expiresAt").isDateTime) shouldBe true
      }
    }

    "extend the lease for the same owner and keep its token" in {
      withLeases("leases_reentrant") { (leases, _) =>
        for
          first  <- leases.acquire("digest", "pod-a", 2.seconds)
          _      <- IO.sleep(100.millis)
          second <- leases.acquire("digest", "pod-a", 30.seconds)
        yield
          second.map(_.token) shouldBe Some(1L)
          second.get.expiresAt.isAfter(first.get.expiresAt) shouldBe true
      }
    }

    "pass to another owner with the next token once it expires" in {
      withLeases("leases_expiry") { (leases, _) =>
        for
          _       <- leases.acquire("digest", "pod-a", 300.millis)
          _       <- IO.sleep(600.millis)
          current <- leases.current("digest")
          taken   <- leases.acquire("digest", "pod-b", 30.seconds)
        yield
          current shouldBe None
          taken.map(lease => (lease.owner, lease.token)) shouldBe Some(("pod-b", 2L))
      }
    }

    "renew only for the owner still holding that token" in {
      withLeases("leases_renew") { (leases, _) =>
        for
          stale   <- leases.acquire("digest", "pod-a", 300.millis).map(_.get)
          _       <- IO.sleep(600.millis)
          taken   <- leases.acquire("digest", "pod-b", 30.seconds).map(_.get)
          lost    <- leases.renew(stale, 30.seconds)
          renewed <- leases.renew(taken, 60.seconds)
        yield
          lost shouldBe None
          renewed.map(_.token) shouldBe Some(2L)
          renewed.get.expiresAt.isAfter(taken.expiresAt) shouldBe true
      }
    }

    "free the lease on release, so the next owner takes it at once with the next token" in {
      withLeases("leases_release") { (leases, _) =>
        for
          held     <- leases.acquire("digest", "pod-a", 30.seconds).map(_.get)
          wrong    <- leases.release(held.copy(token = held.token + 1))
          released <- leases.release(held)
          current  <- leases.current("digest")
          taken    <- leases.acquire("digest", "pod-b", 30.seconds)
        yield
          (wrong, released, current) shouldBe (false, true, None)
          taken.map(lease => (lease.owner, lease.token)) shouldBe Some(("pod-b", 2L))
      }
    }

    "not be renewed or released again once released" in {
      withLeases("leases_released") { (leases, _) =>
        for
          held    <- leases.acquire("digest", "pod-a", 30.seconds).map(_.get)
          _       <- leases.release(held)
          renewed <- leases.renew(held, 30.seconds)
          again   <- leases.release(held)
          taken   <- leases.acquire("digest", "pod-b", 30.seconds)
        yield
          (renewed, again) shouldBe (None, false)
          taken.map(_.owner) shouldBe Some("pod-b")
      }
    }

    "get a new token when the same owner takes it again after it expired, out of reach of the old one" in {
      withLeases("leases_same_owner") { (leases, _) =>
        for
          old      <- leases.acquire("digest", "pod-a", 300.millis).map(_.get)
          _        <- IO.sleep(600.millis)
          renewed  <- leases.renew(old, 30.seconds)
          again    <- leases.acquire("digest", "pod-a", 30.seconds)
          released <- leases.release(old)
          other    <- leases.acquire("digest", "pod-b", 30.seconds)
        yield
          again.map(_.token) shouldBe Some(2L)
          (renewed, released, other) shouldBe (None, false, None)
      }
    }

    "hand a new lease to exactly one of many owners racing for it, without raising" in {
      withLeases("leases_race") { (leases, _) =>
        (1 to 30).toList.parTraverse(i => leases.acquire("digest", s"pod-$i", 30.seconds)).map { granted =>
          granted.flatten.map(_.token) shouldBe List(1L)
        }
      }
    }

    "refuse a ttl below a millisecond before writing anything" in {
      withLeases("leases_ttl") { (leases, _) =>
        for
          refused <- leases.acquire("digest", "pod-a", 0.seconds).attempt
          current <- leases.current("digest")
        yield
          refused.left.toOption.get shouldBe an[IllegalArgumentException]
          current shouldBe None
      }
    }
  }
