package mongo4s.it

import java.net.ServerSocket

import scala.concurrent.duration.given

import cats.effect.IO
import org.scalatest.BeforeAndAfterAll
import org.bson.{BsonDocument, BsonInt32}
import fs2.Stream as CatsStream
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.containers.GenericContainer

import mongo4s.MongoClient
import mongo4s.changestream.WatchOptions
import mongo4s.repositories.{MongoLeases, MongoWatchPositions}

import mongo4s.cats.CatsInstances.given

object PrimaryChangeItSpec:
  private val Members = 3

  final class ReplicaSet extends GenericContainer[ReplicaSet](MongoImage.Name):
    private val ports: List[Int] =
      val sockets = List.fill(Members)(ServerSocket(0))
      try sockets.map(_.getLocalPort)
      finally sockets.foreach(_.close())

    private val servers = ports.map { port =>
      s"mkdir -p /data/$port && mongod --port $port --dbpath /data/$port --replSet rs --bind_ip_all --wiredTigerCacheSizeGB 0.25 --logpath /data/$port/log --fork;"
    }

    ports.foreach(port => addFixedExposedPort(port, port))
    withCreateContainerCmdModifier(command => command.withEntrypoint("bash", "-c", s"${servers.mkString(" ")} sleep infinity"): Unit)

    def uri: String = s"mongodb://${ports.map(port => s"127.0.0.1:$port").mkString(",")}/?replicaSet=rs"

    def initiated(): Unit =
      val members = ports.zipWithIndex.map((port, index) => s"{_id: $index, host: '127.0.0.1:$port'}").mkString(", ")

      eventually(ports.forall(port => shell(port, "db.adminCommand({ping: 1}).ok").contains("1")))
      shell(ports.head, s"rs.initiate({_id: 'rs', members: [$members], settings: {electionTimeoutMillis: 3000}})"): Unit
      eventually(primary.isDefined)
      eventually(ports.forall(port => List("PRIMARY", "SECONDARY").exists(shell(port, "rs.status().members.find(m => m.self).stateStr").contains)))
    end initiated

    def stepDown(): Unit = changing(port => shell(port, "db.adminCommand({replSetStepDown: 20, secondaryCatchUpPeriodSecs: 5})"): Unit)

    def kill(): Unit = changing(port => execInContainer("bash", "-c", s"kill -9 $$(cat /data/$port/mongod.lock)"): Unit)

    private def primary: Option[Int] = ports.find(port => shell(port, "db.hello().isWritablePrimary").contains("true"))

    private def changing(change: Int => Unit): Unit =
      val before = primary.getOrElse(throw IllegalStateException("the replica set has no primary"))
      change(before)
      eventually(primary.exists(_ != before))

    private def shell(port: Int, script: String): String =
      execInContainer("mongosh", "--quiet", "--port", port.toString, "--eval", script).getStdout

    private def eventually(condition: => Boolean): Unit =
      val deadline = 60.seconds.fromNow

      while !condition do
        if deadline.isOverdue() then throw IllegalStateException("the replica set did not get there in time")
        Thread.sleep(200)

final class PrimaryChangeItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import PrimaryChangeItSpec.ReplicaSet

  type S[A] = CatsStream[IO, A]

  private val replicaSet = ReplicaSet()

  override def beforeAll(): Unit =
    replicaSet.start()
    replicaSet.initiated()

  override def afterAll(): Unit = replicaSet.stop()

  private def connected[A](test: MongoClient[IO, S] => IO[A]): IO[A] =
    MongoClient.fromConnectionString[IO, S](replicaSet.uri).bracket(test)(_.close)

  private def followedThrough(databaseName: String)(change: IO[Unit]): IO[List[Int]] =
    connected { client =>
      for
        database  <- client.getDatabase(databaseName)
        orders    <- database.getCollection[BsonDocument]("orders")
        positions <- MongoWatchPositions.create[IO, S](database)
        seen      <- IO.ref(List.empty[Int])
        last      <- IO.deferred[Unit]
        _         <- positions.begin("orders")
        reading    = positions.follow("orders", WatchOptions.default[BsonDocument])(orders.watch(_)) { event =>
                       val number = event.fullDocument.get.getInt32("_id").getValue
                       seen.update(_ :+ number) *> IO.whenA(number == 60)(last.complete(()).void)
                     }
        writing    =
          (from: Int, until: Int) => CatsStream.range(from, until).evalMap(n => orders.insertOne(BsonDocument("_id", BsonInt32(n))) *> IO.sleep(20.millis)).compile.drain
        reader    <- reading.start
        _         <- writing(1, 31)
        _         <- IO.both(writing(31, 61), change)
        _         <- IO.race(last.get, reader.joinWithNever).timeout(60.seconds)
        _         <- reader.cancel
        numbers   <- seen.get
      yield numbers.distinct
    }

  "a replica set that changes its primary" should {

    "leave a held lease with its owner, and the job running" in {
      connected { client =>
        for
          database <- client.getDatabase("leases")
          leases   <- MongoLeases.create[IO, S](database)
          held     <- leases.hold("digest", "pod-a", 12.seconds) { lease =>
                        IO.blocking(replicaSet.stepDown()) *> IO.sleep(5.seconds) *> leases.acquire("digest", "pod-b", 5.seconds).map(_ -> lease.token)
                      }
          after    <- leases.acquire("digest", "pod-b", 5.seconds)
        yield
          held.map(_._1) shouldBe Some(None)
          after.map(_.token) shouldBe held.map(_._2 + 1)
      }
    }

    "lose no event of a followed collection when the primary steps down" in {
      followedThrough("stepped")(IO.blocking(replicaSet.stepDown())).asserting(_ shouldBe (1 to 60).toList)
    }

    "lose no event of a followed collection when the primary dies" in {
      followedThrough("killed")(IO.blocking(replicaSet.kill())).asserting(_ shouldBe (1 to 60).toList)
    }
  }
