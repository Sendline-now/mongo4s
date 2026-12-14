package mongo4s.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import fs2.Stream
import cats.effect.IO
import org.bson.{BsonDocument, BsonInt32}

import mongo4s.cats.CatsStream
import mongo4s.{MongoClient, MongoCollection, MongoError}
import mongo4s.operations.InsertManyOptions

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given

final class InsertAllItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]

  private def withCollection[A](name: String)(use: MongoCollection[IO, S, BsonDocument] => IO[A]): IO[A] =
    MongoClient
      .fromConnectionString[IO, S](container.getConnectionString)
      .flatMap { client =>
        client.getDatabase("insert_all").flatMap(_.getCollection[BsonDocument](name)).flatMap(use).guarantee(client.close)
      }
      .timeout(60.seconds)

  private def numbered(from: Int, to: Int): Stream[IO, BsonDocument] =
    Stream.range(from, to + 1).map(n => BsonDocument("_id", BsonInt32(n)))

  "insertAll" should {
    "write a stream that spans several chunks and count every document" in {
      withCollection("spans_chunks") { collection =>
        for
          written <- collection.insertAll(numbered(1, 2500), chunkSize = 1000)
          stored  <- collection.count()
        yield (written, stored) shouldBe (2500L, 2500L)
      }
    }

    "report a failure in a later chunk by its position in the whole stream, with what was written before it" in {
      withCollection("later_chunk_fails") { collection =>
        for
          _      <- collection.insertOne(BsonDocument("_id", BsonInt32(1503)))
          failed <- collection.insertAll(numbered(1, 3000), chunkSize = 1000).attempt
          stored <- collection.count()
        yield failed match
          case Left(error: MongoError.BulkWriteFailed) =>
            error.failures.map(failure => (failure.index, failure.isDuplicateKey)) shouldBe List((1502, true))
            error.failureIndexes shouldBe List(1502L)
            error.result.insertedCount shouldBe 1502L
            stored shouldBe 1503L
          case other                                   => fail(s"expected a BulkWriteFailed, got $other")
      }
    }

    "keep writing an unordered chunk past a duplicate, and still stop the stream after it" in {
      withCollection("unordered_chunk") { collection =>
        for
          _      <- collection.insertOne(BsonDocument("_id", BsonInt32(5)))
          failed <- collection.insertAll(numbered(1, 30), chunkSize = 10, options = InsertManyOptions.unordered).attempt
          stored <- collection.count()
        yield failed match
          case Left(error: MongoError.BulkWriteFailed) =>
            error.failures.map(_.index) shouldBe List(4)
            error.failureIndexes shouldBe List(4L)
            error.result.insertedCount shouldBe 9L
            stored shouldBe 10L
          case other                                   => fail(s"expected a BulkWriteFailed, got $other")
      }
    }
  }
