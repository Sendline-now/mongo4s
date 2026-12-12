package mongo4s.it

import java.util.concurrent.ConcurrentLinkedQueue

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import org.bson.BsonDocument
import cats.effect.{IO, IOLocal}
import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.observability.micrometer.MicrometerObservabilitySettings
import io.micrometer.observation.{Observation, ObservationHandler, ObservationRegistry}

import mongo4s.MongoClient
import mongo4s.cats.CatsStream

import scala.concurrent.duration.given
import scala.jdk.CollectionConverters.given
import mongo4s.cats.CatsInstances.given

object TracingItSpec:

  final class FiberObservationRegistry(scope: ThreadLocal[Observation.Scope]) extends ObservationRegistry:
    private val config = ObservationRegistry.ObservationConfig()

    def observationConfig(): ObservationRegistry.ObservationConfig   = config
    def getCurrentObservationScope: Observation.Scope                = scope.get
    def setCurrentObservationScope(current: Observation.Scope): Unit = scope.set(current)
    def getCurrentObservation: Observation                           = Option(scope.get).map(_.getCurrentObservation).orNull

  final class Recorder extends ObservationHandler[Observation.Context]:
    private val started = ConcurrentLinkedQueue[(String, Option[String])]()

    def spans: List[(String, Option[String])] = started.asScala.toList

    override def supportsContext(context: Observation.Context): Boolean = true

    override def onStart(context: Observation.Context): Unit =
      started.add((context.getContextualName, Option(context.getParentObservation).map(_.getContextView.getContextualName))): Unit

final class TracingItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import TracingItSpec.*

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]

  private def settings(registry: ObservationRegistry): MongoClientSettings =
    MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(container.getConnectionString))
      .observabilitySettings(MicrometerObservabilitySettings.builder().observationRegistry(registry).build())
      .build()

  private def traced[A](registry: ObservationRegistry, name: String)(fa: IO[A]): IO[A] =
    IO(Observation.createNotStarted(name, registry).contextualName(name).start()).bracket { observation =>
      IO(observation.openScope()).bracket(_ => fa)(scope => IO(scope.close()))
    }(observation => IO(observation.stop()))

  "the driver's spans" should {
    "belong to the caller's span for every operation in it, when the registry keeps its scope in the fiber" in {
      val recorder = Recorder()

      val program =
        for
          local      <- IOLocal[Observation.Scope](null)
          registry    = FiberObservationRegistry(local.unsafeThreadLocal())
          _           = registry.observationConfig().observationHandler(recorder)
          client     <- MongoClient.fromSettings[IO, S](settings(registry))
          database   <- client.getDatabase("traced")
          collection <- database.getCollection[BsonDocument]("people")
          _          <- traced(registry, "import")(collection.insertOne(BsonDocument()) *> IO.sleep(10.millis) *> collection.insertOne(BsonDocument()))
          _          <- traced(registry, "report")(collection.find().stream.compile.drain *> collection.count())
          _          <- client.close
        yield recorder.spans.filter((name, _) => name.contains("traced"))

      program
        .timeout(30.seconds)
        .asserting(
          _ shouldBe List(
            ("insert traced.people", Some("import")),
            ("insert traced.people", Some("import")),
            ("find traced.people", Some("report")),
            ("aggregate traced.people", Some("report")),
          )
        )
    }

    "be grouped under their transaction with the registry micrometer ships" in {
      val recorder = Recorder()
      val registry = ObservationRegistry.create()
      registry.observationConfig().observationHandler(recorder): Unit

      val program =
        for
          client     <- MongoClient.fromSettings[IO, S](settings(registry))
          database   <- client.getDatabase("grouped")
          collection <- database.getCollection[BsonDocument]("people")
          _          <- client.withTransaction {
                          collection.insertOne(BsonDocument()) *> IO.sleep(10.millis) *> collection.insertOne(BsonDocument())
                        }
          _          <- client.close
        yield recorder.spans.filter((name, _) => name.contains("grouped"))

      program
        .timeout(30.seconds)
        .asserting(_ shouldBe List.fill(2)(("insert grouped.people", Some("transaction"))))
    }
  }
