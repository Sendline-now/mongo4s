package mongo4s.benchmarks

import java.util.concurrent.TimeUnit
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.BenchmarkParams
import org.reactivestreams.{Publisher, Subscriber, Subscription}

import ox.supervised
import cats.effect.IO
import rapid.Task as RapidTask
import zio.{Runtime, Scope as ZScope, Task, Unsafe}
import org.bson.codecs.configuration.CodecRegistries
import com.mongodb.MongoClientSettings
import com.mongodb.client.model.{Filters, IndexOptions, Indexes, Updates}
import com.mongodb.reactivestreams.client.{MongoClients, MongoCollection as DriverCollection}
import kyo.{AllowUnsafe, Duration as KyoDuration, KyoApp, Sync as KyoSync}
import mongo4cats.zio.ZMongoClient
import mongo4cats.codecs.MongoCodecProvider
import mongo4cats.circe.deriveCirceCodecProvider
import mongo4cats.zio.json.deriveZioJsonCodecProvider
import mongo4cats.client.{GenericMongoClient, MongoClient as M4CClient}
import mongo4cats.operations.{Filter as M4CFilter, Update as M4CUpdate}

import mongo4s.zio.ZioStream
import mongo4s.cats.CatsStream
import mongo4s.rapid.RapidStream
import mongo4s.kyo.{KIO, KStream}
import mongo4s.ox.{Direct, DirectFlow}
import mongo4s.{Field, MongoClient, Streamable}

import scala.concurrent.duration.given
import scala.jdk.CollectionConverters.given
import cats.effect.unsafe.implicits.given
import mongo4s.zio.ZioInstances.given
import mongo4s.ox.OxInstances.given
import mongo4s.kyo.KyoInstances.given
import mongo4s.cats.CatsInstances.given
import mongo4s.rapid.RapidInstances.given

trait ClientOps:
  def findOne(id: String): Any
  def findUpTo(revision: Int, limit: Int): List[Order]
  def streamUpTo(revision: Int, limit: Int): Double
  def streamAll(): Double
  def insertOne(order: Order): Any
  def insertMany(orders: List[Order]): Any
  def updateOne(id: String, total: Double): Any
  def close(): Unit

object ClientOps:
  val Database  = "mongo4s_bench"
  val ReadFrom  = "orders"
  val WriteTo   = "inserted"
  val LongRead  = "history"
  val Documents = 1000
  val Many      = 100000

  private val Uri = "mongodb://127.0.0.1:27018"

  private given AllowUnsafe = AllowUnsafe.embrace.danger

  private type Run[F[*]]       = [A] => F[A] => A
  private type Sum[F[*], S[*]] = S[Order] => F[Double]

  private val runCats: Run[IO]         = [A] => (io: IO[A]) => io.unsafeRunSync()
  private val runZio: Run[Task]        = [A] => (task: Task[A]) => Unsafe.unsafe(u ?=> Runtime.default.unsafe.run(task).getOrThrow())
  private val runRapid: Run[RapidTask] = [A] => (task: RapidTask[A]) => task.sync()
  private val runKyo: Run[KIO]         = [A] => (io: KIO[A]) => KyoSync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(30.seconds))(io))

  private val runOx: Run[Direct] = [A] => (direct: Direct[A]) => supervised(direct)

  private val sumFs2: Sum[IO, [A] =>> fs2.Stream[IO, A]]                       = _.compile.fold(0.0)(_ + _.total)
  private val sumZio: Sum[Task, [A] =>> zio.stream.ZStream[Any, Throwable, A]] = _.runFold(0.0)(_ + _.total)
  private val sumRapid: Sum[RapidTask, RapidStream]                            = _.fold(0.0)((sum, order) => RapidTask.pure(sum + order.total))
  private val sumKyo: Sum[KIO, KStream]                                        = _.fold(0.0)(_ + _.total)

  private val sumOx: Sum[Direct, DirectFlow] = flow => flow.runFold(0.0)(_ + _.total)

  def named(stack: String): ClientOps =
    stack match
      case "driver"                  => driver()
      case "mongo4s-cats"            => mongo4s(runCats(MongoClient.fromConnectionString[IO, CatsStream[IO]](Uri)), runCats, sumFs2)
      case "mongo4s-zio"             => mongo4s(runZio(MongoClient.fromConnectionString[Task, ZioStream](Uri)), runZio, sumZio)
      case "mongo4s-rapid"           => mongo4s(runRapid(MongoClient.fromConnectionString[RapidTask, RapidStream](Uri)), runRapid, sumRapid)
      case "mongo4s-kyo"             => mongo4s(runKyo(MongoClient.fromConnectionString[KIO, KStream](Uri)), runKyo, sumKyo)
      case "mongo4s-ox"              => mongo4s(runOx(MongoClient.fromConnectionString[Direct, DirectFlow](Uri)), runOx, sumOx)
      case "mongo4cats-cats-circe"   => mongo4catsOnCats(deriveCirceCodecProvider[Order])
      case "mongo4cats-cats-ziojson" => mongo4catsOnCats(deriveZioJsonCodecProvider[Order])
      case "mongo4cats-zio-circe"    => mongo4catsOnZio(deriveCirceCodecProvider[Order])
      case "mongo4cats-zio-ziojson"  => mongo4catsOnZio(deriveZioJsonCodecProvider[Order])

  def driver(): DriverOps = DriverOps(Uri)

  private def mongo4s[F[*], S[*]](client: MongoClient[F, S], run: Run[F], sum: Sum[F, S])(using Streamable[S, Order]): ClientOps =
    new ClientOps:
      private val id       = Field.of[Order, String](_.id)
      private val total    = Field.of[Order, Double](_.total)
      private val revision = Field.of[Order, Int](_.revision)
      private val database = run(client.getDatabase(Database))
      private val orders   = run(database.getDirectCollection[Order](ReadFrom))
      private val inserted = run(database.getDirectCollection[Order](WriteTo))
      private val history  = run(database.getDirectCollection[Order](LongRead))

      def findOne(key: String): Any                      = run(orders.find(id.equalTo(key)).first)
      def findUpTo(number: Int, limit: Int): List[Order] = run(orders.find(revision.lt(number)).limit(limit).all).toList
      def streamUpTo(number: Int, limit: Int): Double    = run(sum(orders.find(revision.lt(number)).limit(limit).stream))
      def streamAll(): Double                            = run(sum(history.find().stream))
      def insertOne(order: Order): Any                   = run(inserted.insertOne(order))
      def insertMany(batch: List[Order]): Any            = run(inserted.insertMany(batch))
      def updateOne(key: String, value: Double): Any     = run(orders.updateOne(id.equalTo(key), total.set(value)))
      def close(): Unit                                  = run(client.close)

  private def mongo4catsOnCats(codec: MongoCodecProvider[Order]): ClientOps =
    val (client, release) = M4CClient.fromConnectionString[IO](Uri).allocated.unsafeRunSync()
    mongo4cats(client, runCats, sumFs2, () => release.unsafeRunSync())(using codec)

  private def mongo4catsOnZio(codec: MongoCodecProvider[Order]): ClientOps =
    val scope  = runZio(ZScope.make)
    val client = runZio(scope.extend(ZMongoClient.fromConnectionString(Uri)))
    mongo4cats(client, runZio, sumZio, () => runZio(scope.close(zio.Exit.unit)))(using codec)

  private def mongo4cats[F[*], S[*], R[*]](client: GenericMongoClient[F, S, R], run: Run[F], sum: Sum[F, S], release: () => Unit)(using
      MongoCodecProvider[Order]
  ): ClientOps =
    new ClientOps:
      private val database = run(client.getDatabase(Database))
      private val orders   = run(database.getCollectionWithCodec[Order](ReadFrom))
      private val inserted = run(database.getCollectionWithCodec[Order](WriteTo))
      private val history  = run(database.getCollectionWithCodec[Order](LongRead))

      def findOne(key: String): Any                      = run(orders.find(M4CFilter.eq("id", key)).first)
      def findUpTo(number: Int, limit: Int): List[Order] = run(orders.find(M4CFilter.lt("revision", number)).limit(limit).all).toList
      def streamUpTo(number: Int, limit: Int): Double    = run(sum(orders.find(M4CFilter.lt("revision", number)).limit(limit).stream))
      def streamAll(): Double                            = run(sum(history.find.stream))
      def insertOne(order: Order): Any                   = run(inserted.insertOne(order))
      def insertMany(batch: List[Order]): Any            = run(inserted.insertMany(batch))
      def updateOne(key: String, value: Double): Any     = run(orders.updateOne(M4CFilter.eq("id", key), M4CUpdate.set("total", value)))
      def close(): Unit                                  = release()

end ClientOps

final class DriverOps(uri: String) extends ClientOps:
  import ClientOps.*

  private val registry = CodecRegistries.fromRegistries(CodecRegistries.fromCodecs(Order.HandWritten), MongoClientSettings.getDefaultCodecRegistry)
  private val client   = MongoClients.create(uri)
  private val database = client.getDatabase(Database).withCodecRegistry(registry)

  private val orders: DriverCollection[Order]   = database.getCollection(ReadFrom, classOf[Order])
  private val inserted: DriverCollection[Order] = database.getCollection(WriteTo, classOf[Order])
  private val history: DriverCollection[Order]  = database.getCollection(LongRead, classOf[Order])

  def seed(): Unit =
    await(orders.drop())(0)((n, _) => n): Unit
    await(orders.createIndex(Indexes.ascending("id"), IndexOptions().unique(true)))(0)((n, _) => n): Unit
    await(orders.insertMany(List.tabulate(Documents)(Order.numbered).asJava))(0)((n, _) => n): Unit
    if await(history.countDocuments())(0L)((_, found) => found.longValue) != Many.toLong
    then
      await(history.drop())(0)((n, _) => n): Unit
      (0 until Many).grouped(10000).foreach(numbers => await(history.insertMany(numbers.map(Order.numbered).asJava))(0)((n, _) => n): Unit)

  def clearInserted(): Unit = await(inserted.drop())(0)((n, _) => n): Unit

  def findOne(key: String): Any                      = await(orders.find(Filters.eq("id", key)).first())(Option.empty[Order])((_, order) => Some(order))
  def findUpTo(number: Int, limit: Int): List[Order] =
    await(orders.find(Filters.lt("revision", number)).limit(limit))(List.newBuilder[Order])(_ += _).result()
  def streamUpTo(number: Int, limit: Int): Double    = await(orders.find(Filters.lt("revision", number)).limit(limit))(0.0)(_ + _.total)
  def streamAll(): Double                            = await(history.find())(0.0)(_ + _.total)
  def insertOne(order: Order): Any                   = await(inserted.insertOne(order))(0)((n, _) => n + 1)
  def insertMany(batch: List[Order]): Any            = await(inserted.insertMany(batch.asJava))(0)((n, _) => n + 1)
  def updateOne(key: String, value: Double): Any     = await(orders.updateOne(Filters.eq("id", key), Updates.set("total", value)))(0)((n, _) => n + 1)
  def close(): Unit                                  = client.close()

  private def await[A, B](publisher: Publisher[A])(zero: B)(add: (B, A) => B): B =
    val done = CompletableFuture[B]()
    publisher.subscribe(
      new Subscriber[A]:
        private var result = zero

        def onSubscribe(subscription: Subscription): Unit = subscription.request(Long.MaxValue)
        def onNext(element: A): Unit                      = result = add(result, element)
        def onError(error: Throwable): Unit               = done.completeExceptionally(error): Unit
        def onComplete(): Unit                            = done.complete(result): Unit
    )
    done.get()

end DriverOps

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
class ClientBenchmark:
  import ClientOps.*

  @Param(
    Array(
      "driver",
      "mongo4s-cats",
      "mongo4cats-cats-circe",
      "mongo4cats-cats-ziojson",
      "mongo4s-zio",
      "mongo4cats-zio-circe",
      "mongo4cats-zio-ziojson",
      "mongo4s-rapid",
      "mongo4s-kyo",
      "mongo4s-ox",
    )
  )
  var stack: String = uninitialized

  private val batch   = List.tabulate(100)(Order.numbered)
  private val counter = AtomicInteger(0)

  private var plain: DriverOps  = uninitialized
  private var client: ClientOps = uninitialized

  @Setup(Level.Trial)
  def setUp(running: BenchmarkParams): Unit =
    plain = ClientOps.driver()
    plain.seed()
    client = ClientOps.named(stack)
    require(client.findUpTo(10, Documents).sortBy(_.total) == List.tabulate(Documents)(Order.numbered), s"$stack does not read the orders back")
    if running.getBenchmark.endsWith("streamHundredThousand")
    then require(client.streamAll() == Many * 249.5 + Many.toLong * (Many - 1) / 2, s"$stack does not read the long collection back")

  @Setup(Level.Iteration)
  def clear(): Unit = plain.clearInserted()

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    client.close()
    plain.close()

  private def next(): Int = counter.getAndIncrement() % Documents

  @Benchmark def findOne(): Any               = client.findOne(s"order-${next()}")
  @Benchmark def findHundred(): Any           = client.findUpTo(10, 100)
  @Benchmark def findThousand(): Any          = client.findUpTo(10, Documents)
  @Benchmark def streamThousand(): Any        = client.streamUpTo(10, Documents)
  @Benchmark def streamHundredThousand(): Any = client.streamAll()
  @Benchmark def insertOne(): Any             = client.insertOne(Order.numbered(next()))
  @Benchmark def insertHundred(): Any         = client.insertMany(batch)
  @Benchmark def updateOne(): Any             = client.updateOne(s"order-${next()}", counter.get().toDouble + 0.5)
