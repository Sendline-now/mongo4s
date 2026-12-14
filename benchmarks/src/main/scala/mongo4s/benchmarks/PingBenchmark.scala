package mongo4s.benchmarks

import java.util.concurrent.TimeUnit

import scala.compiletime.uninitialized

import cats.effect.IO
import org.openjdk.jmh.annotations.*

import mongo4s.MongoClient
import mongo4s.cats.CatsStream

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given
import cats.effect.unsafe.implicits.given

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.SampleTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(3)
class PingBenchmark:
  private var client: MongoClient[IO, CatsStream[IO]] = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    client = MongoClient.fromConnectionString[IO, CatsStream[IO]]("mongodb://127.0.0.1:27018").unsafeRunSync()

  @Benchmark def ping(): Unit = client.pingOrRaise(5.seconds).unsafeRunSync()

  @TearDown(Level.Trial)
  def tearDown(): Unit = client.close.unsafeRunSync()
