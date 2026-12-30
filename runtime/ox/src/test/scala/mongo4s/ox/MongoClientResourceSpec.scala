package mongo4s.ox

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import ox.{fork, sleep, supervised}
import com.mongodb.reactivestreams.client.MongoClient as RSMongoClient

import scala.concurrent.duration.given

final class MongoClientResourceSpec extends AnyWordSpec, Matchers:

  private def recordingClient(closed: AtomicInteger): RSMongoClient =
    Proxy
      .newProxyInstance(
        classOf[RSMongoClient].getClassLoader,
        Array(classOf[RSMongoClient]),
        new InvocationHandler:
          def invoke(proxy: Object, method: Method, args: Array[Object]): Object =
            if method.getName == "close" then closed.incrementAndGet(): Unit
            null,
      )
      .asInstanceOf[RSMongoClient]

  "MongoClientResource.fromClient" should {
    "keep the client open for the whole scope and close it once at the end" in {
      val closed = AtomicInteger(0)

      supervised {
        val _ = MongoClientResource.fromClient(recordingClient(closed))
        closed.get
      } shouldBe 0

      closed.get shouldBe 1
    }

    "close the client when the scope fails" in {
      val closed = AtomicInteger(0)
      val boom   = RuntimeException("boom")

      the[RuntimeException] thrownBy supervised[Unit] {
        val _ = MongoClientResource.fromClient(recordingClient(closed))
        throw boom
      } should be theSameInstanceAs boom

      closed.get shouldBe 1
    }

    "close the client only after the forks of its scope have ended" in {
      val closed = AtomicInteger(0)
      val seen   = AtomicInteger(-1)

      supervised {
        val _ = MongoClientResource.fromClient(recordingClient(closed))
        fork {
          try sleep(1.minute)
          finally seen.set(closed.get)
        }: Unit
        sleep(50.millis)
      }

      (seen.get, closed.get) shouldBe (0, 1)
    }
  }
