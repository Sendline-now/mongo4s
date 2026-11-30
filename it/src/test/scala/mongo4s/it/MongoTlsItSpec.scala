package mongo4s.it

import java.io.IOException
import java.nio.file.{Files, Path}

import cats.effect.IO
import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.containers.GenericContainer
import com.mongodb.{ConnectionString, MongoClientSettings}

import mongo4s.{MongoError, MongoTls}
import mongo4s.cats.MongoClientResource

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given

final class MongoTlsItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:

  private final class TlsMongo extends GenericContainer[TlsMongo]("mongo:8.2")

  private val container = new TlsMongo
  private val bootstrap =
    """set -eu
      |umask 077
      |cd /tmp
      |for name in ca other; do
      |  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=$name" -addext basicConstraints=critical,CA:TRUE -keyout "$name.key" -out "$name.pem"
      |done
      |openssl req -new -newkey rsa:2048 -nodes -subj /CN=mongo -keyout server.key -out server.csr
      |issue() {
      |  printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$2" > extensions
      |  openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 1 -extfile extensions -out "$1.crt"
      |  cat "$1.crt" server.key > "$1.pem"
      |}
      |issue server "$TEST_SAN"
      |issue mismatch DNS:other-mongo.invalid
      |mkdir /tmp/mismatch-db
      |mongod --fork --logpath /tmp/mismatch.log --dbpath /tmp/mismatch-db --port 27018 --bind_ip_all --tlsMode requireTLS \
      |  --tlsCertificateKeyFile /tmp/mismatch.pem --tlsCAFile /tmp/ca.pem --tlsAllowConnectionsWithoutCertificates
      |cat other.pem ca.pem > bundle.pem
      |exec mongod --bind_ip_all --tlsMode requireTLS --tlsCertificateKeyFile /tmp/server.pem --tlsCAFile /tmp/ca.pem --tlsAllowConnectionsWithoutCertificates
      |""".stripMargin

  private val directory = Files.createTempDirectory("mongo4s-tls")
  private val bundle    = directory.resolve("bundle.pem")
  private val other     = directory.resolve("other.pem")

  override def beforeAll(): Unit =
    val host = container.getHost
    val san  = if host.matches("[0-9.]+") || host.contains(":") then s"IP:$host" else s"DNS:$host"
    container.withExposedPorts(27017, 27018).withEnv("TEST_SAN", san).withCommand("bash", "-c", bootstrap).start()
    container.copyFileFromContainer("/tmp/bundle.pem", bundle.toString)
    container.copyFileFromContainer("/tmp/other.pem", other.toString)

  override def afterAll(): Unit =
    try container.stop()
    finally
      List(bundle, other, directory).foreach(path => Files.deleteIfExists(path): Unit)

  private def uriFor(port: Int) = s"mongodb://${container.getHost}:${container.getMappedPort(port)}/?directConnection=true&serverSelectionTimeoutMS=3000"

  private def uri = uriFor(27017)

  private def ping(connectionString: String, caFile: Path): IO[Boolean] =
    MongoClientResource.fromConnectionStringWithCa[IO](connectionString, caFile).use(_.ping(5.seconds))

  "fromConnectionStringWithCa" should {
    "enable TLS and trust the server when its CA is the second certificate in the mounted bundle" in {
      ping(uri, bundle).asserting(_ shouldBe true)
    }

    "trust the bundle through MongoTls.trustingCa in settings built by the caller" in {
      val settings =
        MongoClientSettings
          .builder()
          .applyConnectionString(ConnectionString(uri))
          .applicationName("mongo4s-tls")
          .applyToSslSettings(_.enabled(true).context(MongoTls.trustingCa(bundle)): Unit)
          .build()

      MongoClientResource.fromSettings[IO](settings).use(_.ping(5.seconds)).asserting(_ shouldBe true)
    }

    "refuse a server whose certificate was signed by another CA" in {
      ping(uri, other).asserting(_ shouldBe false)
    }

    "reject a trusted certificate issued for another host and preserve the driver diagnostic" in {
      val result =
        for
          _       <- MongoClientResource.fromConnectionStringWithCa[IO](uri, bundle).use(_.pingOrRaise(5.seconds))
          failure <- MongoClientResource.fromConnectionStringWithCa[IO](uriFor(27018), bundle).use(_.pingOrRaise(5.seconds)).attempt
        yield failure

      result.asserting {
        case Left(error: MongoError) =>
          error.cause.getMessage.toLowerCase(java.util.Locale.ROOT) should include("subject alternative")
        case other                   => fail(s"expected a MongoDB TLS hostname error, got $other")
      }
    }

    "keep the mounted CA local to the client that requested it" in {
      val open   = MongoClientResource.fromConnectionString[IO]
      val result =
        for
          trusted <- ping(uri, bundle)
          default <- open(s"$uri&tls=true").use(_.ping(5.seconds))
        yield (trusted, default)

      result.asserting(_ shouldBe (true, false))
    }

    "report the mounted path when certificate parsing fails" in {
      val broken = Files.createTempFile(directory, "invalid", ".pem")
      Files.writeString(broken, "invalid certificate")
      ping(uri, broken).attempt.guarantee(IO(Files.delete(broken))).asserting { result =>
        val error = result.swap.toOption.get
        error shouldBe a[IOException]
        error.getMessage should include(broken.toString)
      }
    }

    for option <- List("tls=false", "ssl=false", "tlsAllowInvalidHostnames=true", "tlsInsecure=true") do
      s"reject $option before reading the CA file" in {
        ping(s"$uri&$option", directory.resolve("missing.pem")).attempt.asserting { result =>
          result.swap.toOption.get shouldBe a[IllegalArgumentException]
        }
      }
  }
