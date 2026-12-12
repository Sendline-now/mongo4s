package mongo4s.internal

import java.util.Base64
import java.math.BigInteger
import java.nio.file.Files
import java.security.KeyPairGenerator
import java.util.concurrent.{CompletableFuture, TimeUnit}
import java.security.interfaces.RSAPrivateCrtKey

import scala.util.Try

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

final class PemKeysSpec extends AnyWordSpec, Matchers:

  private val rsaKey: RSAPrivateCrtKey =
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(1024)
    generator.generateKeyPair().getPrivate match
      case rsa: RSAPrivateCrtKey => rsa
      case other                 => fail(s"expected an RSA key, got ${other.getAlgorithm}")

  private def element(tag: Int, content: Array[Byte]): Array[Byte] =
    val length =
      if content.length < 0x80
      then Array(content.length.toByte)
      else Array(0x82.toByte, (content.length >> 8).toByte, content.length.toByte)

    tag.toByte +: (length ++ content)

  private val der: Array[Byte] =
    val numbers = List(
      BigInteger.ZERO,
      rsaKey.getModulus,
      rsaKey.getPublicExponent,
      rsaKey.getPrivateExponent,
      rsaKey.getPrimeP,
      rsaKey.getPrimeQ,
      rsaKey.getPrimeExponentP,
      rsaKey.getPrimeExponentQ,
      rsaKey.getCrtCoefficient,
    )

    element(0x30, numbers.map(number => element(0x02, number.toByteArray)).reduce(_ ++ _))

  private def read(content: Array[Byte]) =
    val file = Files.createTempFile("mongo4s", ".key")
    val pem  = s"-----BEGIN RSA PRIVATE KEY-----\n${Base64.getMimeEncoder.encodeToString(content)}\n-----END RSA PRIVATE KEY-----\n"

    try PemKeys.read(Files.writeString(file, pem), null)
    finally Files.delete(file)
  end read

  private def refused(content: Array[Byte]): Throwable =
    CompletableFuture.supplyAsync(() => Try(read(content)).failed.get).get(5, TimeUnit.SECONDS)

  "a PKCS#1 key" should {
    "be read" in {
      read(der).getEncoded shouldBe rsaKey.getEncoded
    }

    "be refused wherever it is cut off" in {
      (1 until der.length by 7).foreach { length =>
        withClue(length)(refused(der.take(length)) shouldBe an[IllegalArgumentException])
      }
    }

    "be refused when a length is negative, larger than the key, indefinite or too wide" in {
      val lengths = List(
        Array(0x84, 0xff, 0xff, 0xff, 0xff),
        Array(0x84, 0x7f, 0xff, 0xff, 0xff),
        Array(0x80),
        Array(0x88, 0, 0, 0, 0, 0, 0, 0, 1),
        Array(0xff),
      ).map(_.map(_.toByte))

      lengths.foreach { length =>
        val nested = 0x02.toByte +: (length ++ Array[Byte](1, 2, 3))

        refused(0x30.toByte +: (length ++ der.drop(4))) shouldBe an[IllegalArgumentException]
        refused(element(0x30, nested)) shouldBe an[IllegalArgumentException]
      }
    }

    "end in a key or an error, never in a hang, when any byte is wrong" in {
      val ended = CompletableFuture.supplyAsync { () =>
        der.indices.by(3).map(index => Try(read(der.updated(index, (der(index) ^ 0xff).toByte)))).size
      }

      ended.get(60, TimeUnit.SECONDS) should be > 100
    }
  }
