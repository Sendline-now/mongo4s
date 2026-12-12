package mongo4s.internal

import java.util.Base64
import java.math.BigInteger
import java.nio.file.{Files, Path}
import java.security.{KeyFactory, PrivateKey}
import java.security.cert.X509Certificate
import java.security.interfaces.ECPublicKey
import java.security.spec.{ECPrivateKeySpec, PKCS8EncodedKeySpec, RSAPrivateCrtKeySpec}

private[mongo4s] object PemKeys:

  private val MaxLengthBytes = 4

  private val Block = "(?s)-----BEGIN ([A-Z0-9 ]+)-----(.*?)-----END \\1-----".r

  def read(keyFile: Path, certificate: X509Certificate): PrivateKey =
    val blocks = Block.findAllMatchIn(Files.readString(keyFile)).map(found => found.group(1) -> found.group(2)).toList

    blocks.find(_._1.endsWith("PRIVATE KEY")) match
      case None                => throw IllegalArgumentException("the file contains no PEM private key")
      case Some((label, body)) =>
        if label == "ENCRYPTED PRIVATE KEY" || body.contains("Proc-Type:")
        then throw IllegalArgumentException("the key is encrypted; decrypt it first, for example with openssl pkcs8 -topk8 -nocrypt")
        else
          val der = Base64.getMimeDecoder.decode(body.trim)
          label match
            case "PRIVATE KEY"     => KeyFactory.getInstance(certificate.getPublicKey.getAlgorithm).generatePrivate(PKCS8EncodedKeySpec(der))
            case "RSA PRIVATE KEY" => rsa(der)
            case "EC PRIVATE KEY"  => ec(der, certificate)
            case other             => throw IllegalArgumentException(s"a $other is not supported; use PKCS#8, PKCS#1 RSA or SEC1 EC")
  end read

  private def rsa(der: Array[Byte]): PrivateKey =
    sequence(der).map((_, content) => BigInteger(content)) match
      case List(_, modulus, publicExponent, privateExponent, p, q, dp, dq, qInverse) =>
        KeyFactory.getInstance("RSA").generatePrivate(RSAPrivateCrtKeySpec(modulus, publicExponent, privateExponent, p, q, dp, dq, qInverse))
      case _                                                                         =>
        throw IllegalArgumentException("the RSA key is not a two-prime PKCS#1 key")

  private def ec(der: Array[Byte], certificate: X509Certificate): PrivateKey =
    (sequence(der), certificate.getPublicKey) match
      case ((0x02, _) :: (0x04, secret) :: _, certified: ECPublicKey) =>
        KeyFactory.getInstance("EC").generatePrivate(ECPrivateKeySpec(BigInteger(1, secret), certified.getParams))
      case (_, _: ECPublicKey)                                        => throw IllegalArgumentException("the EC key is not a SEC1 key")
      case _                                                          => throw IllegalArgumentException("the key is an EC key, but the certificate's key is not")

  private def sequence(der: Array[Byte]): List[(Int, Array[Byte])] =
    elements(der) match
      case List((0x30, content)) => elements(content)
      case _                     => throw IllegalArgumentException("the key is not a DER sequence")

  private def elements(content: Array[Byte]): List[(Int, Array[Byte])] =
    List.unfold(0) { at =>
      Option.when(at < content.length) {
        require(at + 1 < content.length, "the key is truncated")

        val first = content(at + 1) & 0xff
        val wide  = if first < 0x80 then 0 else first & 0x7f
        val start = at + 2 + wide
        require(first != 0x80 && wide <= MaxLengthBytes, "the key is not a DER sequence")
        require(start <= content.length, "the key is truncated")

        val length = if wide == 0 then first.toLong else content.slice(at + 2, start).foldLeft(0L)((length, byte) => (length << 8) | (byte & 0xff))
        require(start + length <= content.length, "the key is truncated")

        val end = start + length.toInt
        ((content(at) & 0xff, content.slice(start, end)), end)
      }
    }
