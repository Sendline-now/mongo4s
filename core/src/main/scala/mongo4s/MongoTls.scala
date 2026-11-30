package mongo4s

import java.io.IOException
import java.security.KeyStore
import java.nio.file.{Files, Path}
import java.security.cert.CertificateFactory
import javax.net.ssl.{SSLContext, TrustManagerFactory}

import scala.util.Using
import scala.util.control.NonFatal
import scala.jdk.CollectionConverters.*

object MongoTls:

  def trustingCa(caFile: Path): SSLContext =
    val trustStore = KeyStore.getInstance("PKCS12")
    trustStore.load(null, null)

    try
      Using.resource(Files.newInputStream(caFile)) { input =>
        val certificates = CertificateFactory.getInstance("X.509").generateCertificates(input)
        require(!certificates.isEmpty, "the CA file contains no certificates")
        certificates.asScala.iterator.zipWithIndex.foreach { (certificate, index) =>
          trustStore.setCertificateEntry(s"ca-$index", certificate)
        }
      }
    catch case NonFatal(error) => throw IOException(s"Could not load MongoDB CA certificates from $caFile", error)

    val trust   = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    trust.init(trustStore)
    val context = SSLContext.getInstance("TLS")
    context.init(null, trust.getTrustManagers, null)
    context
  end trustingCa
