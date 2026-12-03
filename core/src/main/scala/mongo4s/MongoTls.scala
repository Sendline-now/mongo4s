package mongo4s

import java.io.IOException
import java.security.KeyStore
import java.nio.file.{Files, Path}
import java.security.cert.{CertificateFactory, X509Certificate}
import javax.net.ssl.{KeyManager, KeyManagerFactory, SSLContext, TrustManager, TrustManagerFactory}

import scala.util.Using
import scala.util.control.NonFatal

import mongo4s.internal.PemKeys

import scala.jdk.CollectionConverters.*

object MongoTls:

  def trustingCa(caFile: Path): SSLContext = context(null, trustManagers(caFile))

  def mutual(caFile: Path, certificateFile: Path, keyFile: Path): SSLContext =
    val chain    = certificates(certificateFile, "client certificates")
    val key      =
      try PemKeys.read(keyFile, chain.head)
      catch case NonFatal(error) => throw IOException(s"Could not load the MongoDB client key from $keyFile: ${error.getMessage}", error)
    val password = "mongo4s".toCharArray
    val keyStore = emptyStore
    keyStore.setKeyEntry("client", key, password, chain.toArray)
    val keys     = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    keys.init(keyStore, password)
    context(keys.getKeyManagers, trustManagers(caFile))
  end mutual

  private def trustManagers(caFile: Path): Array[TrustManager] =
    val trustStore = emptyStore
    certificates(caFile, "CA certificates").zipWithIndex.foreach { (certificate, index) =>
      trustStore.setCertificateEntry(s"ca-$index", certificate)
    }
    val trust      = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    trust.init(trustStore)
    trust.getTrustManagers

  private def certificates(file: Path, what: String): List[X509Certificate] =
    try
      Using.resource(Files.newInputStream(file)) { input =>
        val found = CertificateFactory.getInstance("X.509").generateCertificates(input).asScala.toList.collect { case certificate: X509Certificate => certificate }
        require(found.nonEmpty, s"the file contains no certificates")
        found
      }
    catch case NonFatal(error) => throw IOException(s"Could not load MongoDB $what from $file", error)

  private def emptyStore: KeyStore =
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, null)
    store

  private def context(keys: Array[KeyManager], trust: Array[TrustManager]): SSLContext =
    val context = SSLContext.getInstance("TLS")
    context.init(keys, trust, null)
    context
