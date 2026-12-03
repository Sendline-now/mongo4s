package mongo4s.kyo

import java.nio.file.Path

import kyo.{<, Abort, Async, Scope, Sync}
import com.mongodb.MongoClientSettings
import com.mongodb.reactivestreams.client.MongoClient as RSMongoClient

import mongo4s.{MongoClient, RsBridgeConfig}

import KyoInstances.given

object MongoClientResource:

  def fromClient(client: RSMongoClient)(using
      config: RsBridgeConfig
  ): MongoClient[KIO, KStream] < (Scope & Sync & Async & Abort[Throwable]) =
    Scope.acquireRelease(MongoClient.fromClient[KIO, KStream](client))(_.close)

  def fromSettings(settings: MongoClientSettings)(using
      config: RsBridgeConfig
  ): MongoClient[KIO, KStream] < (Scope & Sync & Async & Abort[Throwable]) =
    Scope.acquireRelease(MongoClient.fromSettings[KIO, KStream](settings))(_.close)

  def fromConnectionString(connectionString: String)(using
      config: RsBridgeConfig
  ): MongoClient[KIO, KStream] < (Scope & Sync & Async & Abort[Throwable]) =
    Scope.acquireRelease(MongoClient.fromConnectionString[KIO, KStream](connectionString))(_.close)

  def fromConnectionStringWithCa(connectionString: String, caFile: Path)(using
      config: RsBridgeConfig
  ): MongoClient[KIO, KStream] < (Scope & Sync & Async & Abort[Throwable]) =
    Scope.acquireRelease(MongoClient.fromConnectionStringWithCa[KIO, KStream](connectionString, caFile))(_.close)

  def fromConnectionStringWithMutualTls(connectionString: String, caFile: Path, certificateFile: Path, keyFile: Path)(using
      config: RsBridgeConfig
  ): MongoClient[KIO, KStream] < (Scope & Sync & Async & Abort[Throwable]) =
    Scope.acquireRelease(MongoClient.fromConnectionStringWithMutualTls[KIO, KStream](connectionString, caFile, certificateFile, keyFile))(_.close)
