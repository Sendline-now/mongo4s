package mongo4s.ox

import java.nio.file.Path

import ox.useInScope
import com.mongodb.MongoClientSettings
import com.mongodb.reactivestreams.client.MongoClient as RSMongoClient

import mongo4s.{MongoClient, RsBridgeConfig}

import OxInstances.given

object MongoClientResource:

  private def closedWithScope(acquire: Direct[MongoClient[Direct, DirectFlow]]): Direct[MongoClient[Direct, DirectFlow]] =
    useInScope(acquire)(_.close)

  def fromClient(client: RSMongoClient)(using config: RsBridgeConfig): Direct[MongoClient[Direct, DirectFlow]] =
    closedWithScope(MongoClient.fromClient[Direct, DirectFlow](client))

  def fromSettings(settings: MongoClientSettings)(using config: RsBridgeConfig): Direct[MongoClient[Direct, DirectFlow]] =
    closedWithScope(MongoClient.fromSettings[Direct, DirectFlow](settings))

  def fromConnectionString(connectionString: String)(using config: RsBridgeConfig): Direct[MongoClient[Direct, DirectFlow]] =
    closedWithScope(MongoClient.fromConnectionString[Direct, DirectFlow](connectionString))

  def fromConnectionStringWithCa(connectionString: String, caFile: Path)(using config: RsBridgeConfig): Direct[MongoClient[Direct, DirectFlow]] =
    closedWithScope(MongoClient.fromConnectionStringWithCa[Direct, DirectFlow](connectionString, caFile))

  def fromConnectionStringWithMutualTls(connectionString: String, caFile: Path, certificateFile: Path, keyFile: Path)(using
      config: RsBridgeConfig
  ): Direct[MongoClient[Direct, DirectFlow]] =
    closedWithScope(MongoClient.fromConnectionStringWithMutualTls[Direct, DirectFlow](connectionString, caFile, certificateFile, keyFile))
