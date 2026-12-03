package mongo4s.rapid

import java.nio.file.Path

import rapid.Task
import com.mongodb.MongoClientSettings
import com.mongodb.reactivestreams.client.MongoClient as RSMongoClient

import mongo4s.{MongoClient, RsBridgeConfig}

import RapidInstances.given

object MongoClientResource:

  private def withClient[A](
      acquire: Task[MongoClient[Task, RapidStream]]
  )(use: MongoClient[Task, RapidStream] => Task[A]): Task[A] =
    acquire.flatMap(client => Task(use(client)).flatMap(identity).guarantee(client.close))

  def fromClient[A](client: RSMongoClient)(use: MongoClient[Task, RapidStream] => Task[A])(using config: RsBridgeConfig): Task[A] =
    withClient(MongoClient.fromClient[Task, RapidStream](client))(use)

  def fromSettings[A](settings: MongoClientSettings)(use: MongoClient[Task, RapidStream] => Task[A])(using config: RsBridgeConfig): Task[A] =
    withClient(MongoClient.fromSettings[Task, RapidStream](settings))(use)

  def fromConnectionString[A](connectionString: String)(use: MongoClient[Task, RapidStream] => Task[A])(using
      config: RsBridgeConfig
  ): Task[A] =
    withClient(MongoClient.fromConnectionString[Task, RapidStream](connectionString))(use)

  def fromConnectionStringWithCa[A](connectionString: String, caFile: Path)(use: MongoClient[Task, RapidStream] => Task[A])(using
      config: RsBridgeConfig
  ): Task[A] =
    withClient(MongoClient.fromConnectionStringWithCa[Task, RapidStream](connectionString, caFile))(use)

  def fromConnectionStringWithMutualTls[A](connectionString: String, caFile: Path, certificateFile: Path, keyFile: Path)(
      use: MongoClient[Task, RapidStream] => Task[A]
  )(using config: RsBridgeConfig): Task[A] =
    withClient(MongoClient.fromConnectionStringWithMutualTls[Task, RapidStream](connectionString, caFile, certificateFile, keyFile))(use)
