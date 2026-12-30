import sbt.*

object Dependencies {

  object Versions {
    val scala3     = "3.9.0"
    val scala3Next = "3.10.1"

    val bridge4s = "1.0.0"

    val mongo = "5.17.0"

    val cats              = "2.13.0"
    val catsEffect3       = "3.7.2"
    val catsEffectTesting = "1.8.0"
    val fs2               = "3.16.0"

    val zio                       = "2.1.28"
    val zioPrelude                = "1.0.0-RC49"
    val zioInteropReactiveStreams = "2.0.2"

    val kyo = "1.0.0-RC7"

    val rapid = "2.10.0"

    val ox = "1.1.3"

    val medeia  = "1.0.10"
    val zioBson = "1.0.12"
    val calypso = "0.7.0"

    val mongo4cats = "0.8.0"
    val circe      = "0.14.17"
    val zioSchema  = "1.9.2"

    val testcontainers = "2.0.5"
    val micrometer     = "1.18.1"

    val scalatest = "3.2.20"
  }

  object Benchmarks {
    val mongo4catsCore      = "io.github.kirill5k" %% "mongo4cats-core"       % Versions.mongo4cats
    val mongo4catsCirce     = "io.github.kirill5k" %% "mongo4cats-circe"      % Versions.mongo4cats
    val mongo4catsZio       = "io.github.kirill5k" %% "mongo4cats-zio"        % Versions.mongo4cats
    val mongo4catsZioJson   = "io.github.kirill5k" %% "mongo4cats-zio-json"   % Versions.mongo4cats
    val circeCore           = "io.circe"           %% "circe-core"            % Versions.circe
    val zioSchema           = "dev.zio"            %% "zio-schema"            % Versions.zioSchema
    val zioSchemaDerivation = "dev.zio"            %% "zio-schema-derivation" % Versions.zioSchema
    val zioSchemaBson       = "dev.zio"            %% "zio-schema-bson"       % Versions.zioSchema
  }

  object IntegrationTesting {
    val testcontainersMongo = "org.testcontainers" % "testcontainers-mongodb" % Versions.testcontainers % Test
    val micrometer          = "io.micrometer"      % "micrometer-observation" % Versions.micrometer
  }

  object Codecs {
    val medeia  = "de.megaera" %% "medeia"       % Versions.medeia
    val zioBson = "dev.zio"    %% "zio-bson"     % Versions.zioBson
    val calypso = "ru.m2"      %% "calypso-core" % Versions.calypso
  }

  object Bridge4s {
    val core       = "now.sendline" %% "bridge4s-core"        % Versions.bridge4s
    val fs2        = "now.sendline" %% "bridge4s-fs2"         % Versions.bridge4s
    val zioStreams = "now.sendline" %% "bridge4s-zio-streams" % Versions.bridge4s
    val kyo        = "now.sendline" %% "bridge4s-kyo"         % Versions.bridge4s
    val rapid      = "now.sendline" %% "bridge4s-rapid"       % Versions.bridge4s
    val ox         = "now.sendline" %% "bridge4s-ox"          % Versions.bridge4s
  }

  object Mongo {
    val bson           = "org.mongodb" % "bson"                           % Versions.mongo
    val driverCore     = "org.mongodb" % "mongodb-driver-core"            % Versions.mongo
    val driverReactive = "org.mongodb" % "mongodb-driver-reactivestreams" % Versions.mongo
  }

  object Cats {
    val catsCore = "org.typelevel" %% "cats-core" % Versions.cats

    val catsEffect3        = "org.typelevel" %% "cats-effect"                   % Versions.catsEffect3
    val catsEffect3Kernel  = "org.typelevel" %% "cats-effect-kernel"            % Versions.catsEffect3
    val catsEffect3Testing = "org.typelevel" %% "cats-effect-testing-scalatest" % Versions.catsEffectTesting % Test

    val fs2Core            = "co.fs2" %% "fs2-core"             % Versions.fs2
    val fs2ReactiveStreams = "co.fs2" %% "fs2-reactive-streams" % Versions.fs2

    val all: Seq[ModuleID] = Seq(Bridge4s.fs2, catsEffect3Kernel, fs2Core, catsEffect3 % Test, catsEffect3Testing)
  }

  object Zio {
    val zio                       = "dev.zio" %% "zio"                         % Versions.zio
    val zioStreams                = "dev.zio" %% "zio-streams"                 % Versions.zio
    val zioPrelude                = "dev.zio" %% "zio-prelude"                 % Versions.zioPrelude
    val zioInteropReactiveStreams = "dev.zio" %% "zio-interop-reactivestreams" % Versions.zioInteropReactiveStreams

    val all: Seq[ModuleID] = Seq(Bridge4s.zioStreams, zio, zioStreams)
  }

  object Kyo {
    val kyoCore            = "io.getkyo" %% "kyo-core"             % Versions.kyo
    val kyoData            = "io.getkyo" %% "kyo-data"             % Versions.kyo
    val kyoPrelude         = "io.getkyo" %% "kyo-prelude"          % Versions.kyo
    val kyoReactiveStreams = "io.getkyo" %% "kyo-reactive-streams" % Versions.kyo

    val all: Seq[ModuleID] = Seq(Bridge4s.kyo, kyoCore, kyoData, kyoPrelude)
  }

  object Rapid {
    val rapidCore = "com.outr" %% "rapid-core" % Versions.rapid
    val rapidTest = "com.outr" %% "rapid-test" % Versions.rapid % Test

    val all: Seq[ModuleID] = Seq(Bridge4s.rapid, rapidCore, rapidTest)
  }

  object Ox {
    val oxCore = "com.softwaremill.ox" %% "core" % Versions.ox

    val all: Seq[ModuleID] = Seq(Bridge4s.ox, oxCore)
  }

  object Testing {
    val scalatest = "org.scalatest" %% "scalatest" % Versions.scalatest % Test
    val scalactic = "org.scalactic" %% "scalactic" % Versions.scalatest % Test

    val all: Seq[ModuleID] = Seq(scalatest, scalactic)
  }

}
