package mongo4s.internal

import java.nio.file.Path

import com.mongodb.{ConnectionString, MongoClientSettings}

import mongo4s.MongoTls

private[mongo4s] object MongoTlsSettings:

  def apply(connectionString: String, caFile: Path): MongoClientSettings =
    val uri = ConnectionString(connectionString)
    require(!java.lang.Boolean.FALSE.equals(uri.getSslEnabled), "MongoDB TLS cannot be disabled when a CA file is supplied")
    require(!java.lang.Boolean.TRUE.equals(uri.getSslInvalidHostnameAllowed), "MongoDB hostname verification is required when a CA file is supplied")

    val context = MongoTls.trustingCa(caFile)

    MongoClientSettings
      .builder()
      .applyConnectionString(uri)
      .applyToSslSettings { settings =>
        settings.enabled(true).context(context): Unit
      }
      .build()
  end apply
