package mongo4s.repositories

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import com.mongodb.{ReadConcern, WriteConcern}
import org.bson.{BsonDateTime, BsonDocument, BsonInt64, BsonString}

import mongo4s.operations.*
import mongo4s.bson.{BsonDocumentCodec, BsonError, BsonField}
import mongo4s.{Effect, Field, MongoCollection, MongoDatabase, MongoError}

trait Leases[F[*]]:
  def acquire(name: String, owner: String, ttl: FiniteDuration): F[Option[Lease]]
  def renew(lease: Lease, ttl: FiniteDuration): F[Option[Lease]]
  def release(lease: Lease): F[Boolean]
  def current(name: String): F[Option[Lease]]

  def hold[A](using
      F: Effect[F]
  )(
      name: String,
      owner: String,
      ttl: FiniteDuration,
      onReleaseFailure: Throwable => F[Unit] = (_: Throwable) => F.unit,
  )(job: Lease => F[A]): F[Option[A]] =
    LeaseKeeper(this, ttl, onReleaseFailure).hold(name, owner)(job)

final class LeaseLost(val lease: Lease, cause: Option[Throwable]) extends RuntimeException(
      s"the lease ${lease.name} ran out or was taken from ${lease.owner}, who held token ${lease.token}, before its job was done",
      cause.orNull,
    )

final case class Lease(name: String, owner: String, token: Long, expiresAt: Instant)

object Lease:
  val OwnerField: String     = "owner"
  val TokenField: String     = "token"
  val ExpiresAtField: String = "expiresAt"

  given codec: BsonDocumentCodec[Lease] =
    BsonDocumentCodec.make(
      lease =>
        BsonDocument(BsonField.Id, BsonString(lease.name))
          .append(OwnerField, BsonString(lease.owner))
          .append(TokenField, BsonInt64(lease.token))
          .append(ExpiresAtField, BsonDateTime(lease.expiresAt.toEpochMilli)),
      document =>
        List(BsonField.Id, OwnerField, TokenField, ExpiresAtField).find(field => !document.containsKey(field)) match
          case Some(missing) => Left(BsonError.MissingField(missing))
          case None          =>
            val (name, owner, token, expiresAt) =
              (document.get(BsonField.Id), document.get(OwnerField), document.get(TokenField), document.get(ExpiresAtField))

            if name.isString && owner.isString && token.isNumber && expiresAt.isDateTime
            then
              Right(
                Lease(name.asString.getValue, owner.asString.getValue, token.asNumber.longValue, Instant.ofEpochMilli(expiresAt.asDateTime.getValue))
              )
            else
              Left(
                BsonError.InvalidValue(
                  s"a lease is a string name and owner, a number token and a date, got ${List(name, owner, token, expiresAt).map(_.getBsonType).mkString(", ")}"
                )
              )
            ,
    )

open class MongoLeases[F[*], S[*]](protected val collection: MongoCollection[F, S, Lease])(using F: Effect[F]) extends Leases[F]:

  private val nameField      = Field.stored[Lease, String](BsonField.Id)
  private val ownerField     = Field.stored[Lease, String](Lease.OwnerField)
  private val tokenField     = Field.stored[Lease, Long](Lease.TokenField)
  private val expiresAtField = Field.stored[Lease, Instant](Lease.ExpiresAtField)

  private val returningLease = FindOneAndUpdateOptions.default[Lease]

  def acquire(name: String, owner: String, ttl: FiniteDuration): F[Option[Lease]] =
    withTtl(ttl) {
      val expired = expiresAtField.expr.lte(Expr.now)
      val free    = expired || ownerField.expr.equalTo(Expr.lit(owner))
      val taken   =
        Update.pipeline(
          Stage.addFields[Lease](
            Lease.OwnerField     := Expr.cond(free, Expr.lit(owner), ownerField.expr),
            Lease.TokenField     := Expr.cond(expired, tokenField.expr.orElse(Expr.lit(0L)) + Expr.lit(1L), tokenField.expr),
            Lease.ExpiresAtField := Expr.cond(free, expiresAfter(ttl), expiresAtField.expr),
          )
        )

      val granted = collection.findOneAndUpdate(nameField.equalTo(name), taken, returningLease.withUpsert)

      F.handleErrorWith(F.map(granted)(_.filter(_.owner == owner))) { error =>
        MongoError.translate(error) match
          case _: MongoError.DuplicateKey => F.pure(None)
          case _                          => F.raiseError(error)
      }
    }

  def renew(lease: Lease, ttl: FiniteDuration): F[Option[Lease]] =
    withTtl(ttl) {
      collection.findOneAndUpdate(held(lease), Update.pipeline(Stage.addFields[Lease](Lease.ExpiresAtField := expiresAfter(ttl))), returningLease)
    }

  def release(lease: Lease): F[Boolean] =
    F.map(collection.updateOne(held(lease), Update.pipeline(Stage.addFields[Lease](Lease.ExpiresAtField := Expr.now))))(_.matchedCount > 0)

  def current(name: String): F[Option[Lease]] =
    collection.find(nameField.equalTo(name) && live).first

  private def live: Filter[Lease] = Filter.expr(expiresAtField.expr.gt(Expr.now))

  private def held(lease: Lease): Filter[Lease] =
    nameField.equalTo(lease.name) && ownerField.equalTo(lease.owner) && tokenField.equalTo(lease.token) && live

  private def expiresAfter(ttl: FiniteDuration): Expr[Any, Instant] =
    Expr.now.plus(DateUnit.Millisecond, Expr.lit(ttl.toMillis))

  private def withTtl[A](ttl: FiniteDuration)(granted: => F[A]): F[A] =
    if ttl.toMillis < 1
    then F.raiseError(IllegalArgumentException(s"a lease lasts at least a millisecond, got a ttl of $ttl"))
    else F.suspend(granted)

object MongoLeases:
  val DefaultCollection: String = "leases"

  def create[F[*], S[*]](database: MongoDatabase[F, S], collectionName: String = DefaultCollection)(using F: Effect[F]): F[MongoLeases[F, S]] =
    F.map(database.getCollection[Lease](collectionName))(leases => MongoLeases(leases.withWriteConcern(WriteConcern.MAJORITY).withReadConcern(ReadConcern.MAJORITY)))
