package mongo4s

import mongo4s.bson.BsonError

export bridge4s.ExitCase

type Effect[F[*]]        = bridge4s.AsyncEffect[F]
type Streamable[S[*], A] = bridge4s.streams.Streamable[S, A]

object Effect:
  inline def apply[F[*]](using F: Effect[F]): F.type = F

  def fromEither[F[*], A](either: Either[BsonError, A])(using F: Effect[F]): F[A] =
    either.fold(error => F.raiseError(error.toThrowable), F.pure)

  def flatTraverse[F[*], A, B](values: List[A])(f: A => F[List[B]])(using F: Effect[F]): F[List[B]] =
    val reversed = values.foldLeft(F.pure(List.empty[List[B]])) { (acc, value) =>
      F.flatMap(acc)(chunks => F.map(f(value))(_ :: chunks))
    }

    F.map(reversed)(chunks => chunks.reverse.flatten)
  end flatTraverse

  def traverse_[F[*], A](values: List[A])(f: A => F[Unit])(using F: Effect[F]): F[Unit] = F.foreach(values)(f)

  def whenA[F[*]](condition: Boolean)(action: => F[Unit])(using F: Effect[F]): F[Unit] = F.whenA(condition)(action)
