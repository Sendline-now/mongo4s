package mongo4s

import scala.annotation.unused

import org.reactivestreams.Publisher

trait RsBridge[F[*], S[*]]:
  def one[A](publisher: => Publisher[A]): F[A]
  def option[A](publisher: => Publisher[A]): F[Option[A]]
  def list[A](publisher: => Publisher[A]): F[List[A]]
  def unit[A](publisher: => Publisher[A]): F[Unit]
  def stream[A](publisher: => Publisher[A])(using Streamable[S, A]): S[A]

  def liveStream[A](publisher: => Publisher[A])(using Streamable[S, A]): S[A] = stream(publisher)

  def foldChunks[A, B](@unused elements: S[A], @unused chunkSize: Int, @unused initial: B)(
      @unused step: (B, List[A]) => F[B]
  )(using F: Effect[F], streamable: Streamable[S, A]): F[B] =
    F.raiseError(UnsupportedOperationException(s"${getClass.getName} does not fold a stream into chunks; override RsBridge.foldChunks to write from a stream"))

object RsBridge:
  inline def apply[F[*], S[*]](using instance: RsBridge[F, S]): instance.type = instance
