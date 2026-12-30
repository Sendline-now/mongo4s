package mongo4s

import org.reactivestreams.Publisher

import mongo4s.internal.PublisherBridge

trait RsBridge[F[*], S[*]]:
  def one[A](publisher: => Publisher[A]): F[A]
  def option[A](publisher: => Publisher[A]): F[Option[A]]
  def list[A](publisher: => Publisher[A]): F[List[A]]
  def unit[A](publisher: => Publisher[A]): F[Unit]
  def stream[A](publisher: => Publisher[A])(using Streamable[S, A]): S[A]

  def liveStream[A](publisher: => Publisher[A])(using Streamable[S, A]): S[A] = stream(publisher)

  def foldChunks[A, B](elements: S[A], chunkSize: Int, initial: B)(step: (B, List[A]) => F[B])(using
      F: Effect[F],
      streamable: Streamable[S, A],
  ): F[B]

object RsBridge:
  inline def apply[F[*], S[*]](using instance: RsBridge[F, S]): instance.type = instance

  given publisherBridge: [F[*], S[*]] => (Effect[F], bridge4s.streams.StreamBridge[F, S], RsBridgeConfig) => RsBridge[F, S] = PublisherBridge[F, S]
