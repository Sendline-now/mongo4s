package mongo4s.rapid

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.{Failure, Success, Try}
import scala.concurrent.duration.FiniteDuration

import rapid.Task

import mongo4s.{Effect, ExitCase}

trait TaskToEffectInstance:

  given rapidEffect: Effect[Task] = new Effect[Task]:
    def pure[A](a: A): Task[A]                                            = Task.pure(a)
    def delay[A](a: => A): Task[A]                                        = Task(a)
    def map[A, B](fa: Task[A])(f: A => B): Task[B]                        = fa.map(f)
    def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]              = fa.flatMap(f)
    def raiseError[A](error: Throwable): Task[A]                          = Task.error(error)
    def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A] = fa.handleError(f)

    override def suspend[A](fa: => Task[A]): Task[A] = Task.defer(fa)

    override def sleep(duration: FiniteDuration): Task[Unit] = Task.sleep(duration)

    override def race[A, B](first: Task[A], second: Task[B]): Task[Either[A, B]] =
      first.start.flatMap { one =>
        second.start.flatMap { other =>
          val settled = Task.completable[Either[A, B]]
          val done    = AtomicBoolean(false)

          def settle(outcome: Try[Either[A, B]]): Unit =
            settled.complete(outcome): Unit
            done.set(true)

          def waiting(pause: FiniteDuration): Task[Either[A, B]] =
            Task.defer {
              if TaskToEffectInstance.waitsOnThreads || done.get
              then settled
              else Task.sleep(pause).flatMap(_ => waiting((pause * 2).min(TaskToEffectInstance.LongestPause)))
            }

          one.onComplete(outcome => settle(outcome.map(Left(_))))
          other.onComplete(outcome => settle(outcome.map(Right(_))))

          waiting(TaskToEffectInstance.ShortestPause).attempt.flatMap(outcome => one.cancel.flatMap(_ => other.cancel).map(_ => outcome.get))
        }
      }

    def guaranteeCase[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] =
      fa.attempt.flatMap { outcome =>
        val exitCase = outcome match
          case Success(_)     => ExitCase.Succeeded
          case Failure(error) => ExitCase.Errored(error)

        runFinalizer(exitCase, finalizer).map(_ => outcome.get)
      }

object TaskToEffectInstance extends TaskToEffectInstance:
  private val VirtualThreadsSince: Int      = 21
  private val ShortestPause: FiniteDuration = FiniteDuration(1, TimeUnit.MILLISECONDS)
  private val LongestPause: FiniteDuration  = FiniteDuration(50, TimeUnit.MILLISECONDS)

  private val waitsOnThreads: Boolean = Runtime.version.feature >= VirtualThreadsSince
