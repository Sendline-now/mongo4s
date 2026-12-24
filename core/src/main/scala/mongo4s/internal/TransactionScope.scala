package mongo4s.internal

import java.util.{Collections, WeakHashMap}
import java.util.concurrent.{CompletableFuture, TimeUnit}

import org.reactivestreams.Publisher
import com.mongodb.reactivestreams.client.ClientSession

private[mongo4s] final class TransactionScope:
  private val settled = CompletableFuture[Unit]()
  private var running = 0
  private var ending  = false

  def settle(): CompletableFuture[Unit] =
    synchronized {
      ending = true
      if running == 0 then settled.complete(()): Unit
    }
    settled.completeOnTimeout((), TransactionScope.LongestWaitMillis, TimeUnit.MILLISECONDS)
  end settle

  def enter(): Boolean =
    synchronized {
      if !ending then running += 1
      !ending
    }

  def leave(): Unit =
    synchronized {
      running -= 1
      if ending && running == 0 then settled.complete(()): Unit
    }

private[mongo4s] object TransactionScope:
  val LongestWaitMillis: Long = 10000

  private val scopes = Collections.synchronizedMap(WeakHashMap[ClientSession, TransactionScope]())

  def open(session: ClientSession): TransactionScope =
    val scope = TransactionScope()
    scopes.put(session, scope): Unit
    scope

  def close(session: ClientSession, scope: TransactionScope): Unit =
    scopes.remove(session, scope): Unit

  def within[A](publisher: Publisher[A])(using session: Option[ClientSession]): Publisher[A] =
    session.flatMap(active => Option(scopes.get(active))) match
      case Some(scope) => ScopedPublisher(publisher, scope)
      case None        => publisher
