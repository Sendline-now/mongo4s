# Connecting

[← back to the README](../README.md) · [all guides](README.md)

How to build a client, use TLS with mounted certificate files, check that MongoDB is reachable, and set concerns,
timeouts and tracing.

* [Building a client](#building-a-client)
* [A private certificate authority](#a-private-certificate-authority)
* [Mutual TLS](#mutual-tls)
* [TLS with settings of your own](#tls-with-settings-of-your-own)
* [Health checks](#health-checks)
* [Read and write concerns](#read-and-write-concerns)
* [Timeouts](#timeouts)
* [Tracing](#tracing)

## Building a client

```scala
MongoClientResource.fromConnectionString[IO]("mongodb://localhost:27017").use { client =>
  client.getDatabase("myapp").flatMap(_.getDirectCollection[User]("users"))
}
```

Every runtime module has a `MongoClientResource` with the same constructors, wrapped in that runtime's resource type
(see [Runtimes](runtimes.md#acquiring-the-client)):

| Constructor | Use it when |
| --- | --- |
| `fromConnectionString(uri)` | a URI is all you need |
| `fromSettings(settings)` | you have a `MongoClientSettings`: pool tuning, read and write concerns, TLS, credentials |
| `fromClient(client)` | you already have a driver client |
| `fromConnectionStringWithCa(uri, caFile)` | the server certificate is signed by a private CA |
| `fromConnectionStringWithMutualTls(uri, caFile, certificateFile, keyFile)` | the server also asks for a client certificate |

`MongoClientResource.fromClient(client)` takes the driver client over. Releasing the resource closes it, so hand it a
client nothing else is still using.

`MongoClient.fromClient`, `fromSettings`, `fromConnectionString`, `fromConnectionStringWithCa` and
`fromConnectionStringWithMutualTls` return a bare `F[MongoClient[F, S]]`. Use them if you prefer to call `.close`
yourself.

A driver `CodecRegistry` set on `MongoClientSettings` is not how you plug a codec into `mongo4s`. See
[Codecs and the driver's registry](codecs.md#codecs-and-the-drivers-registry).

## A private certificate authority

If MongoDB uses a private certificate authority, pass its mounted PEM file when acquiring the client:

```scala
MongoClientResource.fromConnectionStringWithCa[IO](uri, caFile = Path.of("/etc/mongo-tls/ca.crt"))
```

Import `java.nio.file.Path`. The factory is available in all five runtimes and on `MongoClient`.

* It enables TLS and verifies the server hostname. A URI that turns TLS off, or that allows invalid hostnames, is
  refused.
* The file can contain one CA or a bundle.
* The file replaces the JDK's trust store for this client only. The client trusts the certificates in the file and
  nothing else, so a server with a publicly signed certificate, such as Atlas, is refused. Other clients in the JVM
  keep the default trust store.
* Credentials and replica-set options still come from the URI.
* The file is read on acquisition. Recreate the client after rotating the CA.
* The server certificate SANs have to include each DNS name the driver uses, including the member hostnames a replica
  set advertises.

## Mutual TLS

If the server also asks the client for a certificate, pass the certificate and its key as well. The files are the ones
a Kubernetes TLS secret or cert-manager mounts:

```scala
val tls = Path.of("/etc/mongo-tls")
MongoClientResource.fromConnectionStringWithMutualTls[IO](uri, caFile = tls.resolve("ca.crt"), certificateFile = tls.resolve("tls.crt"), keyFile = tls.resolve("tls.key"))
```

* The certificate file can carry the chain after the client certificate.
* The key can be PKCS#8 (`BEGIN PRIVATE KEY`), PKCS#1 RSA (`BEGIN RSA PRIVATE KEY`) or SEC1 EC
  (`BEGIN EC PRIVATE KEY`). That covers what openssl and cert-manager write.
* An encrypted key is refused with an `IOException` naming the file. Decrypt it first.
* The CA file and the URI checks work as they do above.

## TLS with settings of your own

To combine the CA with other settings, such as pool tuning or an application name, build the `SSLContext` yourself:

* `MongoTls.trustingCa(caFile)` builds the same context `fromConnectionStringWithCa` uses.
* `MongoTls.mutual(caFile, certificateFile, keyFile)` builds the mutual one.

Both read the files when called and throw an `IOException` naming the path if they cannot load them, so call them
inside the effect:

```scala
val settings = IO.blocking {
  MongoClientSettings
    .builder()
    .applyConnectionString(ConnectionString(uri))
    .applicationName("orders")
    .applyToSslSettings(_.enabled(true).context(MongoTls.trustingCa(caFile)): Unit)
    .build()
}

Resource.eval(settings).flatMap(MongoClientResource.fromSettings[IO])
```

## Health checks

| Call | Returns | Use it for |
| --- | --- | --- |
| `client.ping(timeout)` | `F[Boolean]` | a check that answers `false` when the server did not reply in time |
| `client.pingOrRaise(timeout)` | `F[Unit]` | a startup check that should fail the effect |
| `MongoClientResource.reachability(client, interval)` | a resource of `F[Boolean]` | a readiness probe that must not wait on the network (`mongo4s-cats` only) |

`ping` asks the server for `{ping: 1}`. The timeout is applied by the driver itself. `Duration.Zero` means no limit,
and a positive timeout below a millisecond is refused. `pingOrRaise` propagates the failure as a translated
[`MongoError`](errors.md), which carries the driver exception in its cause.

`reachability` pings once before it hands the resource over, then in the background once per interval, and gives
back the last answer. The interval is also the timeout of each ping:

```scala
MongoClientResource.reachability(client, 5.seconds).use { reachable =>
  reachable.flatMap(up => IO.println(s"mongo reachable: $up"))
}
```

## Read and write concerns

`MongoClientSettings` sets read and write concerns for the whole client. To narrow them, `MongoDatabase` and
`MongoCollection` both have `withReadConcern`, `withWriteConcern` and `withReadPreference`. Each returns a **new**
handle and leaves the one you have unchanged:

```scala
val durable = collection.withWriteConcern(WriteConcern.MAJORITY)
durable.insertOne(user)          // majority-acknowledged
collection.insertOne(other)      // still the client's default
```

* The derived handle is an ordinary `MongoCollection`, so per-operation control is chaining:
  `collection.withWriteConcern(w).insertOne(x)`.
* Concerns inherit from database to collection, as they do in the driver.
* A derived collection keeps the codec it was opened with, including the `WireCodec` that `getDirectCollection`
  registers.

Under an unacknowledged write concern (`w=0`) write results come back empty. See
[Write results](updates.md#unacknowledged-writes).

## Timeouts

`withTimeout(duration)` sets the driver's client-side operation timeout (`timeoutMS`) on a database or a collection:

```scala
val bounded = collection.withTimeout(500.millis)
bounded.find(adults).all          // fails as ExecutionTimeout after half a second in all
```

* Every operation through the handle has that long in all: server selection, the command, and reading its cursor.
* An operation that runs out fails as `MongoError.ExecutionTimeout`.
* `Duration.Zero` means no limit. A positive duration below a millisecond is refused, since the driver would round it
  to zero.
* Set on a database, it is inherited by the collections opened from it.
* The fake accepts it and ignores it, as it ignores `maxTime`.

`maxTime` on a query is the server-side limit for that one command. See [Queries](queries.md#options).

## Tracing

The driver reports its operations, commands and transactions to a Micrometer `ObservationRegistry`, and needs no help
from `mongo4s` for it:

1. Add `io.micrometer:micrometer-observation`.
2. Pass the registry in the settings.
3. Build the client with `fromSettings`.

The registry does nothing until it has a handler. This one prints each span:

```scala
// libraryDependencies += "io.micrometer" % "micrometer-observation" % "1.17.1"
val registry = ObservationRegistry.create()
registry.observationConfig().observationHandler(ObservationTextPublisher(println(_)))

MongoClientSettings
  .builder()
  .applyConnectionString(ConnectionString(uri))
  .observabilitySettings(MicrometerObservabilitySettings.builder().observationRegistry(registry).build())
  .build()
```

### Spans under a span of your own

This takes more care. The driver asks the registry for the current scope. The registry Micrometer ships keeps the
scope in a thread local, and a fiber changes threads. On `cats` and `zio`, a second operation inside one span then
loses its parent, or is given a span that has already ended. The scope has to live in the fiber.

On `cats`, run the JVM with `-Dcats.effect.trackFiberContext=true` and back the registry by an `IOLocal`:

```scala
final class FiberObservationRegistry(scope: ThreadLocal[Observation.Scope]) extends ObservationRegistry:
  private val config = ObservationRegistry.ObservationConfig()

  def observationConfig(): ObservationRegistry.ObservationConfig   = config
  def getCurrentObservationScope: Observation.Scope                = scope.get
  def setCurrentObservationScope(current: Observation.Scope): Unit = scope.set(current)
  def getCurrentObservation: Observation                           = Option(scope.get).map(_.getCurrentObservation).orNull

val registry: IO[ObservationRegistry] =
  IOLocal[Observation.Scope](null).map(local => FiberObservationRegistry(local.unsafeThreadLocal()))

def traced[A](registry: ObservationRegistry, name: String)(fa: IO[A]): IO[A] =
  IO(Observation.start(name, registry)).bracket { observation =>
    IO(observation.openScope()).bracket(_ => fa)(scope => IO(scope.close()))
  }(observation => IO(observation.stop()))
```

An integration test covers this recipe, streams included. There is no such recipe for `zio`, `kyo`, `rapid` and `ox` yet.
On those, spans inside a transaction are still grouped under the transaction's span.
