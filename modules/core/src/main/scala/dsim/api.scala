package dsim

import cats.effect.std.{Random, Supervisor}
import cats.effect.{IO, Resource}
import fs2.Chunk
import fs2.io.net.Socket

import scala.concurrent.duration.*

/** A network endpoint: a host (in a simulation, a node name) and a port. */
final case class Address(host: String, port: Int):
  override def toString: String = s"$host:$port"

/** The network of one node. Programs depend on this interface: [[Sim]] gives them a simulated network, [[NodeEnv.real]]
  * the real one.
  */
trait Net:
  /** The host name of this node. */
  def host: String

  /** Listens for stream (TCP-like) connections on `port`. */
  def bind(port: Int): Resource[IO, Listener]

  /** Opens a stream connection. Fails with an `IOException` ([[ConnectFailed]] in simulations) when nobody listens or
    * the host is unreachable.
    */
  def connect(to: Address): Resource[IO, Socket[IO]]

  /** Opens a datagram (UDP-like) endpoint on `port`: messages may be lost, duplicated or reordered. */
  def datagrams(port: Int): Resource[IO, DatagramEndpoint]

/** Accepts stream connections. */
trait Listener:
  def address: Address

  /** Waits for the next connection; the socket is closed when the resource is released. */
  def accept: Resource[IO, Socket[IO]]

  /** Accepts connections forever, handling each in its own fiber. Handler failures close that connection only.
    * Cancelling `serve` cancels every handler.
    */
  def serve(handler: Socket[IO] => IO[Unit]): IO[Nothing] =
    Supervisor[IO](await = false).use { supervisor =>
      accept.allocated
        .flatMap { (socket, release) =>
          supervisor.supervise(handler(socket).attempt.guarantee(release).void)
        }
        .foreverM
    }

/** Sends and receives datagrams. */
trait DatagramEndpoint:
  def address: Address
  def send(to: Address, bytes: Chunk[Byte]): IO[Unit]

  /** Waits for the next datagram and returns it with its sender. */
  def receive: IO[(Address, Chunk[Byte])]

/** The disk of one node: whole files addressed by path.
  *
  * Writes are durable only after [[sync]]. When a simulated node crashes, unsynced changes are lost; an unsynced append
  * may survive partially (a torn write).
  */
trait Disk:
  def read(path: String): IO[Option[Chunk[Byte]]]

  /** Replaces the content of `path`. */
  def write(path: String, bytes: Chunk[Byte]): IO[Unit]
  def append(path: String, bytes: Chunk[Byte]): IO[Unit]

  /** Makes the current content of `path` durable (fsync). */
  def sync(path: String): IO[Unit]
  def delete(path: String): IO[Unit]
  def list: IO[List[String]]

/** Everything a node program may use to talk to the outside world. In a simulation all of it is deterministic: the same
  * seed gives the same run.
  */
trait NodeEnv:
  def name: String
  def net: Net
  def disk: Disk

  /** Seeded in a simulation. */
  def random: Random[IO]

  /** Runs `fault` with the given probability, in simulations only (FoundationDB's BUGGIFY): use it to inject rare
    * behaviour (slow paths, spurious errors) that a real run never triggers.
    */
  def buggify(probability: Double)(fault: IO[Unit]): IO[Unit]

  /** True when running in a simulation. */
  def simulated: Boolean

object NodeEnv:
  /** The real environment: TCP and UDP through fs2, files under `dataDirectory`. The program that runs in [[Sim]] runs
    * here unchanged; `buggify` does nothing.
    */
  def real(name: String, dataDirectory: fs2.io.file.Path): Resource[IO, NodeEnv] = RealEnv(name, dataDirectory)

/** How the simulated network and disks behave. */
final case class SimConfig(
    /** One-way delay of each message, uniformly distributed. */
    minLatency: FiniteDuration = 1.millisecond,
    maxLatency: FiniteDuration = 20.milliseconds,
    /** Probability that a datagram is lost. */
    datagramLoss: Double = 0.0,
    /** Probability that a datagram is delivered twice. */
    datagramDuplication: Double = 0.0,
    /** How long a connection attempt to an unreachable (partitioned) node takes to fail. */
    connectTimeout: FiniteDuration = 1.second,
    /** On crash, keep a random prefix of unsynced appends instead of dropping them all. */
    tornWrites: Boolean = true,
    /** How often registered invariants are checked (they are also checked at the end). */
    invariantInterval: FiniteDuration = 50.milliseconds,
    /** Fail the simulation when a node program fails with an exception (not because of a crash). */
    failOnNodeError: Boolean = true,
    /** Events kept in the trace; older ones are discarded. */
    maxTraceEvents: Int = 200_000,
    /** Fiber steps allowed at one virtual instant before the run is reported as a busy loop. */
    maxStepsWithoutTime: Long = 1_000_000L
)

/** Random faults injected in the background by [[Simulation.chaos]]. */
final case class Chaos(
    /** Nodes the faults apply to; empty means every node started with `node`. */
    targets: Set[String] = Set.empty,
    /** Mean time between two faults (exponentially distributed). */
    meanTimeBetweenFaults: FiniteDuration = 2.seconds,
    /** Relative weights of each fault. */
    crashWeight: Int = 1,
    partitionWeight: Int = 1,
    /** How long a crashed node stays down, and how long a partition lasts (uniform up to these). */
    maxDowntime: FiniteDuration = 2.seconds,
    maxPartition: FiniteDuration = 3.seconds
)

/** A simulated connection was refused or timed out. */
final class ConnectFailed(message: String) extends java.io.IOException(message)

/** A simulated port is already bound. */
final class AddressInUse(message: String) extends java.io.IOException(message)

/** One thing that happened in a simulation, at a virtual time. */
final case class Event(time: FiniteDuration, kind: String, detail: String):
  override def toString: String =
    val nanos = time.toNanos
    val millis = s"${nanos / 1000000}.${"%03d".format((nanos % 1000000) / 1000)}" // locale-independent
    s"${" " * math.max(0, 10 - millis.length)}$millis ms  $kind${" " * math.max(1, 11 - kind.length)}$detail"

/** The outcome of a successful simulation. */
final case class SimResult[A](seed: Long, value: A, trace: Vector[Event]):
  /** A stable fingerprint of the run: equal for equal runs. */
  def fingerprint: Int = scala.util.hashing.MurmurHash3.orderedHash(trace.map(_.toString))

/** A failed simulation, with what is needed to reproduce it: `Sim.run(seed)(scenario)`. */
final class SimFailure(val seed: Long, val cause: Throwable, val trace: Vector[Event])
    extends RuntimeException(
      s"Simulation failed with seed $seed: ${cause.getMessage}\n" +
        s"Reproduce it with Sim.run(seed = ${seed}L)(...). Last events:\n" +
        trace.takeRight(30).mkString("  ", "\n  ", ""),
      cause
    )

/** A registered invariant returned false. */
final class InvariantViolation(val name: String, val time: FiniteDuration)
    extends RuntimeException(s"Invariant '$name' violated at ${time.toMillis} ms")

/** A simulation stopped with nothing left to run before its scenario finished: every fiber waits for something that
  * never happens.
  */
final class SimDeadlock extends RuntimeException("Deadlock: the scenario can not make progress")

/** Fibers kept running without virtual time advancing: some loop never sleeps or waits (for example a read loop that
  * ignores end of stream).
  */
final class SimLivelock(steps: Long)
    extends RuntimeException(s"Livelock: $steps fiber steps without time passing (a loop that never sleeps or blocks?)")

/** Two runs with the same seed produced different traces: some code uses real time, real threads or unseeded
  * randomness.
  */
final class NonDeterminism(val seed: Long, val firstDifference: Int, val left: Option[Event], val right: Option[Event])
    extends RuntimeException(
      s"Seed $seed is not deterministic: event #$firstDifference differs:\n  $left\n  $right\n" +
        "Use the node's net, disk and random, and IO.sleep / IO.realTime for time."
    )
