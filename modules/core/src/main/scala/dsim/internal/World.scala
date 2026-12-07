package dsim.internal

import cats.effect.std.{Queue, Random, Supervisor}
import cats.effect.{Deferred, FiberIO, IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.{GenSocketAddress, IpAddress, Ipv4Address, Port, SocketAddress}
import dsim.*
import fs2.io.net.{Socket, SocketOption}
import fs2.{Chunk, Pipe, Stream}

import java.io.IOException
import scala.collection.mutable
import scala.concurrent.duration.*

/** The state of one simulation. Everything runs on the single-threaded TestControl runtime; the locks only make the
  * mutable state safe if a program uses real threads anyway.
  */
private[dsim] final class World(val seed: Long, val config: SimConfig) extends Simulation:
  private val rng: SimRandom = new SimRandom(seed)
  def random: SimRandom = rng

  // ---------------------------------------------------------------------------------------------
  // Trace

  private val events = mutable.ArrayDeque.empty[Event]

  def record(kind: String, detail: String): IO[Unit] =
    IO.monotonic.flatMap(now => IO(recordAt(now, kind, detail)))

  private def recordAt(now: FiniteDuration, kind: String, detail: String): Unit = synchronized {
    events += Event(now, kind, detail)
    if events.size > config.maxTraceEvents then events.removeHead()
  }

  def traceSnapshot: Vector[Event] = synchronized(events.toVector)

  def trace: IO[Vector[Event]] = IO(traceSnapshot)

  def log(message: String): IO[Unit] = record("log", message)

  // ---------------------------------------------------------------------------------------------
  // Runtime wiring (set by Sim.run)

  private var supervisor: Supervisor[IO] = null
  private var failure: Deferred[IO, Throwable] = null

  def start(s: Supervisor[IO], f: Deferred[IO, Throwable]): Unit =
    supervisor = s
    failure = f

  def fail(e: Throwable): IO[Unit] = failure.complete(e).void

  private def background(io: IO[Unit]): IO[Unit] = supervisor.supervise(io).void

  // ---------------------------------------------------------------------------------------------
  // Nodes

  private final class DiskFile(
      var synced: Option[Chunk[Byte]],
      var current: Option[Chunk[Byte]],
      var appendOnly: Boolean
  )

  private final class NodeState(val name: String, val ip: IpAddress, val program: Option[NodeEnv => IO[Unit]]):
    var incarnation: Int = 0
    var up: Boolean = false
    var fiber: Option[FiberIO[Unit]] = None
    val files: mutable.TreeMap[String, DiskFile] = mutable.TreeMap.empty
    val listeners: mutable.Map[Int, Queue[IO, Conn]] = mutable.Map.empty
    val datagrams: mutable.Map[Int, Queue[IO, (Address, Chunk[Byte])]] = mutable.Map.empty
    val connections: mutable.LinkedHashSet[Conn] = mutable.LinkedHashSet.empty

  private val nodes = mutable.LinkedHashMap.empty[String, NodeState]
  private val blocked = mutable.Set.empty[(String, String)]

  private def pair(a: String, b: String): (String, String) = if a <= b then (a, b) else (b, a)
  private val isolated = mutable.Set.empty[String]
  private def cut(a: String, b: String): Boolean = a != b &&
    (blocked.contains(pair(a, b)) || isolated(a) || isolated(b))
  private def partitioned(a: String, b: String): Boolean = synchronized(cut(a, b))

  private def nodeState(name: String): NodeState = synchronized {
    nodes.getOrElse(name, throw new IllegalArgumentException(s"Unknown node '$name'"))
  }

  def nodeNames: List[String] = synchronized(nodes.keys.toList)

  private def register(name: String, program: Option[NodeEnv => IO[Unit]]): IO[NodeState] = IO {
    synchronized {
      if nodes.contains(name) then throw new IllegalArgumentException(s"Node '$name' already exists")
      val index = nodes.size + 1
      val ip = Ipv4Address.fromBytes(10, 0, (index >> 8) & 255, index & 255)
      val state = NodeState(name, ip, program)
      nodes(name) = state
      state
    }
  }

  /** Thrown into programs of a node that crashed: their operations must not touch the world. */
  final class NodeDown(name: String) extends IOException(s"Node $name is down")

  private def alive(n: NodeState, incarnation: Int): Boolean = synchronized(n.up && n.incarnation == incarnation)

  /** Checked when the operation runs, not when the IO is built: a fiber may build `sleep *> read` before a crash and
    * run it after.
    */
  private def ensureAlive(n: NodeState, incarnation: Int): IO[Unit] =
    IO.defer(IO.raiseUnless(alive(n, incarnation))(new NodeDown(n.name)))

  private def startIncarnation(n: NodeState): IO[Env] = IO {
    synchronized {
      n.incarnation += 1
      n.up = true
      Env(n, n.incarnation)
    }
  }

  private def launch(n: NodeState): IO[Unit] =
    for
      env <- startIncarnation(n)
      program = n.program.get
      run = program(env).attempt.flatMap {
        case Right(_) => record("exit", n.name)
        case Left(e) if !alive(n, env.incarnation) => IO.unit // killed by a crash
        case Left(e) =>
          record("failed", s"${n.name}: $e") *> (if config.failOnNodeError then fail(e) else IO.unit)
      }
      fiber <- supervisor.supervise(run)
      _ <- IO(synchronized(n.fiber = Some(fiber)))
    yield ()

  def node(name: String)(program: NodeEnv => IO[Unit]): IO[Unit] =
    register(name, Some(program)).flatMap(n => record("start", name) *> launch(n))

  def run[A](name: String)(program: NodeEnv => IO[A]): IO[A] =
    register(name, None).flatMap { n =>
      record("start", name) *> startIncarnation(n).flatMap { env =>
        program(env).guarantee(IO(synchronized(n.up = false)) *> resetAll(n) *> record("exit", name))
      }
    }

  def crash(name: String): IO[Unit] = IO.defer {
    val n = nodeState(name)
    IO(synchronized { val wasUp = n.up; n.up = false; wasUp }).flatMap { wasUp =>
      if !wasUp then IO.unit
      else
        for
          _ <- record("crash", name)
          _ <- resetAll(n)
          _ <- IO(crashDisk(n))
          fiber <- IO(synchronized { val f = n.fiber; n.fiber = None; f })
          // Finalizers of the crashed program run, but every operation they try fails: the node is down.
          _ <- fiber.traverse_(f => background(f.cancel))
        yield ()
    }
  }

  def restart(name: String): IO[Unit] = IO.defer {
    val n = nodeState(name)
    if n.program.isEmpty then IO.raiseError(new IllegalArgumentException(s"$name was started with run, not node"))
    else if synchronized(n.up) then IO.unit
    else record("restart", name) *> launch(n)
  }

  /** Breaks every connection and endpoint of `n` (crash or end of a client node). */
  private def resetAll(n: NodeState): IO[Unit] =
    val (conns, pending) = synchronized {
      val cs = n.connections.toList
      n.connections.clear()
      val ls = n.listeners.values.toList
      n.listeners.clear()
      n.datagrams.clear()
      (cs, ls)
    }
    conns.traverse_(_.reset(s"${n.name} is down")) *>
      pending.traverse_(q => q.tryTakeN(None).flatMap(_.traverse_(_.reset(s"${n.name} is down"))))

  // ---------------------------------------------------------------------------------------------
  // Partitions

  def partition(a: Set[String], b: Set[String]): IO[Unit] =
    val pairs = for x <- a.toList; y <- b.toList if x != y yield pair(x, y)
    for
      _ <- IO(synchronized(blocked ++= pairs))
      _ <-
        record("partition", s"${a.toList.sorted.mkString("{", ",", "}")} | ${b.toList.sorted.mkString("{", ",", "}")}")
      conns = synchronized(nodes.values.flatMap(_.connections).toList.distinct)
      _ <- conns.filter(c => partitioned(c.a.name, c.b.name)).traverse_(_.reset("network partition"))
    yield ()

  def heal: IO[Unit] = IO(synchronized { blocked.clear(); isolated.clear() }) *> record("heal", "")

  def isolate(name: String): IO[Unit] =
    for
      _ <- IO(nodeState(name)) *> IO(synchronized(isolated += name))
      _ <- record("isolate", name)
      conns = synchronized(nodes(name).connections.toList)
      _ <- conns.traverse_(_.reset("network partition"))
    yield ()

  private def unpartition(a: Set[String], b: Set[String]): IO[Unit] =
    IO(synchronized(for x <- a; y <- b do blocked -= pair(x, y))) *>
      record("heal", s"${a.toList.sorted.mkString("{", ",", "}")} | ${b.toList.sorted.mkString("{", ",", "}")}")

  // ---------------------------------------------------------------------------------------------
  // Chaos

  def chaos(c: Chaos): Resource[IO, Unit] =
    val faultsDown = mutable.Set.empty[String]
    val partitions = mutable.ListBuffer.empty[(Set[String], Set[String])]
    def targets: IndexedSeq[String] =
      val all = synchronized(nodes.values.filter(_.program.isDefined).map(_.name).toIndexedSeq)
      if c.targets.isEmpty then all else all.filter(c.targets)
    val oneFault: IO[Unit] =
      IO.defer(IO.sleep(rng.exponential(c.meanTimeBetweenFaults))) *> IO.defer {
        val ts = targets
        val total = c.crashWeight + c.partitionWeight
        if ts.isEmpty || total <= 0 then IO.unit
        else if rng.nextInt(total) < c.crashWeight then
          val up = ts.filter(t => synchronized(nodes(t).up))
          if up.isEmpty then IO.unit
          else
            val victim = rng.pick(up)
            val downtime = rng.between(Duration.Zero, c.maxDowntime)
            IO(faultsDown += victim) *> crash(victim) *>
              background(IO.sleep(downtime) *> restart(victim) *> IO(faultsDown -= victim))
        else if ts.size < 2 then IO.unit
        else
          val shuffled = ts.sortBy(_ => rng.nextLong())
          val cut = 1 + rng.nextInt(ts.size - 1)
          val (a, b) = (shuffled.take(cut).toSet, shuffled.drop(cut).toSet)
          val duration = rng.between(Duration.Zero, c.maxPartition)
          IO(partitions += ((a, b))) *> partition(a, b) *>
            background(IO.sleep(duration) *> unpartition(a, b) *> IO(partitions -= ((a, b))))
      }
    val stopAll: IO[Unit] =
      IO.defer {
        partitions.toList.traverse_((a, b) => unpartition(a, b)) *> IO(partitions.clear()) *>
          faultsDown.toList.traverse_(restart) *> IO(faultsDown.clear())
      }
    Resource.make(supervisor.supervise(oneFault.foreverM.void))(f => f.cancel *> stopAll).void

  // ---------------------------------------------------------------------------------------------
  // Invariants

  private val invariants = mutable.ListBuffer.empty[(String, IO[Boolean])]

  def invariant(name: String)(check: IO[Boolean]): IO[Unit] = IO(synchronized(invariants += ((name, check))))

  def hasInvariants: Boolean = synchronized(invariants.nonEmpty)

  /** Inside the simulation, at the current virtual time. */
  def checkInvariants: IO[Unit] = IO.monotonic.flatMap(checkInvariantsAt)

  /** From the driver, between two steps of the simulation, at virtual time `now`. */
  def checkInvariantsAt(now: FiniteDuration): IO[Unit] =
    IO(synchronized(invariants.toList)).flatMap(_.traverse_ { (name, check) =>
      check.flatMap(ok => IO.raiseUnless(ok)(new InvariantViolation(name, now)))
    })

  // ---------------------------------------------------------------------------------------------
  // Network: streams

  private def latency: FiniteDuration = rng.between(config.minLatency, config.maxLatency)

  private enum Signal:
    case Data(bytes: Chunk[Byte])
    case Eof
    case Reset(reason: String)

  /** One direction of a connection: in-order delivery after a random latency. */
  private final class Lane(
      val from: String,
      val to: String,
      inbox: Queue[IO, Signal],
      outbox: Queue[IO, (FiniteDuration, Signal)]
  ):
    @volatile var broken: Boolean = false
    private var lastDelivery: FiniteDuration = Duration.Zero

    def send(signal: Signal): IO[Unit] =
      IO.monotonic.flatMap { now =>
        val at = synchronized {
          val t = (now + latency).max(lastDelivery)
          lastDelivery = t
          t
        }
        outbox.offer((at, signal))
      }

    def deliverLoop: IO[Unit] =
      outbox.take.flatMap { (at, signal) =>
        IO.monotonic.flatMap(now => IO.sleep((at - now).max(Duration.Zero))) *>
          (if broken then IO.unit else inbox.offer(signal))
      }.foreverM

    def breakWith(reason: String): IO[Unit] =
      IO.defer(if broken then IO.unit else IO { broken = true } *> inbox.offer(Signal.Reset(reason)))

    def read: IO[Signal] = inbox.take

  private object Lane:
    def apply(from: String, to: String): IO[Lane] =
      for
        inbox <- Queue.unbounded[IO, Signal]
        outbox <- Queue.unbounded[IO, (FiniteDuration, Signal)]
        p = new Lane(from, to, inbox, outbox)
        _ <- background(p.deliverLoop)
      yield p

  private final class Conn(
      val id: Int,
      val a: NodeState,
      val aPort: Int,
      val b: NodeState,
      val bPort: Int,
      val aToB: Lane,
      val bToA: Lane
  ):
    def reset(reason: String): IO[Unit] =
      record("reset", s"#$id ${a.name}:$aPort <-> ${b.name}:$bPort ($reason)") *>
        aToB.breakWith(reason) *> bToA.breakWith(reason) *>
        IO(synchronized { a.connections -= this; b.connections -= this })

  private var nextConnId = 0
  private var nextEphemeralPort = 40000

  private final class SimSocket(
      conn: Conn,
      self: NodeState,
      incarnation: Int,
      localPort: Int,
      peer: NodeState,
      peerPort: Int,
      in: Lane,
      out: Lane
  ) extends Socket[IO]:
    private var buffer: Chunk[Byte] = Chunk.empty
    private var eof = false
    private var outputClosed = false

    def address: GenSocketAddress = SocketAddress(self.ip, Port.fromInt(localPort).get)
    def peerAddress: GenSocketAddress = SocketAddress(peer.ip, Port.fromInt(peerPort).get)
    def supportedOptions: IO[Set[SocketOption.Key[?]]] = IO.pure(Set.empty)
    def getOption[A](key: SocketOption.Key[A]): IO[Option[A]] = IO.pure(None)
    def setOption[A](key: SocketOption.Key[A], value: A): IO[Unit] = IO.unit

    def read(maxBytes: Int): IO[Option[Chunk[Byte]]] =
      ensureAlive(self, incarnation) *> IO.defer {
        if buffer.nonEmpty then
          val (now, rest) = buffer.splitAt(maxBytes)
          buffer = rest
          IO.pure(Some(now))
        else if eof then IO.pure(None)
        else
          in.read.flatMap {
            case Signal.Data(bytes) =>
              buffer = bytes
              read(maxBytes)
            case Signal.Eof =>
              eof = true
              IO.pure(None)
            case Signal.Reset(reason) =>
              IO.raiseError(new IOException(s"Connection reset: $reason"))
          }
      }

    def readN(numBytes: Int): IO[Chunk[Byte]] =
      def go(acc: Chunk[Byte]): IO[Chunk[Byte]] =
        if acc.size >= numBytes then IO.pure(acc)
        else
          read(numBytes - acc.size).flatMap {
            case Some(c) => go(acc ++ c)
            case None => IO.pure(acc)
          }
      go(Chunk.empty)

    def reads: Stream[IO, Byte] = Stream.repeatEval(read(65536)).unNoneTerminate.unchunks

    def endOfInput: IO[Unit] = IO.unit

    def endOfOutput: IO[Unit] =
      IO.defer {
        if outputClosed || out.broken || !alive(self, incarnation) then IO.unit
        else IO { outputClosed = true } *> out.send(Signal.Eof)
      }

    def write(bytes: Chunk[Byte]): IO[Unit] =
      ensureAlive(self, incarnation) *> IO.defer {
        if out.broken then IO.raiseError(new IOException("Connection reset"))
        else if outputClosed then IO.raiseError(new IOException("Socket output is closed"))
        else if bytes.isEmpty then IO.unit
        else out.send(Signal.Data(bytes))
      }

    def writes: Pipe[IO, Byte, Nothing] = _.chunks.foreach(write)

    @deprecated("", "") def isOpen: IO[Boolean] = IO(!out.broken && alive(self, incarnation))
    @deprecated("", "") def localAddress: IO[SocketAddress[IpAddress]] =
      IO.pure(SocketAddress(self.ip, Port.fromInt(localPort).get))
    @deprecated("", "") def remoteAddress: IO[SocketAddress[IpAddress]] =
      IO.pure(SocketAddress(peer.ip, Port.fromInt(peerPort).get))

    /** Graceful close: the peer reads end of stream after the data already sent. */
    def close: IO[Unit] = endOfOutput.handleError(_ => ())

  // ---------------------------------------------------------------------------------------------
  // Node environments

  private final class Env(val node: NodeState, val incarnation: Int) extends NodeEnv:
    def name: String = node.name
    def simulated: Boolean = true
    private val nodeRandom = rng.split()

    val random: Random[IO] = new SeededRandom(nodeRandom)

    def buggify(probability: Double)(fault: IO[Unit]): IO[Unit] =
      IO.defer(if nodeRandom.chance(probability) then record("buggify", node.name) *> fault else IO.unit)

    val net: Net = new Net:
      def host: String = node.name

      def bind(port: Int): Resource[IO, Listener] =
        Resource.make(
          ensureAlive(node, incarnation) *> Queue.unbounded[IO, Conn].flatTap { q =>
            IO(synchronized {
              if node.listeners.contains(port) then throw new AddressInUse(s"${node.name}:$port is in use")
              node.listeners(port) = q
            })
          }
        )(q => IO(synchronized(if node.listeners.get(port).contains(q) then node.listeners -= port)))
          .map { q =>
            new Listener:
              def address: Address = Address(node.name, port)
              def accept: Resource[IO, Socket[IO]] =
                // Cancelable acquisition: a server blocked in accept must stop when cancelled.
                Resource.makeFull[IO, SimSocket](poll =>
                  poll(ensureAlive(node, incarnation) *> q.take).map { c =>
                    new SimSocket(c, c.b, incarnation, c.bPort, c.a, c.aPort, c.aToB, c.bToA)
                  }
                )(_.close)
          }

      def connect(to: Address): Resource[IO, Socket[IO]] =
        Resource.makeFull[IO, SimSocket](poll => poll(open(to)))(_.close)

      private def open(to: Address): IO[SimSocket] =
        ensureAlive(node, incarnation) *> IO.defer {
          val target = synchronized(nodes.get(to.host))
          val localPort = synchronized { nextEphemeralPort += 1; nextEphemeralPort }
          record("connect", s"${node.name}:$localPort -> $to") *> {
            target match
              case None => IO.raiseError(new ConnectFailed(s"Unknown host ${to.host}"))
              case Some(t) if partitioned(node.name, t.name) =>
                IO.sleep(config.connectTimeout) *> record("timeout", s"${node.name} -> $to") *>
                  IO.raiseError(new ConnectFailed(s"Connection to $to timed out"))
              case Some(t) =>
                IO.sleep(latency) *> IO.defer {
                  val listener =
                    synchronized(if t.up && !cut(node.name, t.name) then t.listeners.get(to.port) else None)
                  listener match
                    case None =>
                      IO.sleep(latency) *> record("refused", s"${node.name} -> $to") *>
                        IO.raiseError(new ConnectFailed(s"Connection refused: $to"))
                    case Some(queue) =>
                      for
                        aToB <- Lane(node.name, t.name)
                        bToA <- Lane(t.name, node.name)
                        id = synchronized { nextConnId += 1; nextConnId }
                        conn = Conn(id, node, localPort, t, to.port, aToB, bToA)
                        _ <- IO(synchronized { node.connections += conn; t.connections += conn })
                        _ <- record("accept", s"#$id ${node.name}:$localPort -> $to")
                        _ <- queue.offer(conn)
                        _ <- IO.sleep(latency)
                        _ <- ensureAlive(node, incarnation)
                      yield new SimSocket(conn, node, incarnation, localPort, t, to.port, bToA, aToB)
                }
          }
        }

      def datagrams(port: Int): Resource[IO, DatagramEndpoint] =
        Resource.make(
          ensureAlive(node, incarnation) *> Queue.unbounded[IO, (Address, Chunk[Byte])].flatTap { q =>
            IO(synchronized {
              if node.datagrams.contains(port) then throw new AddressInUse(s"${node.name}:$port is in use")
              node.datagrams(port) = q
            })
          }
        )(q => IO(synchronized(if node.datagrams.get(port).contains(q) then node.datagrams -= port)))
          .map { q =>
            new DatagramEndpoint:
              def address: Address = Address(node.name, port)
              def receive: IO[(Address, Chunk[Byte])] = ensureAlive(node, incarnation) *> q.take
              def send(to: Address, bytes: Chunk[Byte]): IO[Unit] =
                ensureAlive(node, incarnation) *> IO.defer {
                  val from = Address(node.name, port)
                  if partitioned(node.name, to.host) then record("drop", s"$from -> $to (partition)")
                  else if rng.chance(config.datagramLoss) then record("drop", s"$from -> $to (loss)")
                  else
                    val copies = if rng.chance(config.datagramDuplication) then 2 else 1
                    (1 to copies).toList.traverse_ { i =>
                      val delay = latency
                      background(IO.sleep(delay) *> IO.defer {
                        val target = synchronized(nodes.get(to.host).filter(t =>
                          t.up && !cut(node.name, t.name)
                        ).flatMap(_.datagrams.get(to.port)))
                        target match
                          case Some(inbox) =>
                            record("datagram", s"$from -> $to${if i > 1 then " (duplicate)" else ""}") *>
                              inbox.offer((from, bytes))
                          case None => record("drop", s"$from -> $to (unreachable)")
                      })
                    }
                }
          }

    val disk: Disk = new Disk:
      private def op[A](f: => A): IO[A] = ensureAlive(node, incarnation) *> IO(synchronized(f))
      private def file(path: String): DiskFile =
        node.files.getOrElseUpdate(path, DiskFile(None, None, appendOnly = true))
      def read(path: String): IO[Option[Chunk[Byte]]] = op(node.files.get(path).flatMap(_.current))
      def write(path: String, bytes: Chunk[Byte]): IO[Unit] =
        op { val f = file(path); f.current = Some(bytes); f.appendOnly = false }
      def append(path: String, bytes: Chunk[Byte]): IO[Unit] =
        op { val f = file(path); f.current = Some(f.current.getOrElse(Chunk.empty) ++ bytes) }
      def sync(path: String): IO[Unit] = op(node.files.get(path).foreach { f =>
        f.synced = f.current; f.appendOnly = true
      })
      def delete(path: String): IO[Unit] = op { val f = file(path); f.current = None; f.appendOnly = false }
      def list: IO[List[String]] = op(node.files.collect { case (p, f) if f.current.isDefined => p }.toList)

  /** Unsynced changes are lost; an unsynced append may survive partially. */
  private def crashDisk(n: NodeState): Unit = synchronized {
    n.files.foreach { (_, f) =>
      val torn = (f.synced, f.current) match
        case (base, Some(cur)) if config.tornWrites && f.appendOnly && cur.size > base.fold(0)(_.size) =>
          val baseSize = base.fold(0)(_.size)
          val kept = rng.nextInt(cur.size - baseSize + 1)
          Option.when(baseSize + kept > 0 || base.isDefined)(cur.take(baseSize + kept))
        case _ => f.synced
      f.current = torn
      f.synced = torn
      f.appendOnly = true
    }
  }
