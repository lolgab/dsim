package dsim

import cats.effect.std.Random
import cats.effect.{IO, Resource}
import com.comcast.ip4s.{Host, Port, SocketAddress}
import fs2.io.file.{Files, Flag, Flags, Path}
import fs2.io.net.{Datagram, Network, Socket}
import fs2.{Chunk, Stream}

private[dsim] object RealEnv:
  def apply(nodeName: String, dataDirectory: Path): Resource[IO, NodeEnv] =
    Resource.eval(Random.scalaUtilRandom[IO] <* Files[IO].createDirectories(dataDirectory)).map { rnd =>
      new NodeEnv:
        val name: String = nodeName
        def simulated: Boolean = false
        def random: Random[IO] = rnd
        def buggify(probability: Double)(fault: IO[Unit]): IO[Unit] = IO.unit
        val net: Net = RealNet(nodeName)
        val disk: Disk = RealDisk(dataDirectory)
    }

private final class RealNet(val host: String) extends Net:
  private def socketAddress(a: Address): IO[SocketAddress[Host]] =
    IO.fromOption(Host.fromString(a.host).zip(Port.fromInt(a.port)).map((h, p) => SocketAddress(h, p)))(
      new IllegalArgumentException(s"Invalid address $a")
    )

  private def port(p: Int): Port = Port.fromInt(p).getOrElse(throw new IllegalArgumentException(s"Invalid port $p"))

  def bind(p: Int): Resource[IO, Listener] =
    Network[IO].bind(SocketAddress(Host.fromString("0.0.0.0").get, port(p))).map { server =>
      new Listener:
        // Port 0 binds a free port: report the one the system chose.
        def address: Address = Address(host, server.address.asIpUnsafe.port.value)
        def accept: Resource[IO, Socket[IO]] = server.accept.head.compile.resource.lastOrError
        override def serve(handler: Socket[IO] => IO[Unit]): IO[Nothing] =
          server.accept.map(s => Stream.eval(handler(s).attempt)).parJoinUnbounded.compile.drain *>
            IO.never
    }

  def connect(to: Address): Resource[IO, Socket[IO]] =
    Resource.eval(socketAddress(to)).flatMap(a => Network[IO].connect(a))

  def datagrams(p: Int): Resource[IO, DatagramEndpoint] =
    Network[IO].bindDatagramSocket(SocketAddress(Host.fromString("0.0.0.0").get, port(p))).map { socket =>
      new DatagramEndpoint:
        def address: Address = Address(host, p)
        def send(to: Address, bytes: Chunk[Byte]): IO[Unit] =
          socketAddress(to).flatMap(_.resolve[IO]).flatMap(remote => socket.write(Datagram(remote, bytes)))
        def receive: IO[(Address, Chunk[Byte])] =
          socket.read.map { d =>
            val remote = d.remote.asIpUnsafe
            (Address(remote.host.toString, remote.port.value), d.bytes)
          }
    }

private final class RealDisk(directory: Path) extends Disk:
  private def resolve(name: String): IO[Path] =
    IO.raiseWhen(name.isEmpty || name.contains("..") || name.startsWith("/"))(
      new IllegalArgumentException(s"Invalid file name '$name'")
    ).as(directory / name)

  def read(path: String): IO[Option[Chunk[Byte]]] =
    resolve(path).flatMap { p =>
      Files[IO].exists(p).ifM(Files[IO].readAll(p).chunks.compile.fold(Chunk.empty[Byte])(_ ++ _).map(Some(_)), IO.none)
    }

  def write(path: String, bytes: Chunk[Byte]): IO[Unit] =
    resolve(path).flatMap(p => Stream.chunk(bytes).through(Files[IO].writeAll(p)).compile.drain)

  def append(path: String, bytes: Chunk[Byte]): IO[Unit] =
    resolve(path).flatMap(p => Stream.chunk(bytes).through(Files[IO].writeAll(p, Flags.Append)).compile.drain)

  def sync(path: String): IO[Unit] =
    resolve(path).flatMap(p => Files[IO].open(p, Flags(Flag.Write)).use(_.force(true)))

  def delete(path: String): IO[Unit] = resolve(path).flatMap(Files[IO].deleteIfExists).void

  def list: IO[List[String]] =
    Files[IO].list(directory).map(_.fileName.toString).compile.toList.map(_.sorted)
