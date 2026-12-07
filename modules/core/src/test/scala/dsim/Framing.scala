package dsim

import cats.effect.IO
import fs2.Chunk
import fs2.io.net.Socket

import java.nio.charset.StandardCharsets.UTF_8

/** Length-prefixed string messages over a socket, for the test programs. */
object Framing:
  def send(socket: Socket[IO], message: String): IO[Unit] =
    val bytes = message.getBytes(UTF_8)
    val size = bytes.length
    socket.write(Chunk((size >>> 24).toByte, (size >>> 16).toByte, (size >>> 8).toByte, size.toByte) ++
      Chunk.array(bytes))

  def receive(socket: Socket[IO]): IO[Option[String]] =
    socket.readN(4).flatMap { header =>
      if header.size < 4 then IO.none
      else
        val size = header.foldLeft(0)((acc, b) => (acc << 8) | (b & 0xff))
        socket.readN(size).map(body => Option.when(body.size == size)(new String(body.toArray, UTF_8)))
    }

  def text(s: String): Chunk[Byte] = Chunk.array(s.getBytes(UTF_8))
  def string(c: Chunk[Byte]): String = new String(c.toArray, UTF_8)
