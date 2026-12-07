package dsim

import cats.effect.IO
import cats.syntax.all.*
import fs2.io.file.Files

/** The programs simulated in WorldSuite, on the real network and file system. */
class RealEnvSuite extends munit.CatsEffectSuite:
  import Framing.*

  test("the same echo server runs over real TCP") {
    Files[IO].tempDirectory.use { dir =>
      (NodeEnv.real("localhost", dir / "server"), NodeEnv.real("localhost", dir / "client")).tupled.use {
        (server, client) =>
          server.net.bind(0).use { listener =>
            val serve = listener.serve { socket =>
              receive(
                socket
              ).flatMap(_.traverse(m => send(socket, s"echo $m")).map(_.isDefined)).iterateWhile(identity).void
            }
            serve.background.surround {
              client.net.connect(Address("127.0.0.1", listener.address.port)).use { s =>
                (1 to 3).toList.traverse(i => send(s, s"m$i") *> receive(s))
              }
            }
          }.map(replies => assertEquals(replies, (1 to 3).toList.map(i => Some(s"echo m$i"))))
      }
    }
  }

  test("the real disk reads, writes, appends, syncs and lists files") {
    Files[IO].tempDirectory.use { dir =>
      NodeEnv.real("n", dir).use { env =>
        for
          missing <- env.disk.read("log")
          _ <- env.disk.append("log", text("a")) *> env.disk.append("log", text("b")) *> env.disk.sync("log")
          _ <- env.disk.write("state", text("x")) *> env.disk.write("state", text("y"))
          log <- env.disk.read("log")
          state <- env.disk.read("state")
          files <- env.disk.list
          _ <- env.disk.delete("state")
          after <- env.disk.list
          invalid <- env.disk.read("../escape").attempt
        yield
          assertEquals(missing, None)
          assertEquals(log.map(string), Some("ab"))
          assertEquals(state.map(string), Some("y"))
          assertEquals(files, List("log", "state"))
          assertEquals(after, List("log"))
          assert(invalid.isLeft)
          assert(!env.simulated)
      }
    }
  }
