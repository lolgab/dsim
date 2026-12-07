package dsim.internal

import cats.effect.IO
import cats.effect.std.Random
import dsim.SimRandom

/** `Random[IO]` backed by a [[SimRandom]], so node randomness follows the simulation seed. */
private[dsim] final class SeededRandom(r: SimRandom) extends Random[IO]:
  private def d[A](f: => A): IO[A] = IO(f)

  def betweenDouble(minInclusive: Double, maxExclusive: Double): IO[Double] =
    d(minInclusive + r.nextDouble() * (maxExclusive - minInclusive))
  def betweenFloat(minInclusive: Float, maxExclusive: Float): IO[Float] =
    d(minInclusive + r.nextDouble().toFloat * (maxExclusive - minInclusive))
  def betweenInt(minInclusive: Int, maxExclusive: Int): IO[Int] =
    d(minInclusive + r.nextInt(maxExclusive - minInclusive))
  def betweenLong(minInclusive: Long, maxExclusive: Long): IO[Long] =
    d(minInclusive + java.lang.Long.remainderUnsigned(r.nextLong(), maxExclusive - minInclusive))
  def nextAlphaNumeric: IO[Char] =
    val chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
    d(chars(r.nextInt(chars.length)))
  def nextBoolean: IO[Boolean] = d(r.nextLong() < 0)
  def nextBytes(n: Int): IO[Array[Byte]] = d(Array.fill(n)(r.nextLong().toByte))
  def nextDouble: IO[Double] = d(r.nextDouble())
  def nextFloat: IO[Float] = d(r.nextDouble().toFloat)
  def nextGaussian: IO[Double] =
    d {
      val u1 = math.max(r.nextDouble(), 1e-12)
      val u2 = r.nextDouble()
      math.sqrt(-2 * math.log(u1)) * math.cos(2 * math.Pi * u2)
    }
  def nextInt: IO[Int] = d(r.nextLong().toInt)
  def nextIntBounded(n: Int): IO[Int] = d(r.nextInt(n))
  def nextLong: IO[Long] = d(r.nextLong())
  def nextLongBounded(n: Long): IO[Long] = d(java.lang.Long.remainderUnsigned(r.nextLong(), n))
  def nextPrintableChar: IO[Char] = d((33 + r.nextInt(94)).toChar)
  def nextString(length: Int): IO[String] = d(Iterator.fill(length)((33 + r.nextInt(94)).toChar).mkString)
  def shuffleList[A](l: List[A]): IO[List[A]] = d(l.map(a => (r.nextLong(), a)).sortBy(_._1).map(_._2))
  def shuffleVector[A](v: Vector[A]): IO[Vector[A]] = d(v.map(a => (r.nextLong(), a)).sortBy(_._1).map(_._2))
  def elementOf[A](xs: Iterable[A]): IO[A] =
    d {
      val v = xs.toIndexedSeq
      if v.isEmpty then throw new NoSuchElementException("empty collection") else v(r.nextInt(v.size))
    }
