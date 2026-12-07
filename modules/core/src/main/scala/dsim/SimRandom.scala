package dsim

import scala.concurrent.duration.*

/** A small deterministic random generator (SplitMix64), the source of every random decision of a simulation.
  */
final class SimRandom(seed: Long):
  private var state: Long = seed

  def nextLong(): Long = synchronized {
    state += 0x9e3779b97f4a7c15L
    var z = state
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
    z ^ (z >>> 31)
  }

  /** Uniform in [0, 1). */
  def nextDouble(): Double = (nextLong() >>> 11).toDouble / (1L << 53).toDouble

  /** Uniform in [0, bound). */
  def nextInt(bound: Int): Int =
    require(bound > 0, "bound must be positive")
    java.lang.Long.remainderUnsigned(nextLong(), bound.toLong).toInt

  def chance(probability: Double): Boolean = probability > 0 && nextDouble() < probability

  /** Uniform between `min` and `max` (inclusive), with nanosecond resolution. */
  def between(min: FiniteDuration, max: FiniteDuration): FiniteDuration =
    if max <= min then min
    else min + java.lang.Long.remainderUnsigned(nextLong(), (max - min).toNanos + 1).nanos

  /** Exponentially distributed with the given mean. */
  def exponential(mean: FiniteDuration): FiniteDuration =
    val u = math.max(nextDouble(), 1e-12)
    (-math.log(u) * mean.toNanos).toLong.nanos

  /** An independent generator, for a component that must not shift the others' sequences. */
  def split(): SimRandom = new SimRandom(nextLong())

  def pick[A](xs: IndexedSeq[A]): A = xs(nextInt(xs.size))
