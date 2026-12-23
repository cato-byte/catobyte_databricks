package co.catobyte.databricks.delta

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.util.Random

/**
 * Retries a Delta write that lost a race against another writer.
 *
 * Delta uses optimistic concurrency: two jobs writing the same files at the same time make one of
 * them fail with a ConcurrentAppendException (or a delete conflict). Running the write again,
 * on the new table version, is the standard fix. Schema or protocol changes are not retried:
 * the write itself must change.
 *
 * Exceptions are matched by class name, along the cause chain, because Databricks Runtime ships
 * Delta under other package names than open-source Delta.
 */
object Retry {

  val RetryableConflicts: Set[String] = Set(
    "ConcurrentAppendException",
    "ConcurrentDeleteReadException",
    "ConcurrentDeleteDeleteException"
  )

  /** True for a write conflict that a new attempt can resolve. */
  def isRetryableConflict(error: Throwable): Boolean =
    causes(error).exists(e => RetryableConflicts.contains(e.getClass.getSimpleName))

  /**
   * Runs `write`, again after each retryable conflict, up to `maxAttempts` times in all, waiting
   * `backoff`, then twice as long, and so on, with up to 50% random jitter so that the competing
   * writers do not retry in step. Returns the result and the number of attempts used.
   */
  def onConflict[A](maxAttempts: Int, backoff: FiniteDuration, sleep: FiniteDuration => Unit = defaultSleep)(
      write: => A): (A, Int) = {
    require(maxAttempts >= 1, "maxAttempts must be at least 1")

    @tailrec
    def attempt(n: Int): (A, Int) = {
      val outcome =
        try Right(write)
        catch { case e: Throwable if n < maxAttempts && isRetryableConflict(e) => Left(e) }
      outcome match {
        case Right(result) => (result, n)
        case Left(_) =>
          sleep(delay(backoff, n))
          attempt(n + 1)
      }
    }
    attempt(1)
  }

  /** backoff * 2^(attempt-1), plus up to 50% jitter. */
  private[delta] def delay(backoff: FiniteDuration, attempt: Int): FiniteDuration = {
    val base = backoff.toMillis * (1L << math.min(attempt - 1, 10))
    (base + (base * Random.nextDouble() / 2).toLong).millis
  }

  private def defaultSleep(d: FiniteDuration): Unit = Thread.sleep(d.toMillis)

  private def causes(error: Throwable): LazyList[Throwable] =
    LazyList.iterate(error)(_.getCause).takeWhile(_ != null).take(20)
}
