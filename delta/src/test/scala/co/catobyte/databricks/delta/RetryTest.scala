package co.catobyte.databricks.delta

import scala.concurrent.duration._

import io.delta.exceptions.{ConcurrentAppendException, MetadataChangedException}
import org.scalatest.funsuite.AnyFunSuite

class RetryTest extends AnyFunSuite {

  private val noSleep: FiniteDuration => Unit = _ => ()

  test("a write that lost a race is run again, and the attempts are counted") {
    var calls = 0
    val (result, attempts) = Retry.onConflict(5, 10.millis, noSleep) {
      calls += 1
      if (calls < 3) throw new ConcurrentAppendException("another job appended to the same partition")
      "done"
    }
    assert(result == "done")
    assert(attempts == 3)
  }

  test("a conflict wrapped in another exception is still recognised") {
    val wrapped = new RuntimeException("job failed", new ConcurrentAppendException("conflict"))
    assert(Retry.isRetryableConflict(wrapped))
  }

  test("a schema change is not retried: the write itself must change") {
    var calls = 0
    assertThrows[MetadataChangedException] {
      Retry.onConflict(5, 10.millis, noSleep) {
        calls += 1
        throw new MetadataChangedException("the schema changed")
      }
    }
    assert(calls == 1)
  }

  test("after the last attempt the conflict is thrown") {
    var calls = 0
    assertThrows[ConcurrentAppendException] {
      Retry.onConflict(3, 10.millis, noSleep) {
        calls += 1
        throw new ConcurrentAppendException("conflict")
      }
    }
    assert(calls == 3)
  }

  test("the wait doubles at each attempt, with at most 50% jitter") {
    val waits = (1 to 4).map(n => Retry.delay(100.millis, n).toMillis)
    waits.zip(Seq(100L, 200L, 400L, 800L)).foreach { case (wait, base) =>
      assert(wait >= base && wait <= base * 3 / 2)
    }
  }
}
