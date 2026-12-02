package dadbot.part5

import com.typesafe.config.ConfigFactory
import dadbot.common.PunGenerator
import dadbot.part5.workflow.{Journal, Retries, WorkflowEntity}
import java.time.Instant
import org.apache.pekko.Done
import org.apache.pekko.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.apache.pekko.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike
import scala.concurrent.Await
import scala.concurrent.duration.*
import spray.json.*
import TellJoke.given

/** One TellJoke execution on Pekko's in-memory journal. `restart()` stops it and recovers it from that journal, as
  * another node would after a crash. The crash scenarios are the ones any durable workflow engine has to survive.
  */
class WorkflowEntitySpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("pekko.actor.provider = local")
        .withFallback(EventSourcedBehaviorTestKit.config)
        .withFallback(Node.baseConfig)
    )
    with AnyWordSpecLike
    with BeforeAndAfterEach
    with Eventually:

  override given patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(5, Seconds))

  private val chat = "#engineering"
  private val input = TellJoke.Input(chat, Vector(TellJoke.Message("1.000001", "Sebastian", "Why is this test flaky?")))
  private val retries = Retries(maxAttempts = 3, minBackoff = 50.millis, maxBackoff = 50.millis)
  private val laughWait = 300.millis

  private var puns = TestPuns()
  private var slack = TestSlack()
  private var jokeBook = MemoryJokeBook()
  @volatile private var passivated = false
  // A fresh key per test, so an execution left over from the previous test can't write to this one's journal.
  private var tests = 0
  private var execution: EventSourcedBehaviorTestKit[WorkflowEntity.Command, WorkflowEntity.Event, Journal] =
    scala.compiletime.uninitialized

  override def beforeEach(): Unit =
    puns = TestPuns()
    slack = TestSlack()
    jokeBook = MemoryJokeBook()
    passivated = false
    tests += 1
    execution = newExecution()

  private def newExecution(wait: FiniteDuration = laughWait) =
    val workflow = TellJoke(jokeBook, puns, slack, wait, retries)
    EventSourcedBehaviorTestKit[WorkflowEntity.Command, WorkflowEntity.Event, Journal](
      system,
      WorkflowEntity(workflow, s"${TellJoke.key(input)}-$tests", _ => passivated = true)
    )

  private def start() =
    val result = execution.runCommand[Done](WorkflowEntity.Start(input.toJson.compactPrint, _))
    assert(result.reply == Done)
    result

  private def journal = execution.getState()
  private def posts(count: Int): Vector[String] =
    Await.result(slack.recording.awaitReplies(count), 5.seconds).map(_.text)
  private def explanation(joke: String) = Await.result(PunGenerator(1.milli).explain(joke), 1.second)
  private def savedJoke = journal.results("WriteJoke").parseJson.convertTo[TellJoke.Joke].text

  "A TellJoke execution" should {
    "write, post, wait, count and explain, saving every step" in {
      start()
      val all = posts(2)
      assert(all == Vector(all.head, explanation(all.head)))
      eventually(assert(passivated, "a finished execution passivates"))
      assert(journal.results.keySet == Set("WriteJoke", "PostJoke", "CountLaughs", "ExplainJoke"))
      assert(journal.woke == Set("WaitForLaughs"))
    }

    "not explain a joke somebody laughed at" in {
      slack.laughs = 2
      start()
      eventually(assert(journal.results.contains("CountLaughs") && passivated))
      assert(!journal.results.contains("ExplainJoke"))
      assert(slack.recording.all.size == 1)
    }

    // Scenario 1: a duplicate start.
    "be started once, however often it's started with the same key" in {
      val first = start()
      val second = start()
      assert(first.events == Seq(WorkflowEntity.Started(first.state.input.get)))
      assert(second.events.isEmpty)
      posts(2)
      Thread.sleep(laughWait.toMillis * 2)
      assert(slack.recording.all.size == 2 && puns.asked == 1)
    }

    // Scenario 2: a crash mid-step. Remember-entities restarts the entity. Recovery alone goes on, without anyone poking it.
    "run an activity again after a crash in the middle of it" in {
      puns.script(Mode.Hang)
      start()
      eventually(assert(puns.asked == 1))
      execution.restart()
      val all = posts(2)
      assert(puns.asked == 2, "WriteJoke never saved a result, so it ran again")
      assert(all.size == 2)
    }

    // Scenario 3: a crash after a step is saved.
    "not write a new joke after a crash once WriteJoke is saved" in {
      slack.script(Mode.Hang) // the node crashes while posting: nobody sees the joke
      start()
      eventually(assert(journal.results.contains("WriteJoke")))
      execution.restart()
      assert(posts(1) == Vector(savedJoke))
      assert(puns.asked == 1)
    }

    // Our counterpart of Effect's WithTransaction: the joke book is keyed by the step's idempotency key.
    "get back the joke it wrote down when it crashed before saving WriteJoke's result" in {
      jokeBook.script(Mode.Hang) // Dad wrote the joke down, the answer never arrived
      start()
      eventually(assert(jokeBook.size == 1))
      execution.restart()
      val joke = posts(1).head
      assert(puns.asked == 1, "the joke under this key is in the book, so no new one is needed")
      assert(joke == PunGenerator.jokes.head)
    }

    // Scenario 4: a crash after the side effect, before its result is saved. The dual write: the chat can't tell us it already has the joke.
    "post the same joke twice when it crashes after posting but before saving that" in {
      slack.script(Mode.PostThenHang)
      start()
      val joke = posts(1).head
      execution.restart()
      assert(posts(2).take(2) == Vector(joke, joke))
      assert(puns.asked == 1, "it's the joke WriteJoke saved, not a new one")
    }

    // Scenario 5: a crash while asleep. The wake-up time is saved, so the wait isn't restarted.
    "keep sleeping after a crash, and wake up when it was meant to" in {
      execution = newExecution(wait = 2.seconds)
      start()
      eventually(assert(journal.sleeps.contains("WaitForLaughs")))
      val until = journal.sleeps("WaitForLaughs")
      Thread.sleep(1000)
      execution.restart()
      assert(journal.sleeps("WaitForLaughs") == until, "recovery doesn't start the wait over")
      posts(2)
      val woke = Instant.now()
      assert(!woke.isBefore(until))
      assert(woke.isBefore(until.plusMillis(500)), "it set the timer for the time that was left, not the whole wait")
    }

    "try a failed activity again" in {
      puns.script(Mode.Fail)
      start()
      assert(posts(2).size == 2)
      assert(puns.asked == 2)
    }

    "fail once an activity has failed every attempt" in {
      puns.script(Mode.Fail, Mode.Fail, Mode.Fail)
      start()
      eventually(assert(journal.failure.exists(_.step == "WriteJoke")))
      eventually(assert(passivated))
      assert(puns.asked == 3 && slack.recording.all.isEmpty)
      execution.restart()
      Thread.sleep(200)
      assert(puns.asked == 3, "a failed workflow stays failed")
    }
  }
