package dadbot.part5

import com.typesafe.config.ConfigFactory
import dadbot.common.ChatMessage
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import org.apache.pekko.Done
import org.apache.pekko.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.apache.pekko.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*

/** A `TellJoke` starter the test answers by hand, so it decides when the workflow is saved. */
final class ScriptedStarts:
  final case class Request(input: TellJoke.Input, saved: Promise[Done])
  private val requests = LinkedBlockingQueue[Request]()

  def start(input: TellJoke.Input): Future[Done] =
    val request = Request(input, Promise())
    requests.put(request)
    request.saved.future

  def next(): Request =
    Option(requests.poll(5, TimeUnit.SECONDS)).getOrElse(throw AssertionError("Dad never started a workflow"))
  def pending: Boolean = !requests.isEmpty

/** Dad on his own, with Pekko's in-memory journal. `restart()` stops him and recovers him from that journal. */
class DadSpec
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

  private val quiet = 300.millis
  private val sebastian = ChatMessage("Sebastian", "Why is this test flaky?")
  private val mattia = ChatMessage("Mattia", "It's flaky for me too")
  private val tim = ChatMessage("Tim", "Is CI down?")
  private val ids = Map(sebastian -> "1.000001", mattia -> "1.000002", tim -> "1.000003")

  private var starts = ScriptedStarts()
  @volatile private var passivated = false
  private var tests = 0
  private def chatId = s"#engineering-$tests"
  private var dad: EventSourcedBehaviorTestKit[Dad.Command, Dad.Event, Dad.State] = scala.compiletime.uninitialized

  private def newDad(idle: FiniteDuration = 1.minute) =
    EventSourcedBehaviorTestKit[Dad.Command, Dad.Event, Dad.State](
      system,
      Dad(chatId, starts.start, _ => passivated = true, quiet, idle)
    )

  override def beforeEach(): Unit =
    starts = ScriptedStarts()
    passivated = false
    tests += 1
    dad = newDad()

  private def say(m: ChatMessage) =
    val result = dad.runCommand[Done](Dad.NewMessage(ids(m), m.from, m.text, _))
    assert(result.reply == Done)
    result

  private def batch(ms: ChatMessage*) = ms.toVector.map(m => TellJoke.Message(ids(m), m.from, m.text))
  private def waitPastQuiet(): Unit = Thread.sleep(quiet.toMillis * 2)

  "Dad with a workflow" should {
    "save a message once, and acknowledge every copy" in {
      assert(say(sebastian).events == Seq(Dad.MessageReceived(ids(sebastian), sebastian.from, sebastian.text)))
      assert(say(sebastian).events.isEmpty)
    }

    "hand everything said before the chat went quiet to one workflow" in {
      say(sebastian)
      say(mattia)
      val request = starts.next()
      assert(request.input == TellJoke.Input(chatId, batch(sebastian, mattia)))
      assert(TellJoke.key(request.input) == s"$chatId/${ids(sebastian)}")
    }

    "mark the batch handed off only once the workflow is saved" in {
      say(sebastian)
      val request = starts.next()
      waitPastQuiet()
      assert(dad.getState().unread.size == 1)
      request.saved.success(Done)
      eventually(assert(dad.getState().unread.isEmpty))
      waitPastQuiet()
      assert(!starts.pending, "a batch is handed off once")
    }

    "keep what is said during a hand-off for the next workflow" in {
      say(sebastian)
      val first = starts.next()
      say(mattia)
      say(tim)
      waitPastQuiet()
      assert(!starts.pending)
      first.saved.success(Done)
      assert(starts.next().input.messages == batch(mattia, tim))
    }

    "try again with the same batch when the workflow couldn't be started" in {
      say(sebastian)
      starts.next().saved.failure(RuntimeException("ask timed out"))
      assert(starts.next().input.messages == batch(sebastian))
    }

    "hand the batch off again after a crash, as the same execution" in {
      say(sebastian)
      val before = starts.next()
      dad.restart() // the workflow may or may not be saved: Dad doesn't know
      val after = starts.next()
      assert(TellJoke.key(after.input) == TellJoke.key(before.input))
    }

    "keep the first joke written under a key, also after a crash" in {
      val first = dad.runCommand[Dad.Remembered](Dad.RememberJoke("k1", "joke 1", _))
      assert(first.reply == Dad.Remembered("joke 1"))
      assert(first.events == Seq(Dad.JokeWritten("k1", "joke 1")))

      dad.restart()
      val second = dad.runCommand[Dad.Remembered](Dad.RememberJoke("k1", "joke 2", _))
      assert(second.reply == Dad.Remembered("joke 1") && second.events.isEmpty)

      dad.runCommand[Dad.Remembered](Dad.RememberJoke("k2", "joke 2", _))
      assert(
        dad.runCommand[JokeBook.Jokes](Dad.GetJokes("k1", _)).reply == JokeBook.Jokes(
          Set("joke 1", "joke 2"),
          Some("joke 1")
        )
      )
      assert(dad.runCommand[JokeBook.Jokes](Dad.GetJokes("k3", _)).reply.written.isEmpty)
    }

    "passivate once everything is handed off and he has been idle" in {
      dad = newDad(idle = 200.millis)
      say(sebastian)
      val request = starts.next()
      Thread.sleep(500)
      assert(!passivated, "not with a batch still being handed off")
      request.saved.success(Done)
      eventually(assert(passivated))
    }
  }
