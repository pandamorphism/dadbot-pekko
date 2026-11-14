package dadbot.part4

import com.typesafe.config.ConfigFactory
import dadbot.common.{Chat, ChatMessage, PunGenerator, RecordingChat}
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import org.apache.pekko.Done
import org.apache.pekko.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.apache.pekko.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*

/** A pun generator the test answers by hand, so it decides how long Dad is thinking. */
final class ScriptedPuns extends PunGenerator:
  final case class Request(messages: Seq[ChatMessage], told: Set[String], joke: Promise[String])
  private val requests = LinkedBlockingQueue[Request]()

  def generate(messages: Seq[ChatMessage], told: Set[String]): Future[String] =
    val request = Request(messages, told, Promise())
    requests.put(request)
    request.joke.future

  def next(): Request = Option(requests.poll(5, TimeUnit.SECONDS)).getOrElse(throw AssertionError("Dad never asked"))
  def pending: Boolean = !requests.isEmpty

/** Posts the first joke and never confirms it: what the chat looks like to a Dad whose node crashes right after
  * posting. Later jokes are confirmed as usual.
  */
final class PostThenHang(underlying: RecordingChat) extends Chat:
  private val first = AtomicBoolean(true)
  def reply(chat: String, text: String): Future[Unit] =
    val posted = underlying.reply(chat, text)
    if first.getAndSet(false) then Promise[Unit]().future else posted

/** Never shows or confirms the first joke: what the chat looks like to a Dad whose node crashes while posting. */
final class HangBeforePosting(underlying: RecordingChat) extends Chat:
  private val first = AtomicBoolean(true)
  def reply(chat: String, text: String): Future[Unit] =
    if first.getAndSet(false) then Promise[Unit]().future else underlying.reply(chat, text)

/** Rejects the first joke, as a chat that's briefly down would. */
final class FailFirstPost(underlying: RecordingChat) extends Chat:
  private val first = AtomicBoolean(true)
  def reply(chat: String, text: String): Future[Unit] =
    if first.getAndSet(false) then Future.failed(RuntimeException("chat is down")) else underlying.reply(chat, text)

/** Dad on his own, with Pekko's in-memory journal. `restart()` stops him and recovers him from that journal, as a new
  * node would after a crash.
  */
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
  // Slack's `ts` for each of them.
  private val ids = Map(sebastian -> "1.000001", mattia -> "1.000002", tim -> "1.000003")

  private var puns = ScriptedPuns()
  private var replies = RecordingChat()
  @volatile private var passivated = false
  // A fresh chat per test, so a Dad left over from the previous test can't write to this one's journal.
  private var tests = 0
  private def chatId = s"#engineering-$tests"
  private var dad: EventSourcedBehaviorTestKit[Dad.Command, Dad.Event, Dad.State] = scala.compiletime.uninitialized

  /** A Dad for the chat, who recovers from whatever the journal holds for it. */
  private def newDad(chat: Chat = replies, idle: FiniteDuration = 1.minute) =
    EventSourcedBehaviorTestKit[Dad.Command, Dad.Event, Dad.State](
      system,
      Dad(chatId, puns, chat, _ => passivated = true, quiet, idle)
    )

  override def beforeEach(): Unit =
    puns = ScriptedPuns()
    replies = RecordingChat()
    passivated = false
    tests += 1
    dad = newDad()

  private def say(m: ChatMessage) =
    val result = dad.runCommand[Done](Dad.NewMessage(ids(m), m.from, m.text, _))
    assert(result.reply == Done)
    result

  private def unread(ms: ChatMessage*) = ms.toVector.map(m => Dad.Unread(ids(m), m))

  private def jokes(count: Int): Vector[String] = Await.result(replies.awaitReplies(count), 5.seconds).map(_.text)

  /** Long enough for Dad to start a joke if he were going to. */
  private def waitPastQuiet(): Unit = Thread.sleep(quiet.toMillis * 2)

  "An idempotent Dad" should {
    "save a message before he acknowledges it" in {
      val result = say(sebastian)
      assert(result.events == Seq(Dad.MessageReceived(ids(sebastian), sebastian.from, sebastian.text)))
      assert(result.state.unread == unread(sebastian))
    }

    "acknowledge a copy of a message without saving it again" in {
      say(sebastian)
      val copy = say(sebastian)
      assert(copy.events.isEmpty)
      assert(copy.state.unread == unread(sebastian))
    }

    "ignore copies that arrive while he is thinking and after he has answered" in {
      say(sebastian)
      val request = puns.next()
      assert(say(sebastian).events.isEmpty)
      request.joke.success("joke 1")
      assert(jokes(1) == Vector("joke 1"))
      eventually(assert(dad.getState().pending.isEmpty))

      assert(say(sebastian).events.isEmpty)
      waitPastQuiet()
      assert(!puns.pending, "a copy must not start another joke")
      assert(replies.all.size == 1)
    }

    "tell one joke about everything said before the chat went quiet, and mark it posted" in {
      say(sebastian)
      say(mattia)
      val request = puns.next()
      assert(request.messages == Seq(sebastian, mattia))
      request.joke.success("joke 1")

      assert(jokes(1) == Vector("joke 1"))
      eventually {
        val state = dad.getState()
        assert(state.told == Set("joke 1") && state.unread.isEmpty && state.pending.isEmpty)
      }
    }

    "write the joke down before he posts it" in {
      dad = newDad(chat = HangBeforePosting(replies))
      say(sebastian)
      say(mattia)
      puns.next().joke.success("joke 1")
      eventually {
        val state = dad.getState()
        assert(state.pending.contains(Dad.Written("joke 1", Vector(ids(sebastian), ids(mattia)))))
        assert(state.unread.isEmpty && state.told.isEmpty)
      }
    }

    "keep what is said while he is thinking for the next joke" in {
      say(sebastian)
      val first = puns.next()
      say(mattia)
      say(tim)
      waitPastQuiet()
      assert(!puns.pending, "Dad must not start a second joke while he is still thinking")

      first.joke.success("joke 1")
      val second = puns.next()
      assert(second.messages == Seq(mattia, tim))
      assert(second.told == Set("joke 1"))
    }

    "keep the messages when the pun fails, and try again" in {
      say(sebastian)
      puns.next().joke.failure(RuntimeException("LLM is down"))
      say(mattia)
      assert(puns.next().messages == Seq(sebastian, mattia))
    }

    "post the same joke again when the chat rejects it, without thinking of a new one" in {
      dad = newDad(chat = FailFirstPost(replies))
      say(sebastian)
      puns.next().joke.success("joke 1")
      assert(jokes(1) == Vector("joke 1"))
      assert(!puns.pending)
    }

    "answer a message he received before a crash" in {
      say(sebastian)
      dad.restart()
      // Nobody posts again. The new Dad finds the message in the journal.
      val request = puns.next()
      assert(request.messages == Seq(sebastian))
      request.joke.success("joke 1")
      assert(jokes(1) == Vector("joke 1"))
    }

    "remember the jokes he told and the messages he got before a crash" in {
      say(sebastian)
      puns.next().joke.success("joke 1")
      eventually(assert(dad.getState().told == Set("joke 1")))

      dad.restart()
      assert(say(sebastian).events.isEmpty, "a copy is still a copy after a restart")
      say(mattia)
      val request = puns.next()
      assert(request.messages == Seq(mattia))
      assert(request.told == Set("joke 1"))
    }

    "post the joke he wrote down if he crashes before posting it" in {
      dad = newDad(chat = HangBeforePosting(replies))
      say(sebastian)
      puns.next().joke.success("joke 1")
      eventually(assert(dad.getState().pending.isDefined))

      dad.restart() // written down, never posted
      assert(jokes(1) == Vector("joke 1"))
      assert(!puns.pending, "the joke is in the journal: no need to think of another one")
      eventually(assert(dad.getState() == Dad.State(Set("joke 1"), Set(ids(sebastian)), Vector.empty, None)))
    }

    "post the same joke twice if he crashes after posting it but before marking it posted" in {
      dad = newDad(chat = PostThenHang(replies))
      say(sebastian)
      puns.next().joke.success("joke 1")
      assert(jokes(1) == Vector("joke 1"))

      dad.restart() // posted, but JokePosted never saved
      assert(jokes(2) == Vector("joke 1", "joke 1"), "the chat can't tell Dad it already has it")
      assert(!puns.pending, "it's the joke he wrote down, not a new one")
    }

    "passivate once he has been idle with nothing to do" in {
      dad = newDad(idle = 200.millis)
      say(sebastian)
      Thread.sleep(500)
      assert(!passivated, "Dad must not passivate with a message unread")
      puns.next().joke.success("joke 1")
      eventually(assert(passivated))
    }

    "not passivate with a joke written down but not posted" in {
      dad = newDad(chat = HangBeforePosting(replies), idle = 200.millis)
      say(sebastian)
      puns.next().joke.success("joke 1")
      eventually(assert(dad.getState().pending.isDefined))
      Thread.sleep(500)
      assert(!passivated)
    }
  }
