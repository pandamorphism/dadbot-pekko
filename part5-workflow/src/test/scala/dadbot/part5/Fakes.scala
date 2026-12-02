package dadbot.part5

import dadbot.common.{ChatMessage, PunGenerator, RecordingChat}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*

/** What the next call does. `Hang` never answers, as if the node crashed during it. */
enum Mode:
  case Normal, Hang, Fail

  /** Slack shows the post but the answer never arrives: a crash right after posting. */
  case PostThenHang

/** Calls take their modes from a queue, then behave normally. */
trait Scripted:
  private var modes = List.empty[Mode]
  def script(next: Mode*): Unit = synchronized { modes = modes ++ next }
  protected def nextMode(): Mode = synchronized {
    modes match
      case head :: tail => modes = tail; head
      case Nil          => Mode.Normal
  }

/** The real pun generator, quick, counting how often it's asked. */
final class TestPuns extends PunGenerator with Scripted:
  private val underlying = PunGenerator(thinking = 10.millis)
  private val count = AtomicInteger()
  def asked: Int = count.get

  def generate(messages: Seq[ChatMessage], told: Set[String]): Future[String] =
    count.incrementAndGet()
    nextMode() match
      case Mode.Hang => Promise[String]().future
      case Mode.Fail => Future.failed(RuntimeException("LLM is down"))
      case _         => underlying.generate(messages, told)

/** A Slack that records posts, and reports `laughs` reactions on every post. */
final class TestSlack(val recording: RecordingChat = RecordingChat()) extends Slack with Scripted:
  @volatile var laughs = 0
  private val underlying = Slack(recording)

  def reply(chat: String, text: String): Future[String] = nextMode() match
    case Mode.Hang         => Promise[String]().future
    case Mode.Fail         => Future.failed(RuntimeException("chat is down"))
    case Mode.PostThenHang => underlying.reply(chat, text); Promise[String]().future
    case Mode.Normal       => underlying.reply(chat, text)

  def reactionCount(chat: String, ts: String): Future[Int] = Future.successful(laughs)

/** Dad's joke book without Dad: first write for a key wins. `Hang` on `remember` writes the joke down but never
  * answers, as if the node crashed right after Dad saved it.
  */
final class MemoryJokeBook extends JokeBook with Scripted:
  private var written = Map.empty[(String, String), String]
  def size: Int = synchronized(written.size)

  def jokes(chat: String, key: String): Future[JokeBook.Jokes] = synchronized {
    Future.successful(
      JokeBook.Jokes(written.collect { case ((`chat`, _), joke) => joke }.toSet, written.get(chat -> key))
    )
  }

  def remember(chat: String, key: String, joke: String): Future[String] =
    val kept = synchronized {
      if !written.contains(chat -> key) then written += (chat -> key) -> joke
      written(chat -> key)
    }
    nextMode() match
      case Mode.Hang => Promise[String]().future
      case _         => Future.successful(kept)
