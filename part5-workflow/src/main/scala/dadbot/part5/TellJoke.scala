package dadbot.part5

import dadbot.common.{ChatMessage, PunGenerator}
import dadbot.part5.workflow.{Flow, Retries, Workflow}
import dadbot.part5.workflow.Flow.{activity, branch, done, sleep}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import spray.json.DefaultJsonProtocol.*
import spray.json.RootJsonFormat

/** Effect's `TellJoke` workflow, as data: write a joke, post it, give the room an hour, count the laughs, and if nobody
  * laughed, explain the joke.
  *
  * Effect's steps share variables (`joke`, `ts`) through the workflow function. Here each step hands the next one what
  * it needs, and every result is saved as JSON.
  */
object TellJoke:
  final case class Message(messageId: String, from: String, text: String)

  /** Which chat, and the batch of messages the joke is about. */
  final case class Input(chat: String, messages: Vector[Message])
  final case class Joke(chat: String, text: String)
  final case class Posted(chat: String, joke: String, ts: String)
  final case class Laughs(chat: String, joke: String, ts: String, count: Int)

  given RootJsonFormat[Message] = jsonFormat3(Message.apply)
  given RootJsonFormat[Input] = jsonFormat2(Input.apply)
  given RootJsonFormat[Joke] = jsonFormat2(Joke.apply)
  given RootJsonFormat[Posted] = jsonFormat3(Posted.apply)
  given RootJsonFormat[Laughs] = jsonFormat4(Laughs.apply)

  val Name = "TellJoke"

  /** Same batch, same execution. Only the first message counts, as in Effect: if the batch is sent again with more
    * messages in it, they don't start a second joke.
    */
  def key(input: Input): String = s"${input.chat}/${input.messages.head.messageId}"

  /** Effect waits an hour. */
  val LaughWait: FiniteDuration = 1.hour

  def apply(
      jokeBook: JokeBook,
      puns: PunGenerator,
      slack: Slack,
      laughWait: FiniteDuration = LaughWait,
      retries: Retries = Retries.default
  ): Workflow[Input] =
    // Only small transformations of results run here.
    given ExecutionContext = ExecutionContext.parasitic

    // Effect's WriteJoke reads the jokes told and saves the new one in one transaction with the activity's result.
    // Ours writes it down in Dad's journal under the step's idempotency key, and the first joke written for a key wins:
    // if this step runs again after a crash, it gets back the joke it wrote the first time.
    val writeJoke = activity[Input, Joke]("WriteJoke") { (step, in) =>
      jokeBook.jokes(in.chat, step.idempotencyKey).flatMap {
        case JokeBook.Jokes(_, Some(written)) => Future.successful(Joke(in.chat, written))
        case JokeBook.Jokes(told, None)       =>
          puns
            .generate(in.messages.map(m => ChatMessage(m.from, m.text)), told)
            .flatMap(jokeBook.remember(in.chat, step.idempotencyKey, _))
            .map(Joke(in.chat, _))
      }
    }

    // A crash after the post but before its `ts` is saved posts the joke again: the chat can't tell us it has it.
    val postJoke = activity[Joke, Posted]("PostJoke") { (_, joke) =>
      slack.reply(joke.chat, joke.text).map(Posted(joke.chat, joke.text, _))
    }

    val countLaughs = activity[Posted, Laughs]("CountLaughs") { (_, posted) =>
      slack.reactionCount(posted.chat, posted.ts).map(Laughs(posted.chat, posted.joke, posted.ts, _))
    }

    val explainJoke = activity[Laughs, Unit]("ExplainJoke") { (_, laughs) =>
      puns.explain(laughs.joke).flatMap(slack.reply(laughs.chat, _)).map(_ => ())
    }

    val flow: Flow[Input, Unit] =
      writeJoke >>> postJoke >>> sleep("WaitForLaughs", laughWait) >>> countLaughs >>>
        branch[Laughs, Unit]("Nobody laughed?", _.count == 0)(yes = explainJoke, no = done)

    Workflow(Name, key, flow, retries)

/** The jokes told in a chat, kept by its Dad. */
trait JokeBook:
  /** The jokes told in the chat, and the one written down under `key`, if any. */
  def jokes(chat: String, key: String): Future[JokeBook.Jokes]

  /** Writes `joke` down under `key`, unless a joke is already written there. Returns the joke that is. */
  def remember(chat: String, key: String, joke: String): Future[String]

object JokeBook:
  final case class Jokes(told: Set[String], written: Option[String]) extends CborSerializable
