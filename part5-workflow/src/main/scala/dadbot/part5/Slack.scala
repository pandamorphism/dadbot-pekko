package dadbot.part5

import dadbot.common.Chat
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The chat as part 5 needs it: a post returns its timestamp (Slack's `ts`), and a post can be asked for its reactions.
  */
trait Slack:
  def reply(chat: String, text: String): Future[String]
  def reactionCount(chat: String, ts: String): Future[Int]

object Slack:
  /** Effect's local mock: posts go to `chat` (the log by default), each gets a random `ts`, and nobody ever laughs, so
    * Dad always explains his joke.
    */
  def apply(chat: Chat = Chat.logging): Slack = new Slack:
    def reply(to: String, text: String): Future[String] =
      chat.reply(to, text).map(_ => UUID.randomUUID().toString)(using ExecutionContext.parasitic)
    def reactionCount(to: String, ts: String): Future[Int] = Future.successful(0)
