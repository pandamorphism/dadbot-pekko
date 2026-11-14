package dadbot.part4

import org.apache.pekko.Done
import org.apache.pekko.http.scaladsl.marshallers.sprayjson.SprayJsonSupport.*
import org.apache.pekko.http.scaladsl.model.StatusCodes
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.server.Route
import scala.concurrent.Future
import scala.util.{Failure, Success}
import spray.json.DefaultJsonProtocol.*
import spray.json.RootJsonFormat

/** The chat webhook. As in part 3, it only answers once Dad has saved the message. */
object Webhook:
  /** `messageId` is the chat's own ID for the message (Slack's `ts`). It's the same every time the chat sends it. */
  final case class Message(messageId: String, from: String, text: String)
  given RootJsonFormat[Message] = jsonFormat3(Message.apply)

  /** `POST /chats/{chatId}/messages`: 202 once the message is in the journal, 503 if Dad didn't confirm that in time,
    * so the chat sends it again. The 503'd message may still be saved, because sharding buffers it. The retry carries
    * the same `messageId`, so Dad saves it once and answers 202 to the copy.
    */
  def route(tell: (String, Message) => Future[Done]): Route =
    path("chats" / Segment / "messages") { chatId =>
      post {
        entity(as[Message]) { message =>
          onComplete(tell(chatId, message)) {
            case Success(_) => complete(StatusCodes.Accepted)
            case Failure(_) => complete(StatusCodes.ServiceUnavailable)
          }
        }
      }
    }
