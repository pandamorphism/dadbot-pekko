package dadbot.part5

import org.apache.pekko.Done
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.scalatest.wordspec.AnyWordSpec
import scala.collection.mutable
import scala.concurrent.Future

class WebhookSpec extends AnyWordSpec with ScalatestRouteTest:
  // The route doesn't need a cluster, so don't start one.
  override def testConfigSource: String = "pekko.actor.provider = local"

  private def json(s: String) = HttpEntity(ContentTypes.`application/json`, s)
  private val body = json("""{"messageId":"1.000003","from":"Tim","text":"Is CI down?"}""")

  "The webhook" should {
    "answer 202 once Dad has saved the message, and pass on the chat's message ID" in {
      val told = mutable.Buffer.empty[(String, Webhook.Message)]
      val route = Webhook.route { (chatId, message) =>
        told += chatId -> message
        Future.successful(Done)
      }
      Post("/chats/%23random/messages", body) ~> route ~> check {
        assert(status == StatusCodes.Accepted)
      }
      Post("/chats/%23random/messages", body) ~> route ~> check {
        assert(status == StatusCodes.Accepted, "a copy is answered like the original")
      }
      assert(told.toSeq == Seq.fill(2)("#random" -> Webhook.Message("1.000003", "Tim", "Is CI down?")))
    }

    "reject a message without an ID, since Dad couldn't tell its copies apart" in {
      val route = Route.seal(Webhook.route((_, _) => Future.successful(Done)))
      Post("/chats/%23random/messages", json("""{"from":"Tim","text":"Is CI down?"}""")) ~> route ~> check {
        assert(status == StatusCodes.BadRequest)
      }
    }

    "answer 503 when Dad couldn't save it, so the chat sends it again" in {
      val route = Webhook.route((_, _) => Future.failed(RuntimeException("ask timed out")))
      Post("/chats/%23random/messages", body) ~> route ~> check {
        assert(status == StatusCodes.ServiceUnavailable)
      }
    }

    "draw the workflow, and an execution on it" in {
      val route = Webhook.workflows(
        "flowchart TD",
        key => Future.successful(Option.when(key == "#random/1.000003")(s"progress of $key"))
      )
      Get("/workflows/TellJoke") ~> route ~> check {
        assert(responseAs[String] == "flowchart TD")
      }
      Get("/workflows/TellJoke/%23random/1.000003") ~> route ~> check {
        assert(responseAs[String] == "progress of #random/1.000003")
      }
      Get("/workflows/TellJoke/%23random/9.999999") ~> route ~> check {
        assert(status == StatusCodes.NotFound)
      }
    }
  }
