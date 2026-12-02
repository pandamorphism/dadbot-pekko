package dadbot.part5

import com.typesafe.config.ConfigFactory
import dadbot.common.{PunGenerator, RecordingChat}
import dadbot.part5.workflow.Executions
import org.apache.pekko.Done
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.cluster.MemberStatus
import org.apache.pekko.cluster.sharding.typed.scaladsl.ClusterSharding
import org.apache.pekko.cluster.typed.{Cluster, Down, Join}
import org.apache.pekko.util.Timeout
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec
import scala.concurrent.Await
import scala.concurrent.duration.*

/** Three nodes in one JVM, sharing the journal in Postgres. Canceled when Postgres isn't running:
  * `docker compose up -d`.
  */
class ClusterSpec extends AnyWordSpec with BeforeAndAfterAll with Eventually:
  override given patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(30, Seconds))

  private val config = ConfigFactory
    .parseString("""
      pekko.remote.artery.canonical.port = 0
      pekko.cluster.seed-nodes = []
      pekko.actor.serialize-messages = on
      # terminate() stops a node without leaving the cluster or handing off its shards: a crash.
      pekko.coordinated-shutdown.run-by-actor-system-terminate = off
      # The split brain resolver's default (stable-after, 20 s) before a downed node is removed and its shards move.
      pekko.cluster.down-removal-margin = 2s
      dadbot.laugh-wait = 4s
    """)
    .withFallback(Node.baseConfig)

  private lazy val postgres = Database.prepare(config = config)

  private val recording = RecordingChat()
  private var nodes = Vector.empty[(ActorSystem[Nothing], Executions[TellJoke.Input])]

  private def start(): Unit =
    val systems = Vector.fill(3)(ActorSystem(Behaviors.empty[Nothing], "DadBot", config))
    systems.foreach(node => Cluster(node).manager ! Join(Cluster(systems.head).selfMember.address))
    eventually {
      systems.foreach(node => assert(Cluster(node).state.members.count(_.status == MemberStatus.Up) == 3))
    }
    nodes =
      systems.map(node => node -> Node.init(node, PunGenerator(thinking = 50.millis), Slack(recording), 300.millis))

  override def afterAll(): Unit =
    nodes.foreach((node, _) =>
      Await.ready(CoordinatedShutdown(node).run(CoordinatedShutdown.UnknownReason), 30.seconds)
    )

  private def save(via: ActorSystem[?], chatId: String, messageId: String, from: String, text: String): Unit =
    given Timeout = 10.seconds
    Await.result(
      ClusterSharding(via).entityRefFor(Dad.TypeKey, chatId).ask[Done](Dad.NewMessage(messageId, from, text, _)),
      15.seconds
    )

  "TellJoke on three nodes" should {
    "finish on another node when the node running it crashes while it sleeps" in {
      assume(postgres, "Postgres isn't running: docker compose up -d")
      start()

      save(nodes(0)._1, "#engineering", "1.000001", "Sebastian", "Why is this test flaky?")
      save(nodes(1)._1, "#engineering", "1.000001", "Sebastian", "Why is this test flaky?") // a copy
      val joke = Await.result(recording.awaitReplies(1), 10.seconds).head.text

      // The joke is posted, and the workflow waits 4 s for laughs. Crash the node running it.
      val key = "#engineering/1.000001"
      val typeKey = nodes.head._2.workflow.typeKey
      val host = Node.hostOf(nodes.head._1, typeKey, key).get
      val (crashing, _) = nodes.find((node, _) => Cluster(node).selfMember.address == host).get
      val (survivor, executions) = nodes.find(_._1 ne crashing).get
      given Timeout = 10.seconds
      assert(Await.result(executions.journal(key), 10.seconds).sleeps.contains("WaitForLaughs"))
      crashing.terminate()
      Await.ready(crashing.whenTerminated, 10.seconds)
      nodes = nodes.filter(_._1 ne crashing)
      Cluster(survivor).manager ! Down(host)

      // Remember-entities starts the execution on a survivor. Its journal says it's asleep: it sets the timer for
      // what's left, counts the laughs and explains the joke.
      val replies = Await.result(recording.awaitReplies(2), 30.seconds)
      assert(replies.map(_.text) == Vector(joke, Await.result(PunGenerator(1.milli).explain(joke), 1.second)))
      eventually(assert(Await.result(executions.progress(key), 10.seconds).exists(_.finished)))
      assert(Node.hostOf(survivor, typeKey, key).exists(_ != host))
    }
  }
