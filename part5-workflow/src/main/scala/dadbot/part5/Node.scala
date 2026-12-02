package dadbot.part5

import com.typesafe.config.{Config, ConfigFactory}
import dadbot.common.PunGenerator
import dadbot.part5.workflow.{Executions, Mermaid, WorkflowEntity}
import org.apache.pekko.actor.Address
import org.apache.pekko.actor.typed.{ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.AskPattern.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.cluster.Cluster as ClassicCluster
import org.apache.pekko.cluster.sharding.ShardRegion.ClusterShardingStats
import org.apache.pekko.cluster.sharding.typed.GetClusterShardingStats
import org.apache.pekko.cluster.sharding.typed.scaladsl.{ClusterSharding, EntityTypeKey}
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.server.Directives.concat
import org.apache.pekko.management.scaladsl.PekkoManagement
import org.apache.pekko.util.Timeout
import org.slf4j.LoggerFactory
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.DurationConverters.*

/** One DadBot node: a cluster member that hosts Dads and `TellJoke` executions, serves the webhook and exposes Pekko
  * Management.
  */
object Node:
  val BasePort = 25520

  /** part5.conf over reference.conf. */
  def baseConfig: Config = ConfigFactory.load("part5")

  /** How long the webhook waits for Dad to save a message before it answers 503. */
  val SaveTimeout: Timeout = 5.seconds

  private val log = LoggerFactory.getLogger("Node")

  /** Node `n` listens on 2552n (cluster), 808n (webhook) and 855n (management). */
  def config(n: Int, overrides: Config = ConfigFactory.empty): Config =
    overrides
      .withFallback(ConfigFactory.parseString(s"""
        dadbot.node = "node-$n"
        dadbot.webhook.port = ${8080 + n}
        pekko.remote.artery.canonical.port = ${BasePort + n}
        pekko.management.http.port = ${8550 + n}
      """))
      .withFallback(baseConfig)

  def name(system: ActorSystem[?]): String = system.settings.config.getString("dadbot.node")

  /** The default extractor's shard id: `abs(entityId.hashCode) % number-of-shards` (1000). */
  def shardOf(entityId: String): String = (math.abs(entityId.hashCode) % 1000).toString

  /** Asks the cluster which node hosts the entity's shard right now, if it has been allocated. */
  def hostOf(system: ActorSystem[?], typeKey: EntityTypeKey[?], entityId: String): Option[Address] =
    given ActorSystem[?] = system
    given Timeout = 5.seconds
    val stats = Await.result(
      ClusterSharding(system).shardState.ask[ClusterShardingStats](GetClusterShardingStats(typeKey, 3.seconds, _)),
      5.seconds
    )
    stats.regions.collectFirst { case (address, region) if region.stats.contains(shardOf(entityId)) => address }

  /** Starts Dads and `TellJoke` on this node. They need each other: Dad starts workflows, and the workflow's WriteJoke
    * asks Dad for his joke book. Both only look the other up when they use it, by then both are running.
    */
  def init(
      system: ActorSystem[?],
      puns: PunGenerator,
      slack: Slack,
      quietPeriod: FiniteDuration = Dad.QuietPeriod
  ): Executions[TellJoke.Input] =
    val laughWait = system.settings.config.getDuration("dadbot.laugh-wait").toScala
    val tellJoke = WorkflowEntity.init(system, TellJoke(Dad.jokeBook(system), puns, slack, laughWait))
    given Timeout = SaveTimeout
    Dad.init(system, tellJoke.start, quietPeriod)
    tellJoke

  def start(
      n: Int,
      puns: PunGenerator,
      slack: Slack,
      endpoints: Boolean = true,
      overrides: Config = ConfigFactory.empty
  ): ActorSystem[Nothing] =
    ActorSystem(guardian(puns, slack, endpoints), "DadBot", config(n, overrides))

  private def guardian(puns: PunGenerator, slack: Slack, endpoints: Boolean): Behavior[Nothing] =
    Behaviors.setup[Nothing] { ctx =>
      val system = ctx.system
      val tellJoke = init(system, puns, slack)
      if endpoints then
        given ActorSystem[Nothing] = system
        given Timeout = SaveTimeout
        val sharding = ClusterSharding(system)
        val webhook = Webhook.route { (chatId, message) =>
          sharding
            .entityRefFor(Dad.TypeKey, chatId)
            .ask(Dad.NewMessage(message.messageId, message.from, message.text, _))
        }
        val workflows = Webhook.workflows(Mermaid.render(tellJoke.workflow.flow), tellJoke.diagram)
        Http()
          .newServerAt("127.0.0.1", system.settings.config.getInt("dadbot.webhook.port"))
          .bind(concat(webhook, workflows))
        PekkoManagement(system).start()
        // Pekko's own logs are at WARN (common/logback.xml), so say when the node is ready. The callback runs on
        // another thread, where ctx.log must not be used.
        ClassicCluster(system).registerOnMemberUp(
          log.info(
            "{} is Up: webhook on :{}, management on :{}",
            name(system),
            system.settings.config.getInt("dadbot.webhook.port"),
            system.settings.config.getInt("pekko.management.http.port")
          )
        )
      Behaviors.empty
    }

/** Starts node `n` (0, 1 or 2) and runs until it leaves the cluster or the process is stopped. */
@main def startNode(n: Int): Unit =
  if !Database.prepare(reset = false) then
    LoggerFactory
      .getLogger("Node")
      .error("Postgres isn't reachable on localhost:5432. Start it with `docker compose up -d`.")
  else
    val system = Node.start(n, PunGenerator(thinking = 2.seconds), Slack())
    Await.ready(system.whenTerminated, Duration.Inf): Unit
