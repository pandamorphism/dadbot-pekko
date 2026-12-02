package dadbot.part5

import com.typesafe.config.ConfigFactory
import dadbot.common.{ChatMessage, PunGenerator, RecordingChat, Script}
import dadbot.part5.workflow.Mermaid
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import org.apache.pekko.Done
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.cluster.MemberStatus
import org.apache.pekko.cluster.sharding.typed.scaladsl.ClusterSharding
import org.apache.pekko.cluster.typed.{Cluster, Down}
import org.apache.pekko.util.Timeout
import org.slf4j.LoggerFactory
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.*
import scala.util.Try

/** Plays Effect's part 5 conversation on three nodes in one JVM. Dad hands each chat's batch to a `TellJoke` workflow,
  * which posts a joke and gives the room time to laugh. While it waits, the node running `#engineering`'s workflow
  * crashes. A survivor picks the execution up, sees the wait is over, counts the laughs and explains the joke.
  */
@main def part5(): Unit =
  val log = LoggerFactory.getLogger("Program")
  if !Database.prepare() then
    log.error("Postgres isn't reachable on localhost:5432. Start it with `docker compose up -d`.")
    return

  val recording = RecordingChat()
  val puns = CountingPuns(PunGenerator(thinking = 2.seconds))
  // `terminate()` normally runs coordinated shutdown: hand off shards, leave the cluster. With this off, it just stops
  // the node, which is as close to a crash as one JVM gets. Effect waits an hour for laughs. 15 s is enough here.
  val overrides = ConfigFactory.parseString("""
    pekko.coordinated-shutdown.run-by-actor-system-terminate = off
    dadbot.laugh-wait = 15s
  """)
  // Like `Node.start` without the webhook and management endpoints.
  val started = Vector.tabulate(3) { n =>
    val node = ActorSystem(Behaviors.empty[Nothing], "DadBot", Node.config(n, overrides))
    node -> Node.init(node, puns, Slack(recording))
  }
  val nodes = started.map(_._1)
  // Starts executions and reads their journals, from any node.
  val tellJoke = started.head._2

  // Slack's `ts`: unique in the channel, and the same every time Slack sends the message.
  val sequence = AtomicInteger()
  def nextTs(): String = f"${Instant.now().getEpochSecond}.${sequence.incrementAndGet()}%06d"

  final case class Sent(chatId: String, messageId: String, message: ChatMessage)

  // What the webhook does: ask Dad, and only answer the chat once he has saved the message.
  def deliver(via: ActorSystem[?], sent: Sent, patience: Timeout = Node.SaveTimeout): Boolean =
    given Timeout = patience
    val saved = ClusterSharding(via)
      .entityRefFor(Dad.TypeKey, sent.chatId)
      .ask[Done](Dad.NewMessage(sent.messageId, sent.message.from, sent.message.text, _))
    Try(Await.result(saved, 10.seconds)).isSuccess

  def post(via: ActorSystem[?], chatId: String, message: ChatMessage, patience: Timeout = Node.SaveTimeout): Sent =
    val sent = Sent(chatId, nextTs(), message)
    log.info(s"$chatId · ${message.from}: ${message.text}  (${sent.messageId} via ${Node.name(via)})")
    if !deliver(via, sent, patience) then log.info(s"$chatId · (no 202 in time: the chat will send it again)")
    sent

  def retry(via: ActorSystem[?], sent: Sent): Unit =
    log.info(s"${sent.chatId} · (the chat sends ${sent.message.from}'s message ${sent.messageId} again)")
    deliver(via, sent): Unit

  def nodeAt(address: org.apache.pekko.actor.Address, among: Seq[ActorSystem[?]]): ActorSystem[?] =
    among.find(node => Cluster(node).selfMember.address == address).get

  def diagram(via: ActorSystem[?], key: String): String =
    given Timeout = 5.seconds
    Await.result(started.find(_._1 eq via).get._2.diagram(key), 10.seconds).getOrElse("(no such execution)")

  var alive = nodes
  try
    while nodes.exists(node => Cluster(node).state.members.count(_.status == MemberStatus.Up) < 3) do Thread.sleep(100)
    log.info("--- Three nodes are up. This is TellJoke, drawn from its definition before it ever ran ---")
    log.info("\n" + Mermaid.render(tellJoke.workflow.flow))

    // Effect's script. The first answer is too slow for the chat, so it sends the message again right away, and once
    // more much later.
    val sebastian = post(nodes(0), Script.engineering, Script.sebastian, patience = 1.millis)
    retry(nodes(0), sebastian)
    Thread.sleep(1000)
    post(nodes(1), Script.engineering, Script.mattia)
    post(nodes(2), Script.random, Script.tim)
    Await.result(recording.awaitReplies(2), 15.seconds)
    retry(nodes(2), sebastian)

    // Sebastian's message came first in #engineering's batch, so it names the execution.
    val key = TellJoke.key(TellJoke.Input(Script.engineering, Vector(TellJoke.Message(sebastian.messageId, "", ""))))
    // The post is out. Wait until the execution has also saved when it wakes up.
    given Timeout = 5.seconds
    while !Await.result(tellJoke.journal(key), 10.seconds).sleeps.contains("WaitForLaughs") do Thread.sleep(50)
    log.info(s"--- Both jokes are posted. TellJoke $key is waiting for laughs ---")
    log.info("\n" + diagram(nodes(0), key))

    // The crash. Its executions are remembered in the journal, so they start again on the survivors.
    val host = nodeAt(Node.hostOf(nodes(0), tellJoke.workflow.typeKey, key).get, nodes)
    val survivor = nodes.find(_ ne host).get
    log.info(s"--- ${Node.name(host)}, which runs TellJoke $key, crashes while it waits ---")
    host.terminate()
    Await.ready(host.whenTerminated, 30.seconds)
    alive = nodes.filter(_ ne host)
    // As in part 3: down it now instead of waiting for the split brain resolver. Its shards move once it's removed,
    // after `down-removal-margin` (20 s). By then the 15 s wait is over, so the workflow goes on right away.
    Cluster(survivor).manager ! Down(Cluster(host).selfMember.address)
    log.info(s"--- ${Node.name(host)} is down. Its shards move in about 20 s ---")

    // Two jokes and two explanations: nobody laughs at the mock Slack.
    val replies = Await.result(recording.awaitReplies(4), 90.seconds)
    Thread.sleep(500) // let ExplainJoke's result be saved
    val movedTo = Node.hostOf(survivor, tellJoke.workflow.typeKey, key).map(nodeAt(_, alive)).map(Node.name)
    log.info(s"--- TellJoke $key finished on ${movedTo.getOrElse("a survivor")} ---")
    log.info("\n" + diagram(survivor, key))
    log.info(
      s"${Script.engineering} heard ${replies.count(_.chat == Script.engineering)} posts and #random " +
        s"${replies.count(_.chat == Script.random)}, a joke and its explanation each. The chat sent Sebastian's " +
        s"message 3 times, and Dad asked the pun generator ${puns.asked} times."
    )
  finally
    // One at a time: each node leaves the cluster gracefully before the next one starts to.
    alive.foreach { node =>
      Await.ready(CoordinatedShutdown(node).run(CoordinatedShutdown.UnknownReason), 30.seconds)
    }

/** Counts how often Dad asks for a joke. */
final class CountingPuns(underlying: PunGenerator) extends PunGenerator:
  private val count = AtomicInteger()
  def asked: Int = count.get
  def generate(messages: Seq[ChatMessage], told: Set[String]): Future[String] =
    count.incrementAndGet()
    underlying.generate(messages, told)
