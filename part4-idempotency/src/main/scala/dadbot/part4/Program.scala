package dadbot.part4

import com.typesafe.config.ConfigFactory
import dadbot.common.{Chat, ChatMessage, PunGenerator, RecordingChat, Reply, Script}
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import org.apache.pekko.Done
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.cluster.MemberStatus
import org.apache.pekko.cluster.sharding.typed.scaladsl.ClusterSharding
import org.apache.pekko.cluster.typed.{Cluster, Down}
import org.apache.pekko.persistence.query.PersistenceQuery
import org.apache.pekko.persistence.r2dbc.query.scaladsl.R2dbcReadJournal
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.util.Timeout
import org.slf4j.LoggerFactory
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*
import scala.util.Try

/** Plays Effect's part 4 conversation on three nodes in one JVM: the chat sends Sebastian's message three times, and
  * Dad's journal has it once. Then the node hosting #engineering crashes while its Dad is posting a joke he has written
  * down, and the Dad that takes over posts that joke instead of thinking of a new one.
  */
@main def part4(): Unit =
  val log = LoggerFactory.getLogger("Program")
  if !Database.prepare() then
    log.error("Postgres isn't reachable on localhost:5432. Start it with `docker compose up -d`.")
    return

  val recording = RecordingChat()
  val chat = HoldingChat(recording)
  val puns = CountingPuns(PunGenerator(thinking = 2.seconds))
  // `terminate()` normally runs coordinated shutdown: hand off shards, leave the cluster. With this off, it just
  // stops the node, which is as close to a crash as one JVM gets. Nodes that end normally run it explicitly.
  val crashable = ConfigFactory.parseString("pekko.coordinated-shutdown.run-by-actor-system-terminate = off")
  val nodes = Vector.tabulate(3)(n => Node.start(n, puns, chat, endpoints = false, overrides = crashable))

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

  /** How often the message is in the journal, read back with Pekko Persistence Query. */
  def copies(via: ActorSystem[?], sent: Sent): Int =
    given ActorSystem[?] = via
    val journal = PersistenceQuery(via).readJournalFor[R2dbcReadJournal](R2dbcReadJournal.Identifier)
    val count = journal
      .currentEventsByPersistenceId(Dad.persistenceId(sent.chatId).id, 0L, Long.MaxValue)
      .map(_.event)
      .collect { case Dad.MessageReceived(id, _, _) if id == sent.messageId => 1 }
      .runWith(Sink.fold(0)(_ + _))
    Await.result(count, 10.seconds)

  def hostOf(chatId: String, among: Seq[ActorSystem[?]]): ActorSystem[?] =
    val address = Node.hostOf(among.head, chatId).get
    among.find(node => Cluster(node).selfMember.address == address).get

  def report(replies: Vector[Reply]): Unit =
    val repeats = replies.groupBy(_.chat).collect { case (c, rs) if rs.map(_.text).distinct.size < rs.size => c }
    if repeats.isEmpty then log.info("No chat heard the same joke twice.")
    else log.warn(s"Repeated joke in ${repeats.mkString(", ")}!")

  var alive = nodes
  try
    while nodes.exists(node => Cluster(node).state.members.count(_.status == MemberStatus.Up) < 3) do Thread.sleep(100)
    log.info("--- Three nodes are up ---")

    // Effect's script. The first answer is too slow for the chat (the 503 of part 3), so it sends the message again
    // right away, and once more much later.
    val sebastian = post(nodes(0), Script.engineering, Script.sebastian, patience = 1.millis)
    retry(nodes(0), sebastian)
    Thread.sleep(1000)
    post(nodes(1), Script.engineering, Script.mattia)
    post(nodes(2), Script.random, Script.tim)
    Await.result(recording.awaitReplies(2), 15.seconds)

    retry(nodes(2), sebastian)
    Thread.sleep(4000)
    log.info(
      s"The chat sent Sebastian's message 3 times. Dad's journal has ${copies(nodes(0), sebastian)} copy, " +
        s"and ${Script.engineering} heard ${recording.all.count(_.chat == Script.engineering)} joke."
    )

    // The dual write: posting the joke and saving that it's posted can't happen in one transaction.
    val host = hostOf(Script.engineering, nodes)
    val survivor = nodes.find(_ ne host).get
    val held = chat.holdNext(Script.engineering)
    post(survivor, Script.engineering, ChatMessage("Sebastian", "Still flaky?"))
    val joke = Await.result(held, 15.seconds)
    val asked = puns.asked
    log.info(s"--- ${Node.name(host)} crashes while Dad posts \"$joke\". It's written down, not posted ---")
    host.terminate()
    Await.ready(host.whenTerminated, 30.seconds)
    alive = nodes.filter(_ ne host)
    // As in part 3: down it now instead of waiting for the split brain resolver. Its shards move once it's removed,
    // after `down-removal-margin` (20 s).
    Cluster(survivor).manager ! Down(Cluster(host).selfMember.address)
    log.info(s"--- ${Node.name(host)} is down. Its shards move in about 20 s ---")

    val replies = Await.result(recording.awaitReplies(3), 60.seconds)
    log.info(
      s"Dad on ${Node.name(hostOf(Script.engineering, alive))} posted the joke he had written down " +
        s"(${if replies.last.text == joke then "the same one" else "a different one!"}), " +
        s"and asked the pun generator ${puns.asked - asked} more times."
    )
    report(replies)
  finally
    // One at a time: each node leaves the cluster gracefully before the next one starts to.
    alive.foreach { node =>
      Await.ready(CoordinatedShutdown(node).run(CoordinatedShutdown.UnknownReason), 30.seconds)
    }

/** A chat that can hold one post: it never confirms it and never shows it, as if the node crashed mid-request. */
final class HoldingChat(underlying: Chat) extends Chat:
  private var holding: Option[(String, Promise[String])] = None

  /** The next post to `chatId` hangs. Completes with its text. */
  def holdNext(chatId: String): Future[String] = synchronized {
    val held = Promise[String]()
    holding = Some(chatId -> held)
    held.future
  }

  def reply(chat: String, text: String): Future[Unit] =
    val held = synchronized {
      holding.collect { case (`chat`, promise) => holding = None; promise }
    }
    held match
      case Some(promise) =>
        promise.success(text)
        Promise[Unit]().future
      case None => underlying.reply(chat, text)

/** Counts how often Dad asks for a joke. */
final class CountingPuns(underlying: PunGenerator) extends PunGenerator:
  private val count = AtomicInteger()
  def asked: Int = count.get
  def generate(messages: Seq[ChatMessage], told: Set[String]): Future[String] =
    count.incrementAndGet()
    underlying.generate(messages, told)
