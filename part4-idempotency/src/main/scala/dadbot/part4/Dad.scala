package dadbot.part4

import dadbot.common.{Chat, ChatMessage, PunGenerator}
import org.apache.pekko.Done
import org.apache.pekko.actor.NoSerializationVerificationNeeded
import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior, SupervisorStrategy}
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import org.apache.pekko.cluster.sharding.typed.ShardingEnvelope
import org.apache.pekko.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity, EntityTypeKey}
import org.apache.pekko.persistence.typed.{PersistenceId, RecoveryCompleted}
import org.apache.pekko.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** One Dad per chat, event sourced as in part 3, and now idempotent.
  *
  *   - Every message carries the chat's own ID for it (Slack's `ts`). Dad saves a message once and acknowledges every
  *     copy, so a chat that retries can't make him read it twice.
  *   - He writes the joke down before he posts it, and marks it posted after. If he crashes in between, the Dad that
  *     takes over posts the joke he wrote down instead of thinking of a new one.
  */
object Dad:
  sealed trait Command

  /** Dad replies `Done` once the message is saved, or right away if he already has it. */
  final case class NewMessage(messageId: String, from: String, text: String, replyTo: ActorRef[Done])
      extends Command
      with CborSerializable
  // Dad sends these to himself, so they never leave the node. `attempt` tells a stale answer (from before a restart
  // or an earlier failure) from the one he is waiting for.
  private case object Quiet extends Command with NoSerializationVerificationNeeded
  private final case class JokeReady(attempt: Int, joke: String, messageIds: Vector[String])
      extends Command
      with NoSerializationVerificationNeeded
  private final case class JokeFailed(attempt: Int, reason: String)
      extends Command
      with NoSerializationVerificationNeeded
  private final case class JokeSent(attempt: Int, joke: String) extends Command with NoSerializationVerificationNeeded
  private final case class PostFailed(attempt: Int, reason: String)
      extends Command
      with NoSerializationVerificationNeeded
  private case object RetryPost extends Command with NoSerializationVerificationNeeded
  private case object Idle extends Command with NoSerializationVerificationNeeded
  // The shard sends this when it passivates Dad.
  private case object Stop extends Command with NoSerializationVerificationNeeded

  sealed trait Event extends CborSerializable
  final case class MessageReceived(messageId: String, from: String, text: String) extends Event

  /** The joke is written down before it's posted. It answers the messages in `messageIds`. */
  final case class JokeWritten(joke: String, messageIds: Vector[String]) extends Event

  /** The chat confirmed the post. */
  final case class JokePosted(joke: String) extends Event

  final case class Unread(messageId: String, message: ChatMessage)

  /** A joke that is written down but not posted yet. */
  final case class Written(joke: String, messageIds: Vector[String])

  /** Everything the journal knows about a chat: the jokes told in it, the ID of every message received, the messages no
    * joke has answered yet, and a joke waiting to be posted.
    */
  final case class State(told: Set[String], seen: Set[String], unread: Vector[Unread], pending: Option[Written])
      extends CborSerializable:
    def apply(event: Event): State = event match
      case MessageReceived(id, from, text) =>
        copy(seen = seen + id, unread = unread :+ Unread(id, ChatMessage(from, text)))
      case JokeWritten(joke, ids) =>
        val answered = ids.toSet
        copy(unread = unread.filterNot(u => answered(u.messageId)), pending = Some(Written(joke, ids)))
      case JokePosted(joke) => copy(told = told + joke, pending = None)

  object State:
    val empty: State = State(Set.empty, Set.empty, Vector.empty, None)

  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("Dad")

  /** Effect's `timeoutOption("2500 millis")`. */
  val QuietPeriod: FiniteDuration = 2500.millis

  /** How long Dad stays around with nothing to do. Remember-entities turns off automatic passivation. */
  val IdleTimeout: FiniteDuration = 30.seconds

  def init(
      system: ActorSystem[?],
      puns: PunGenerator,
      chat: Chat,
      quietPeriod: FiniteDuration = QuietPeriod,
      idleTimeout: FiniteDuration = IdleTimeout
  ): ActorRef[ShardingEnvelope[Command]] =
    ClusterSharding(system).init(
      Entity(TypeKey) { ctx =>
        // With remember-entities, a Dad that stops himself is started again. Passivating through the shard is what
        // makes the shard forget him.
        val passivate = (self: ActorRef[Command]) => ctx.shard ! ClusterSharding.Passivate(self)
        Dad(ctx.entityId, puns, chat, passivate, quietPeriod, idleTimeout)
      }.withStopMessage(Stop)
    )

  def persistenceId(chatId: String): PersistenceId = PersistenceId(TypeKey.name, chatId)

  /** The default extractor's shard id: `abs(entityId.hashCode) % number-of-shards` (1000). */
  def shardOf(chatId: String): String = (math.abs(chatId.hashCode) % 1000).toString

  def apply(
      chatId: String,
      puns: PunGenerator,
      chat: Chat,
      passivate: ActorRef[Command] => Unit,
      quietPeriod: FiniteDuration = QuietPeriod,
      idleTimeout: FiniteDuration = IdleTimeout
  ): Behavior[Command] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers(timers =>
        new Dad(chatId, puns, chat, passivate, quietPeriod, idleTimeout, ctx, timers).behavior
      )
    }

private final class Dad(
    chatId: String,
    puns: PunGenerator,
    chat: Chat,
    passivate: ActorRef[Dad.Command] => Unit,
    quietPeriod: FiniteDuration,
    idleTimeout: FiniteDuration,
    ctx: ActorContext[Dad.Command],
    timers: TimerScheduler[Dad.Command]
):
  import Dad.*

  // The joke Dad is thinking of or posting, if any. Not saved: after a crash the journal says what's left to do.
  private var busy: Option[Int] = None
  private var attempts = 0

  def behavior: EventSourcedBehavior[Command, Event, State] =
    EventSourcedBehavior[Command, Event, State](
      persistenceId(chatId),
      State.empty,
      onCommand,
      (state, event) => state(event)
    ).receiveSignal { case (state, RecoveryCompleted) =>
      ctx.log.info(
        "Dad for {} has entered the chat on {} ({} jokes told, {} messages unread{})",
        chatId,
        Node.name(ctx.system),
        state.told.size,
        state.unread.size,
        if state.pending.isDefined then ", one joke written down but not posted" else ""
      )
      busy = None
      next(state)
    }
      // If the database is down, Dad restarts, replays the journal and tries again. Meanwhile asks time out.
      .onPersistFailure(SupervisorStrategy.restartWithBackoff(1.second, 10.seconds, 0.2))

  // Starting a timer with the same key cancels the previous one, so every message restarts the quiet period.
  private def waitForQuiet(): Unit = timers.startSingleTimer(Quiet, Quiet, quietPeriod)

  /** What to do when Dad isn't busy: post the joke he wrote down, else wait for quiet, else wait to passivate. */
  private def next(state: State): Unit = state.pending match
    case Some(written) => post(written.joke)
    case None          =>
      if state.unread.nonEmpty then waitForQuiet()
      else timers.startSingleTimer(Idle, Idle, idleTimeout)

  private def nextAttempt(): Int =
    attempts += 1
    busy = Some(attempts)
    attempts

  private def post(joke: String): Unit =
    val attempt = nextAttempt()
    ctx.pipeToSelf(chat.reply(chatId, joke)) {
      case Success(_)     => JokeSent(attempt, joke)
      case Failure(cause) => PostFailed(attempt, cause.getMessage)
    }

  private def onCommand(state: State, command: Command): Effect[Event, State] = command match
    // A copy of a message he already saved: the chat didn't hear from him in time and sent it again.
    case NewMessage(messageId, _, _, replyTo) if state.seen(messageId) =>
      ctx.log.debug("Dad for {} already has message {}", chatId, messageId)
      Effect.reply(replyTo)(Done)

    case NewMessage(messageId, from, text, replyTo) =>
      Effect
        .persist[Event, State](MessageReceived(messageId, from, text))
        .thenRun { _ =>
          timers.cancel(Idle)
          // Messages that arrive while Dad is busy wait for the next batch.
          if busy.isEmpty then waitForQuiet()
        }
        .thenReply(replyTo)(_ => Done)

    case Quiet if busy.isEmpty && state.pending.isEmpty && state.unread.nonEmpty =>
      val attempt = nextAttempt()
      val batch = state.unread
      ctx.pipeToSelf(puns.generate(batch.map(_.message), state.told)) {
        case Success(joke)  => JokeReady(attempt, joke, batch.map(_.messageId))
        case Failure(cause) => JokeFailed(attempt, cause.getMessage)
      }
      Effect.none

    // Write the joke down first. Once it's in the journal, nobody thinks of another joke for these messages.
    case JokeReady(attempt, joke, messageIds) if busy.contains(attempt) =>
      Effect.persist(JokeWritten(joke, messageIds)).thenRun(_ => post(joke))

    // A crash before this is saved means the joke is posted again: the chat can't tell Dad it already has it.
    case JokeSent(attempt, joke) if busy.contains(attempt) =>
      Effect.persist(JokePosted(joke)).thenRun { state =>
        busy = None
        next(state)
      }

    // The messages stay unread, so Dad tries again once the chat is quiet.
    case JokeFailed(attempt, reason) if busy.contains(attempt) =>
      ctx.log.warn("Dad for {} lost his train of thought: {}", chatId, reason)
      busy = None
      next(state)
      Effect.none

    // The joke stays written down. He posts the same one again a little later.
    case PostFailed(attempt, reason) if busy.contains(attempt) =>
      ctx.log.warn("Dad for {} couldn't post his joke: {}", chatId, reason)
      busy = None
      timers.startSingleTimer(RetryPost, RetryPost, quietPeriod)
      Effect.none

    case RetryPost if busy.isEmpty =>
      next(state)
      Effect.none

    case Idle if busy.isEmpty && state.unread.isEmpty && state.pending.isEmpty =>
      passivate(ctx.self)
      Effect.none

    case Stop =>
      Effect.stop()

    case _ =>
      Effect.none
