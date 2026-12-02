package dadbot.part5

import dadbot.common.ChatMessage
import org.apache.pekko.Done
import org.apache.pekko.actor.NoSerializationVerificationNeeded
import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior, SupervisorStrategy}
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import org.apache.pekko.cluster.sharding.typed.ShardingEnvelope
import org.apache.pekko.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity, EntityTypeKey}
import org.apache.pekko.persistence.typed.{PersistenceId, RecoveryCompleted}
import org.apache.pekko.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import org.apache.pekko.util.Timeout
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** One Dad per chat. He saves every message once, as in part 4, and waits for the chat to go quiet. Then he hands the
  * batch to a `TellJoke` workflow and marks it handed off once the workflow is saved. Writing, posting and explaining
  * the joke is the workflow's business now.
  *
  * He also keeps the chat's joke book: the jokes told in it, each written down under the key of the workflow step that
  * wrote it.
  */
object Dad:
  sealed trait Command

  /** Dad replies `Done` once the message is saved, or right away if he already has it. */
  final case class NewMessage(messageId: String, from: String, text: String, replyTo: ActorRef[Done])
      extends Command
      with CborSerializable

  /** The jokes told, and the one written under `key`. */
  final case class GetJokes(key: String, replyTo: ActorRef[JokeBook.Jokes]) extends Command with CborSerializable

  /** Writes the joke down under `key` unless one already is, and replies with the joke written there. */
  final case class RememberJoke(key: String, joke: String, replyTo: ActorRef[Remembered])
      extends Command
      with CborSerializable
  final case class Remembered(joke: String) extends CborSerializable

  // Dad sends these to himself, so they never leave the node. `attempt` tells a stale answer from the one he waits for.
  private case object Quiet extends Command with NoSerializationVerificationNeeded
  private final case class HandedOff(attempt: Int, messageIds: Vector[String])
      extends Command
      with NoSerializationVerificationNeeded
  private final case class HandOffFailed(attempt: Int, reason: String)
      extends Command
      with NoSerializationVerificationNeeded
  private case object Idle extends Command with NoSerializationVerificationNeeded
  // The shard sends this when it passivates Dad.
  private case object Stop extends Command with NoSerializationVerificationNeeded

  sealed trait Event extends CborSerializable
  final case class MessageReceived(messageId: String, from: String, text: String) extends Event

  /** A `TellJoke` workflow has these messages. */
  final case class BatchHandedOff(messageIds: Vector[String]) extends Event

  /** A workflow step wrote a joke down. */
  final case class JokeWritten(key: String, joke: String) extends Event

  final case class Unread(messageId: String, message: ChatMessage)

  /** The ID of every message received, the messages no workflow has yet, and every joke written, by key. */
  final case class State(seen: Set[String], unread: Vector[Unread], jokes: Map[String, String])
      extends CborSerializable:
    def told: Set[String] = jokes.values.toSet

    def apply(event: Event): State = event match
      case MessageReceived(id, from, text) =>
        copy(seen = seen + id, unread = unread :+ Unread(id, ChatMessage(from, text)))
      case BatchHandedOff(ids) =>
        val handed = ids.toSet
        copy(unread = unread.filterNot(u => handed(u.messageId)))
      case JokeWritten(key, joke) => copy(jokes = jokes + (key -> joke))

  object State:
    val empty: State = State(Set.empty, Vector.empty, Map.empty)

  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("Dad")

  /** Effect's `timeoutOption("2500 millis")`. */
  val QuietPeriod: FiniteDuration = 2500.millis

  /** How long Dad stays around with nothing to do. Remember-entities turns off automatic passivation. */
  val IdleTimeout: FiniteDuration = 30.seconds

  /** Hands a batch to the workflow. Completes once the workflow is saved. */
  type StartJoke = TellJoke.Input => Future[Done]

  def init(
      system: ActorSystem[?],
      startJoke: StartJoke,
      quietPeriod: FiniteDuration = QuietPeriod,
      idleTimeout: FiniteDuration = IdleTimeout
  ): ActorRef[ShardingEnvelope[Command]] =
    ClusterSharding(system).init(
      Entity(TypeKey) { ctx =>
        // With remember-entities, a Dad that stops himself is started again. Passivating through the shard is what
        // makes the shard forget him.
        val passivate = (self: ActorRef[Command]) => ctx.shard ! ClusterSharding.Passivate(self)
        Dad(ctx.entityId, startJoke, passivate, quietPeriod, idleTimeout)
      }.withStopMessage(Stop)
    )

  /** The joke book the workflow uses: each chat's Dad, through sharding. */
  def jokeBook(system: ActorSystem[?], timeout: Timeout = 5.seconds): JokeBook = new JokeBook:
    private given Timeout = timeout
    private def dad(chat: String) = ClusterSharding(system).entityRefFor(TypeKey, chat)

    def jokes(chat: String, key: String): Future[JokeBook.Jokes] = dad(chat).ask(GetJokes(key, _))

    def remember(chat: String, key: String, joke: String): Future[String] =
      dad(chat).ask[Remembered](RememberJoke(key, joke, _)).map(_.joke)(using system.executionContext)

  def persistenceId(chatId: String): PersistenceId = PersistenceId(TypeKey.name, chatId)

  def apply(
      chatId: String,
      startJoke: StartJoke,
      passivate: ActorRef[Command] => Unit,
      quietPeriod: FiniteDuration = QuietPeriod,
      idleTimeout: FiniteDuration = IdleTimeout
  ): Behavior[Command] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers(timers =>
        new Dad(chatId, startJoke, passivate, quietPeriod, idleTimeout, ctx, timers).behavior
      )
    }

private final class Dad(
    chatId: String,
    startJoke: Dad.StartJoke,
    passivate: ActorRef[Dad.Command] => Unit,
    quietPeriod: FiniteDuration,
    idleTimeout: FiniteDuration,
    ctx: ActorContext[Dad.Command],
    timers: TimerScheduler[Dad.Command]
):
  import Dad.*

  // The batch Dad is handing off, if any. Not saved: after a crash the journal says which messages are left.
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
        "Dad for {} has entered the chat on {} ({} jokes told, {} messages unread)",
        chatId,
        Node.name(ctx.system),
        state.jokes.size,
        state.unread.size
      )
      busy = None
      next(state)
    }
      // If the database is down, Dad restarts, replays the journal and tries again. Meanwhile asks time out.
      .onPersistFailure(SupervisorStrategy.restartWithBackoff(1.second, 10.seconds, 0.2))

  // Starting a timer with the same key cancels the previous one, so every message restarts the quiet period.
  private def waitForQuiet(): Unit = timers.startSingleTimer(Quiet, Quiet, quietPeriod)

  private def next(state: State): Unit =
    if state.unread.nonEmpty then waitForQuiet()
    else timers.startSingleTimer(Idle, Idle, idleTimeout)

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
          // Messages that arrive while Dad hands off a batch wait for the next one.
          if busy.isEmpty then waitForQuiet()
        }
        .thenReply(replyTo)(_ => Done)

    // Hand the batch to a workflow. Like Effect's `discard: true`, this completes once the workflow is saved.
    // If Dad crashes before he marks the batch handed off, he hands it off again after recovery. The first message
    // is the same, so it's the same execution, and the workflow just says it has it.
    case Quiet if busy.isEmpty && state.unread.nonEmpty =>
      attempts += 1
      val attempt = attempts
      busy = Some(attempt)
      val batch = state.unread
      val input = TellJoke.Input(chatId, batch.map(u => TellJoke.Message(u.messageId, u.message.from, u.message.text)))
      ctx.pipeToSelf(startJoke(input)) {
        case Success(_)     => HandedOff(attempt, batch.map(_.messageId))
        case Failure(cause) => HandOffFailed(attempt, String.valueOf(cause.getMessage))
      }
      Effect.none

    case HandedOff(attempt, messageIds) if busy.contains(attempt) =>
      Effect.persist(BatchHandedOff(messageIds)).thenRun { state =>
        busy = None
        next(state)
      }

    // The messages stay unread, so Dad tries again once the chat is quiet.
    case HandOffFailed(attempt, reason) if busy.contains(attempt) =>
      ctx.log.warn("Dad for {} couldn't start a joke: {}", chatId, reason)
      busy = None
      waitForQuiet()
      Effect.none

    case GetJokes(key, replyTo) =>
      Effect.reply(replyTo)(JokeBook.Jokes(state.told, state.jokes.get(key)))

    // The first joke written under a key wins.
    case RememberJoke(key, _, replyTo) if state.jokes.contains(key) =>
      Effect.reply(replyTo)(Remembered(state.jokes(key)))

    case RememberJoke(key, joke, replyTo) =>
      Effect.persist(JokeWritten(key, joke)).thenReply(replyTo)(_ => Remembered(joke))

    case Idle if busy.isEmpty && state.unread.isEmpty =>
      passivate(ctx.self)
      Effect.none

    case Stop =>
      Effect.stop()

    case _ =>
      Effect.none
