package dadbot.part5.workflow

import dadbot.part5.CborSerializable
import java.time.{Duration as JDuration, Instant}
import org.apache.pekko.Done
import org.apache.pekko.actor.NoSerializationVerificationNeeded
import org.apache.pekko.actor.typed.{ActorRef, ActorSystem, Behavior, SupervisorStrategy}
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import org.apache.pekko.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity}
import org.apache.pekko.persistence.typed.{PersistenceId, RecoveryCompleted}
import org.apache.pekko.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import org.apache.pekko.util.Timeout
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** One execution of a workflow: a sharded, event-sourced entity whose ID is the execution's idempotency key.
  *
  *   - `Start` saves the input and answers. The caller doesn't wait for the workflow to finish (Effect's
  *     `discard: true`). A second `Start` with the same key only gets the answer.
  *   - Each activity's result is saved before the next step starts. After a crash the entity walks the flow over what
  *     it saved and goes on from there: an activity that hadn't saved its result runs again (at least once).
  *   - A sleep saves when it wakes up, then sets a timer. Recovery sets the timer again for the time that's left.
  *   - Remember-entities restarts executions after a crash, so nothing has to poke them. A finished execution
  *     passivates, which makes the shard forget it.
  */
object WorkflowEntity:
  sealed trait Command

  /** Answers `Done` once the execution is saved, or right away if it already exists. */
  final case class Start(input: String, replyTo: ActorRef[Done]) extends Command with CborSerializable

  /** Answers with everything the execution saved, which `Progress` and `Mermaid` turn into a picture. */
  final case class GetJournal(replyTo: ActorRef[Journal]) extends Command with CborSerializable

  // The entity sends these to itself. `attempt` tells a stale answer from the one it is waiting for.
  private case object Continue extends Command with NoSerializationVerificationNeeded
  private final case class StepSucceeded(step: String, attempt: Int, result: String)
      extends Command
      with NoSerializationVerificationNeeded
  private final case class StepFailed(step: String, attempt: Int, reason: String)
      extends Command
      with NoSerializationVerificationNeeded
  private final case class Wake(step: String) extends Command with NoSerializationVerificationNeeded
  private case object Stop extends Command with NoSerializationVerificationNeeded

  sealed trait Event extends CborSerializable
  final case class Started(input: String) extends Event
  final case class StepCompleted(step: String, result: String) extends Event
  final case class SleepStarted(step: String, until: Instant) extends Event
  final case class SleepEnded(step: String) extends Event
  final case class WorkflowFailed(step: String, reason: String) extends Event

  def applyEvent(journal: Journal, event: Event): Journal = event match
    case Started(input)              => journal.copy(input = Some(input))
    case StepCompleted(step, result) => journal.copy(results = journal.results + (step -> result))
    case SleepStarted(step, until)   => journal.copy(sleeps = journal.sleeps + (step -> until))
    case SleepEnded(step)            => journal.copy(woke = journal.woke + step)
    case WorkflowFailed(step, why)   => journal.copy(failure = Some(StepFailure(step, why)))

  def persistenceId(workflow: Workflow[?], key: String): PersistenceId = PersistenceId(workflow.typeKey.name, key)

  /** Starts the workflow's shard region on this node, and returns a client for it. */
  def init[I](system: ActorSystem[?], workflow: Workflow[I]): Executions[I] =
    ClusterSharding(system).init(
      Entity(workflow.typeKey) { ctx =>
        // With remember-entities, an execution that stops itself is started again. Passivating through the shard is
        // what makes the shard forget it.
        WorkflowEntity(workflow, ctx.entityId, self => ctx.shard ! ClusterSharding.Passivate(self))
      }.withStopMessage(Stop)
    )
    Executions(system, workflow)

  def apply[I](workflow: Workflow[I], key: String, passivate: ActorRef[Command] => Unit): Behavior[Command] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers(timers => new WorkflowEntity(workflow, key, passivate, ctx, timers).behavior)
    }

/** Starts executions of `workflow` and reads their progress, from any node. */
final class Executions[I](system: ActorSystem[?], val workflow: Workflow[I]):

  /** Completes once the execution is saved, like Effect's `execute(payload, { discard: true })`. */
  def start(input: I)(using Timeout): Future[Done] =
    ClusterSharding(system)
      .entityRefFor(workflow.typeKey, workflow.idempotencyKey(input))
      .ask[Done](WorkflowEntity.Start(workflow.encode(input), _))

  def journal(key: String)(using Timeout): Future[Journal] =
    ClusterSharding(system).entityRefFor(workflow.typeKey, key).ask[Journal](WorkflowEntity.GetJournal(_))

  /** `None` if no execution was started with this key. */
  def progress(key: String)(using Timeout): Future[Option[Progress]] =
    journal(key).map(j => j.input.map(input => Interpreter.progress(workflow.flow, workflow.decode(input), j)))(using
      system.executionContext
    )

  /** The workflow's diagram with this execution's progress on it. */
  def diagram(key: String)(using Timeout): Future[Option[String]] =
    progress(key).map(_.map(Mermaid.render(workflow.flow, _)))(using system.executionContext)

private final class WorkflowEntity[I](
    workflow: Workflow[I],
    key: String,
    passivate: ActorRef[WorkflowEntity.Command] => Unit,
    ctx: ActorContext[WorkflowEntity.Command],
    timers: TimerScheduler[WorkflowEntity.Command]
):
  import WorkflowEntity.*
  import Interpreter.Next

  private val executionId = workflow.executionId(key)
  // The activity running now, and how many times it has been tried since this entity started. Not saved: after a
  // crash, the walk over the journal says what's left to do.
  private var running: Option[(String, Int)] = None
  private var attempts = Map.empty[String, Int]

  def behavior: EventSourcedBehavior[Command, Event, Journal] =
    EventSourcedBehavior[Command, Event, Journal](persistenceId(workflow, key), Journal.empty, onCommand, applyEvent)
      .receiveSignal { case (journal, RecoveryCompleted) =>
        if journal.started then
          ctx.log.info("{} recovered on {} ({} steps done)", executionId, nodeName, journal.results.size)
          ctx.self ! Continue
      }
      .onPersistFailure(SupervisorStrategy.restartWithBackoff(1.second, 10.seconds, 0.2))

  private def nodeName = ctx.system.settings.config.getString("dadbot.node")

  private def onCommand(journal: Journal, command: Command): Effect[Event, Journal] = command match
    case Start(input, replyTo) if !journal.started =>
      Effect.persist[Event, Journal](Started(input)).thenRun(_ => ctx.self ! Continue).thenReply(replyTo)(_ => Done)
    case Start(input, replyTo) =>
      if !journal.input.contains(input) then
        ctx.log.debug("{} already runs with another input. The new one is ignored", executionId)
      // An execution passivates when it's finished, and a `Start` wakes it: look again so it passivates again.
      ctx.self ! Continue
      Effect.reply(replyTo)(Done)

    case GetJournal(replyTo) =>
      // Asking about an execution that doesn't exist starts an empty entity. Don't keep it around.
      if !journal.started then passivate(ctx.self)
      Effect.reply(replyTo)(journal)

    case Continue if journal.started && journal.failure.isEmpty =>
      Interpreter.next(workflow.flow, workflow.decode(journal.input.get), journal) match
        case Next.Run(activity, _) if running.exists(_._1 == activity.name) =>
          Effect.none // already running
        case Next.Run(activity, input) =>
          run(activity, input)
          Effect.none
        case Next.Sleep(sleep) =>
          val until = Instant.now().plusMillis(sleep.duration.toMillis)
          ctx.log.info("{} sleeps in {} until {}", executionId, sleep.name, until)
          Effect.persist(SleepStarted(sleep.name, until)).thenRun(_ => ctx.self ! Continue)
        case Next.Asleep(sleep, until) =>
          val left = JDuration.between(Instant.now(), until).toMillis.max(0L).millis
          timers.startSingleTimer(sleep.name, Wake(sleep.name), left)
          Effect.none
        case Next.Finished =>
          ctx.log.info("{} is finished", executionId)
          passivate(ctx.self)
          Effect.none
    case Continue =>
      if journal.failure.isDefined then passivate(ctx.self)
      Effect.none

    case StepSucceeded(step, attempt, result) if running.contains(step -> attempt) =>
      Effect.persist(StepCompleted(step, result)).thenRun { _ =>
        running = None
        ctx.self ! Continue
      }

    case StepFailed(step, attempt, reason) if running.contains(step -> attempt) =>
      running = None
      if attempt < workflow.retries.maxAttempts then
        val backoff = workflow.retries.backoff(attempt)
        ctx.log.warn("{}: {} failed (attempt {}), trying again in {}: {}", executionId, step, attempt, backoff, reason)
        timers.startSingleTimer(step, Continue, backoff)
        Effect.none
      else
        ctx.log.error("{}: {} failed {} times, the workflow fails: {}", executionId, step, attempt, reason)
        Effect.persist(WorkflowFailed(step, reason)).thenRun(_ => passivate(ctx.self))

    case Wake(step) if !journal.woke(step) =>
      Effect.persist(SleepEnded(step)).thenRun(_ => ctx.self ! Continue)

    case Stop =>
      Effect.stop()

    case _ =>
      Effect.none

  private def run(activity: Flow.Activity[?, ?], input: Any): Unit =
    val attempt = attempts.getOrElse(activity.name, 0) + 1
    attempts += activity.name -> attempt
    running = Some(activity.name -> attempt)
    val context = StepContext(executionId, activity.name, attempt)
    // An activity that throws instead of failing its Future fails like one that does.
    val result =
      try activity.execute(context, input)
      catch case e: Exception => Future.failed(e)
    ctx.pipeToSelf(result) {
      case Success(json)  => StepSucceeded(activity.name, attempt, json)
      case Failure(cause) => StepFailed(activity.name, attempt, String.valueOf(cause.getMessage))
    }
