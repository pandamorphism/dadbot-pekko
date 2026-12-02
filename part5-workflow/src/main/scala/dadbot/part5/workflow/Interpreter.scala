package dadbot.part5.workflow

import dadbot.part5.CborSerializable
import java.time.Instant
import scala.collection.mutable

/** Everything saved about one execution: its input, each finished step's result (JSON) by step name, when each sleep
  * wakes up, the sleeps that are over, and the step that made it fail.
  */
final case class Journal(
    input: Option[String],
    results: Map[String, String],
    sleeps: Map[String, Instant],
    woke: Set[String],
    failure: Option[StepFailure]
) extends CborSerializable:
  def started: Boolean = input.isDefined

object Journal:
  val empty: Journal = Journal(None, Map.empty, Map.empty, Set.empty, None)

final case class StepFailure(step: String, reason: String)

enum StepStatus:
  case Done, Current, Skipped, Failed

/** Where an execution is: the status of every step it has reached (others haven't started), and when it wakes up if
  * it's asleep.
  */
final case class Progress(steps: Map[String, StepStatus], wakesAt: Option[Instant], finished: Boolean):
  def apply(step: String): Option[StepStatus] = steps.get(step)

/** Finds what's next by walking the flow from the top over the saved results, every time. A saved result is decoded,
  * not run again. That's Effect's replay, over data instead of code.
  */
object Interpreter:
  enum Next:
    /** Run the activity with this input. */
    case Run(activity: Flow.Activity[?, ?], input: Any)

    /** Fall asleep: save the wake-up time first. */
    case Sleep(sleep: Flow.Sleep[?])

    /** Asleep until `until`. */
    case Asleep(sleep: Flow.Sleep[?], until: Instant)
    case Finished

  def next(flow: Flow[?, ?], input: Any, journal: Journal): Next =
    Walk(journal)(flow, input).left.getOrElse(Next.Finished)

  def progress(flow: Flow[?, ?], input: Any, journal: Journal): Progress =
    val walk = Walk(journal)
    val result = walk(flow, input)
    val wakesAt = result.left.toOption.collect { case Next.Asleep(_, until) => until }
    Progress(walk.statuses.toMap, wakesAt, finished = result.isRight)

  /** `Left(next)` when the walk stops at a step that isn't finished, `Right(result)` when the flow is. */
  private final class Walk(journal: Journal):
    val statuses: mutable.Map[String, StepStatus] = mutable.Map.empty

    def apply(flow: Flow[?, ?], in: Any): Either[Next, Any] = flow match
      case activity: Flow.Activity[?, ?] =>
        journal.results.get(activity.name) match
          case Some(json) =>
            statuses(activity.name) = StepStatus.Done
            Right(activity.decode(json))
          case None =>
            statuses(activity.name) =
              if journal.failure.exists(_.step == activity.name) then StepStatus.Failed else StepStatus.Current
            Left(Next.Run(activity, in))

      case sleep: Flow.Sleep[?] =>
        if journal.woke(sleep.name) then
          statuses(sleep.name) = StepStatus.Done
          Right(in)
        else
          statuses(sleep.name) = StepStatus.Current
          Left(journal.sleeps.get(sleep.name).fold(Next.Sleep(sleep))(Next.Asleep(sleep, _)))

      case Flow.AndThen(first, second) =>
        apply(first, in).flatMap(apply(second, _))

      case Flow.Branch(label, test, yes, no) =>
        statuses(label) = StepStatus.Done
        val (taken, other) = if test.asInstanceOf[Any => Boolean](in) then (yes, no) else (no, yes)
        Flow.names(other).foreach(statuses(_) = StepStatus.Skipped)
        apply(taken, in)

      case Flow.Done() =>
        Right(())
