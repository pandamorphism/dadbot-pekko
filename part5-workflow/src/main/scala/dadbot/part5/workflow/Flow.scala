package dadbot.part5.workflow

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import spray.json.*

/** A workflow described as data: steps and how they connect. The engine interprets it, and `Mermaid` draws it.
  *
  * A step gets the previous step's result, so whatever a later step needs travels in the results. Every activity's
  * result is saved, as JSON, before the next step starts. Branch tests and the flow's shape are plain values, so
  * replaying a flow over its saved results always takes the same path: there is no determinism rule to follow.
  */
sealed trait Flow[A, B]:
  /** Runs `next` with this step's result. */
  def >>>[C](next: Flow[B, C]): Flow[A, C] = Flow.AndThen(this, next)

object Flow:
  /** Talks to the outside world. Runs at least once: a crash before its result is saved runs it again. */
  final case class Activity[A, B](name: String, run: (StepContext, A) => Future[B], format: JsonFormat[B])
      extends Flow[A, B]:
    private[workflow] def execute(context: StepContext, input: Any): Future[String] =
      run(context, input.asInstanceOf[A])
        .map(result => format.write(result).compactPrint)(using ExecutionContext.parasitic)
    private[workflow] def decode(json: String): B = format.read(json.parseJson)

  /** Waits, durably: the wake-up time is saved, so a crash doesn't restart the wait. Passes its input on. */
  final case class Sleep[A](name: String, duration: FiniteDuration) extends Flow[A, A]

  final case class AndThen[A, B, C](first: Flow[A, B], second: Flow[B, C]) extends Flow[A, C]

  /** Takes `yes` or `no`. The test only sees saved results, so the decision is the same on every replay. */
  final case class Branch[A, B](label: String, test: A => Boolean, yes: Flow[A, B], no: Flow[A, B]) extends Flow[A, B]

  /** Nothing left to do. */
  final case class Done[A]() extends Flow[A, Unit]

  def activity[A, B: JsonFormat](name: String)(run: (StepContext, A) => Future[B]): Flow[A, B] =
    Activity(name, run, summon[JsonFormat[B]])

  def sleep[A](name: String, duration: FiniteDuration): Flow[A, A] = Sleep(name, duration)

  def branch[A, B](label: String, test: A => Boolean)(yes: Flow[A, B], no: Flow[A, B]): Flow[A, B] =
    Branch(label, test, yes, no)

  def done[A]: Flow[A, Unit] = Done()

  /** Every step's name (activities and sleeps) and branch label, in the order they are drawn. */
  def names(flow: Flow[?, ?]): List[String] = flow match
    case Activity(name, _, _)      => List(name)
    case Sleep(name, _)            => List(name)
    case AndThen(first, second)    => names(first) ++ names(second)
    case Branch(label, _, yes, no) => label :: names(yes) ++ names(no)
    case Done()                    => Nil

/** What an activity knows about the run it's part of. */
final case class StepContext(executionId: String, step: String, attempt: Int):
  /** The same on every attempt and after a crash: for writes that must happen once per execution. */
  def idempotencyKey: String = s"$executionId/$step"

  /** Effect's activity key, `executionId/name/attempt`: a new one for each retry. */
  def attemptKey: String = s"$idempotencyKey/$attempt"
