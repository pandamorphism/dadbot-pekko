package dadbot.part5.workflow

import org.apache.pekko.cluster.sharding.typed.scaladsl.EntityTypeKey
import scala.concurrent.duration.*
import spray.json.*

/** A named flow and how to tell its executions apart. Calling it again with the same idempotency key refers to the same
  * execution, as in Effect.
  */
final class Workflow[I](
    val name: String,
    val idempotencyKey: I => String,
    val flow: Flow[I, Unit],
    val retries: Retries = Retries.default
)(using val inputFormat: JsonFormat[I]):
  locally {
    val names = Flow.names(flow)
    val repeated = names.diff(names.distinct).distinct
    // Results are saved under the step's name, so two steps with one name would read each other's results.
    require(repeated.isEmpty, s"Workflow $name has steps with the same name: ${repeated.mkString(", ")}")
    names.foreach(n => require(n.trim.nonEmpty, s"Workflow $name has a step without a name"))
  }

  /** One sharded entity per execution. */
  val typeKey: EntityTypeKey[WorkflowEntity.Command] = EntityTypeKey[WorkflowEntity.Command](s"Workflow-$name")

  def executionId(key: String): String = s"$name/$key"

  private[workflow] def encode(input: I): String = inputFormat.write(input).compactPrint
  private[workflow] def decode(json: String): I = inputFormat.read(json.parseJson)

/** An activity that fails is tried again after a backoff, `maxAttempts` times in all, then the workflow fails. */
final case class Retries(maxAttempts: Int, minBackoff: FiniteDuration, maxBackoff: FiniteDuration):
  def backoff(attempt: Int): FiniteDuration =
    (minBackoff * math.pow(2, (attempt - 1).toDouble).toLong).min(maxBackoff)

object Retries:
  /** Waits 1, 2, 4 … 32 s, then a minute each time: about 4 minutes in all, enough to ride out a node crash and a shard
    * moving.
    */
  val default: Retries = Retries(maxAttempts = 10, minBackoff = 1.second, maxBackoff = 1.minute)
