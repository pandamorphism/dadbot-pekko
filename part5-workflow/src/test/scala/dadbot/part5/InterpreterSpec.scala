package dadbot.part5

import dadbot.part5.workflow.*
import dadbot.part5.workflow.Flow.{activity, branch, done, sleep}
import dadbot.part5.workflow.Interpreter.Next
import java.nio.file.{Files, Paths}
import java.time.Instant
import org.scalatest.wordspec.AnyWordSpec
import scala.concurrent.Future
import scala.concurrent.duration.*
import spray.json.DefaultJsonProtocol.*

/** The interpreter and the diagrams are plain functions of the flow and the journal: no actors needed. */
class InterpreterSpec extends AnyWordSpec:
  private val tellJoke = TellJoke(MemoryJokeBook(), TestPuns(), TestSlack())
  private val flow = tellJoke.flow
  private val input = TellJoke.Input("#engineering", Vector(TellJoke.Message("1.000001", "Sebastian", "Flaky?")))

  private val joke = """{"chat":"#engineering","text":"A joke"}"""
  private val posted = """{"chat":"#engineering","joke":"A joke","ts":"ts-1"}"""
  private def laughs(count: Int) = s"""{"chat":"#engineering","joke":"A joke","ts":"ts-1","count":$count}"""
  private val wake = Instant.parse("2026-12-02T10:00:00Z")

  private def journal(results: (String, String)*) = Journal.empty.copy(input = Some(""), results = results.toMap)
  private def next(j: Journal) = Interpreter.next(flow, input, j)
  private def stepName(n: Next) = n match
    case Next.Run(activity, _) => activity.name
    case other                 => other.toString

  "The interpreter" should {
    "start with the first activity, given the workflow's input" in {
      next(journal()) match
        case Next.Run(activity, in) => assert(activity.name == "WriteJoke" && in == input)
        case other                  => fail(other.toString)
    }

    "skip saved results and hand them to the next step" in {
      next(journal("WriteJoke" -> joke)) match
        case Next.Run(activity, in) =>
          assert(activity.name == "PostJoke" && in == TellJoke.Joke("#engineering", "A joke"))
        case other => fail(other.toString)
    }

    "fall asleep, stay asleep until the wake-up time saved, and go on once woken" in {
      val beforeSleep = journal("WriteJoke" -> joke, "PostJoke" -> posted)
      assert(next(beforeSleep).isInstanceOf[Next.Sleep])
      val asleep = beforeSleep.copy(sleeps = Map("WaitForLaughs" -> wake))
      assert(next(asleep) match {
        case Next.Asleep(s, until) => s.name == "WaitForLaughs" && until == wake; case _ => false
      })
      assert(stepName(next(asleep.copy(woke = Set("WaitForLaughs")))) == "CountLaughs")
    }

    "take the branch the saved result says, every time" in {
      val counted = (count: Int) =>
        journal("WriteJoke" -> joke, "PostJoke" -> posted, "CountLaughs" -> laughs(count))
          .copy(sleeps = Map("WaitForLaughs" -> wake), woke = Set("WaitForLaughs"))
      assert(stepName(next(counted(0))) == "ExplainJoke")
      assert(next(counted(2)) == Next.Finished)
      assert(next(counted(0).copy(results = counted(0).results + ("ExplainJoke" -> "1"))) == Next.Finished)
    }

    "refuse two steps with the same name, since one would read the other's result" in {
      val step = activity[Int, Int]("Twice")((_, n) => Future.successful(n))
      val error = intercept[IllegalArgumentException](Workflow[Int]("Bad", _.toString, step >>> step >>> done))
      assert(error.getMessage.contains("Twice"))
    }
  }

  "Progress" should {
    "mark done, current and skipped steps" in {
      val counted = journal("WriteJoke" -> joke, "PostJoke" -> posted, "CountLaughs" -> laughs(3))
        .copy(sleeps = Map("WaitForLaughs" -> wake), woke = Set("WaitForLaughs"))
      val progress = Interpreter.progress(flow, input, counted)
      assert(progress.finished)
      assert(progress("ExplainJoke").contains(StepStatus.Skipped))
      assert(progress("Nobody laughed?").contains(StepStatus.Done))

      val asleep =
        Interpreter.progress(flow, input, counted.copy(woke = Set.empty, results = counted.results - "CountLaughs"))
      assert(asleep("WaitForLaughs").contains(StepStatus.Current))
      assert(asleep.wakesAt.contains(wake))
      assert(asleep("CountLaughs").isEmpty, "steps after the current one haven't started")
    }

    "mark the step that failed" in {
      val failed = journal("WriteJoke" -> joke).copy(failure = Some(StepFailure("PostJoke", "chat is down")))
      assert(Interpreter.progress(flow, input, failed)("PostJoke").contains(StepStatus.Failed))
    }
  }

  "Mermaid" should {
    "draw TellJoke from its definition" in {
      // The README shows this diagram.
      assert(
        Mermaid.render(TellJoke(MemoryJokeBook(), TestPuns(), TestSlack()).flow) ==
          """flowchart TD
          |  start([Start])
          |  WriteJoke["WriteJoke"]
          |  PostJoke["PostJoke"]
          |  WaitForLaughs(["WaitForLaughs<br/>sleep 1 hour"])
          |  CountLaughs["CountLaughs"]
          |  branch1{"Nobody laughed?"}
          |  ExplainJoke["ExplainJoke"]
          |  finish([End])
          |  start --> WriteJoke
          |  WriteJoke --> PostJoke
          |  PostJoke --> WaitForLaughs
          |  WaitForLaughs --> CountLaughs
          |  CountLaughs --> branch1
          |  branch1 -->|yes| ExplainJoke
          |  ExplainJoke --> finish
          |  branch1 -->|no| finish""".stripMargin
      )
    }

    "match the diagram in the README, so the documentation can't drift" in {
      // Tests fork in the module's directory; the README is one level up.
      val readme = Seq(Paths.get("README.md"), Paths.get("..", "README.md"))
        .map(_.toAbsolutePath.normalize)
        .find(path => Files.exists(path) && Files.readString(path).contains("### Part 5: workflow"))
        .getOrElse(fail("README.md not found"))
      val text = Files.readString(readme).replace("\r\n", "\n")
      val drawing = Mermaid.render(TellJoke(MemoryJokeBook(), TestPuns(), TestSlack()).flow)
      assert(text.contains(s"```mermaid\n$drawing\n```"), s"update the part 5 diagram in $readme")
    }

    "draw an execution asleep in WaitForLaughs" in {
      val asleep = journal("WriteJoke" -> joke, "PostJoke" -> posted).copy(sleeps = Map("WaitForLaughs" -> wake))
      val drawing = Mermaid.render(flow, Interpreter.progress(flow, input, asleep))
      assert(drawing.contains("""WaitForLaughs(["WaitForLaughs<br/>sleep 1 hour<br/>wakes 2026-12-02T10:00:00Z"])"""))
      assert(drawing.contains("  class start,WriteJoke,PostJoke done"))
      assert(drawing.contains("  class WaitForLaughs current"))
    }

    "draw a sleep with an unnamed step and a branch with nothing on one side" in {
      val tiny = sleep[Int]("Nap time", 5.seconds) >>> branch[Int, Unit]("Big?", _ > 1)(yes = done, no = done)
      val drawing = Mermaid.render(tiny)
      assert(drawing.contains("""Nap_time(["Nap time<br/>sleep 5 seconds"])"""))
      assert(drawing.contains("branch1 -->|yes| finish") && drawing.contains("branch1 -->|no| finish"))
    }
  }
