package dadbot.part5.workflow

import scala.collection.mutable

/** Draws a flow as a Mermaid flowchart, before it ever runs. With an execution's `Progress`, the same drawing shows
  * where that execution is: done steps, the current one (and when a sleep wakes up), and the branch not taken.
  */
object Mermaid:
  def render(flow: Flow[?, ?]): String = Drawing(None).render(flow)

  def render(flow: Flow[?, ?], progress: Progress): String = Drawing(Some(progress)).render(flow)

  private val Start = "start"
  private val End = "finish"

  private final class Drawing(progress: Option[Progress]):
    private val nodes = mutable.ListBuffer.empty[String]
    private val edges = mutable.ListBuffer.empty[String]
    private val ids = mutable.LinkedHashMap.empty[String, String] // step name -> node id
    private var branches = 0

    def render(flow: Flow[?, ?]): String =
      nodes += s"$Start([Start])"
      val exits = draw(flow, List(Start -> None))
      nodes += s"$End([End])"
      connect(exits, End)
      (List("flowchart TD") ++ (nodes ++ edges).map("  " + _) ++ classes).mkString("\n")

    /** Draws `flow` after `entries` (node id and edge label), and returns the edges that leave it. */
    private def draw(flow: Flow[?, ?], entries: List[(String, Option[String])]): List[(String, Option[String])] =
      flow match
        case Flow.Activity(name, _, _) =>
          step(name, s"""["$name"]""", entries)
        case Flow.Sleep(name, duration) =>
          val wakes = progress.flatMap(p => p.wakesAt.filter(_ => p(name).contains(StepStatus.Current)))
          step(name, s"""(["$name<br/>sleep $duration${wakes.fold("")(at => s"<br/>wakes $at")}"])""", entries)
        case Flow.AndThen(first, second) =>
          draw(second, draw(first, entries))
        case Flow.Branch(label, _, yes, no) =>
          branches += 1
          val id = node(label, s"branch$branches")
          nodes += s"""$id{"$label"}"""
          connect(entries, id)
          draw(yes, List(id -> Some("yes"))) ++ draw(no, List(id -> Some("no")))
        case Flow.Done() =>
          entries

    private def step(name: String, shape: String, entries: List[(String, Option[String])]) =
      val id = node(name, name.replaceAll("[^A-Za-z0-9_]", "_"))
      nodes += id + shape
      connect(entries, id)
      List(id -> None)

    private def node(name: String, id: String): String =
      ids(name) = id
      id

    private def connect(entries: List[(String, Option[String])], to: String): Unit =
      entries.foreach { (from, label) => edges += label.fold(s"$from --> $to")(l => s"$from -->|$l| $to") }

    private def classes: List[String] = progress.toList.flatMap { p =>
      val byStatus = ids.toList.flatMap((name, id) => p(name).map(_ -> id)).groupMap(_._1)(_._2)
      val done = List(Start) ++ byStatus.getOrElse(StepStatus.Done, Nil) ++ (if p.finished then List(End) else Nil)
      val marked = List(
        "done" -> done,
        "current" -> byStatus.getOrElse(StepStatus.Current, Nil),
        "failed" -> byStatus.getOrElse(StepStatus.Failed, Nil),
        "skipped" -> byStatus.getOrElse(StepStatus.Skipped, Nil)
      ).filter(_._2.nonEmpty)
      List(
        "  classDef done fill:#d1f2d8,stroke:#2e7d32",
        "  classDef current fill:#fff3c4,stroke:#f9a825,stroke-width:3px",
        "  classDef failed fill:#fdd8d8,stroke:#c62828",
        "  classDef skipped fill:#eeeeee,stroke:#bdbdbd,color:#9e9e9e"
      ) ++ marked.map((style, ids) => s"  class ${ids.mkString(",")} $style")
    }
