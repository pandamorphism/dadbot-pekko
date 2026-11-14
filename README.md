# DadBot on Pekko

Effect's [Cluster series](https://effect.website/blog/module-of-the-week/cluster-actors) builds **DadBot**. Each chat gets its own `Dad` entity. Dad waits for the chat to go quiet, then tells one pun about what was said, and he never tells the same joke twice in a chat.

This repository builds the same app on [Apache Pekko](https://pekko.apache.org/) (Scala 3, Cluster Sharding), one part at a time. It is the companion code for a blog series about the architectural trade-offs of building event-driven systems with cluster sharding, comparing Effect and Pekko.

## Parts

| Part | Effect post | Pekko module | Status |
|------|-------------|--------------|--------|
| 1. Actors | [Cluster, Part 1](https://effect.website/blog/module-of-the-week/cluster-actors) | `part1-actors` | code done, post published |
| 2. Messaging | [Cluster, Part 2](https://effect.website/blog/module-of-the-week/cluster-messaging) | `part2-messaging` | code done, post published |
| 3. Delivery | [Cluster, Part 3](https://effect.website/blog/module-of-the-week/cluster-delivery) | `part3-delivery` | code done, [post published](https://kenchiku.dev/blog/pekko-cluster-3-delivery/) |
| 4. Idempotency | [Cluster, Part 4](https://effect.website/blog/module-of-the-week/cluster-idempotency) | `part4-idempotency` | code done, [post published](https://kenchiku.dev/blog/pekko-cluster-4-idempotency/) |
| 5. Workflow | [Cluster, Part 5](https://effect.website/blog/module-of-the-week/cluster-workflow) | `part5-workflow` | planned |
| 6. workflows4s | Pekko only, no Effect post | `part6-workflows4s` | planned |

Part 5 builds a small workflow engine on plain Pekko (Cluster Sharding and event sourcing), and runs Dad's `TellJoke` workflow on it. Part 6 has no Effect counterpart. It runs the same `TellJoke` on [workflows4s](https://github.com/business4s/workflows4s), to compare our own engine with a library.

The Effect source for each part is in [Effect-TS/office-hours](https://github.com/Effect-TS/office-hours/tree/main/packages/module-of-the-week/src).

## Running

You need JDK 17+ and [sbt](https://www.scala-sbt.org/). Each part has a `Program` that plays the conversation from Effect's `Program.ts`:

```bash
sbt test                  # all parts
sbt part1-actors/run      # naive handler repeats a joke; sharded Dads don't
sbt part2-messaging/run   # three nodes in one JVM: batching, placement, a node leaving
sbt part3-delivery/run    # needs Postgres (below): a node crashes, and its Dad still answers
sbt part4-idempotency/run # needs Postgres: copies of a message are saved once; a crash mid-post doesn't change the joke
```

### Part 2 on three real nodes

Each node is its own JVM with a webhook (`808n`), Pekko Management (`855n`) and cluster remoting (`2552n`). sbt allows one instance per project, so `scripts/node.sh` runs the nodes as plain JVMs. Close any other sbt in this project first, because the script calls sbt to export the classpath. Start node 0 first, in three terminals:

```bash
scripts/node.sh 2 0
scripts/node.sh 2 1
scripts/node.sh 2 2
```

Pekko's own logs are at WARN, so each node prints one line when it's ready: `node-1 is Up: webhook on :8081, management on :8551`. Before that, node 0 logs a couple of `Connection refused` warnings for `127.0.0.1:25521`. That's expected: node 1 is also a seed node, so node 0 first checks whether node 1 already runs a cluster. When nobody answers within `seed-node-timeout` (5 s), node 0 forms the cluster itself. Keeping two seeds lets a restarted node 0 rejoin the running cluster instead of forming a second one.

Then post to any node, and see where the Dads live:

```bash
curl -X POST localhost:8082/chats/%23engineering/messages -H 'Content-Type: application/json' \
  -d '{"from":"Sebastian","text":"Why is this test flaky?"}'
curl localhost:8550/cluster/members
curl localhost:8550/cluster/shards/Dad   # this node's shards: #engineering is shard 320, #random 878
```

Ctrl+C on a node makes it leave gracefully, and its shards are handed off. To crash a node, kill its JVM (`taskkill /F /PID <pid>` on Windows, `kill -9` elsewhere). The others mark it unreachable after a few seconds, and the split brain resolver downs it 20 s later. Messages to its shards are lost until then. Crash a node while all three are Up. With only two left, the split brain resolver has no majority (`keep-majority`): the side with the lowest address survives, so killing that node makes the other one down itself.

### Part 3: Postgres and a crash

Part 3's Dad is event sourced. He saves every message to a journal in Postgres before the webhook answers 202, and saves each joke after posting it. Remember-entities restarts him on another node when his node crashes, and the journal gives him back his unread messages and the jokes he has told. Start Postgres first (Docker), which creates the tables from `postgres/schema.sql` the first time:

```bash
docker compose up -d
sbt part3-delivery/run    # three nodes in one JVM; the node hosting #engineering crashes with a message unread
sbt part3-delivery/test   # Dad and webhook tests need no Docker; ClusterSpec is canceled without Postgres
```

`part3-delivery/run` and `ClusterSpec` clear the journal before they start, and `docker compose down -v` deletes it. Real nodes keep it: `scripts/node.sh 3 0`, `3 1`, `3 2` work like part 2's. Kill the JVM hosting `#engineering` right after a post, and about 45 s later a surviving node tells the joke without anyone posting again. That's a few seconds to mark the node unreachable, 20 s for the split brain resolver to down it, and another `down-removal-margin` (which the split brain resolver also sets to `stable-after`, 20 s) before its shards move. Until then the webhook answers 503 for those chats.

`GET localhost:855n/ready` is 200 only when the node is an Up cluster member and Postgres answers (`DatabaseCheck`). `GET /alive` is 200 as long as the node runs. Stop Postgres (`docker compose stop`) to watch `/ready` fail and the webhook answer 503. A 503 doesn't always mean the message is lost: sharding buffers it, and it can still be saved once Postgres is back, so a chat that retries saves it twice. Part 4 deals with that.

### Part 4: idempotency

Every message now carries the chat's own ID for it (`messageId`, Slack's `ts`), which is the same each time the chat sends it. Dad saves a message once and answers 202 to every copy. He also writes each joke down in the journal before posting it, and marks it posted after. If his node crashes in between, the Dad that takes over posts the joke he wrote down instead of thinking of a new one. A crash after the chat got the joke but before it's marked posted still repeats it, because the chat can't tell Dad it already has it. The schema is the same as part 3's.

```bash
docker compose up -d
sbt part4-idempotency/run    # Effect's script: Sebastian's message is sent 3 times and saved once; then the node
                             # hosting #engineering crashes while Dad posts, and a survivor posts the same joke
sbt part4-idempotency/test   # ClusterSpec is canceled without Postgres
```

Real nodes: `scripts/node.sh 4 0`, `4 1`, `4 2`. Send the same message twice, through different nodes. Both answer 202, and Dad tells one joke:

```bash
curl -X POST localhost:8081/chats/%23engineering/messages -H 'Content-Type: application/json' \
  -d '{"messageId":"1700000000.000001","from":"Sebastian","text":"Why is this test flaky?"}'
curl -X POST localhost:8082/chats/%23engineering/messages -H 'Content-Type: application/json' \
  -d '{"messageId":"1700000000.000001","from":"Sebastian","text":"Why is this test flaky?"}'
```

`common` holds what every part shares: `PunGenerator` (the same jokes as Effect's), `Chat` and the scripted conversation.

## Vendored sources

`repos/` holds upstream repositories as shallow git submodules pinned to release tags. This repo stores only the pointers, not the code:

| Path | Upstream | Ref |
|------|----------|-----|
| `repos/pekko` | [apache/pekko](https://github.com/apache/pekko) | `v1.7.1` |
| `repos/effect` | [Effect-TS/effect](https://github.com/Effect-TS/effect) | `effect@4.0.0` |

They are only read-only reference material for coding agents. The idea comes from [The One Weird Git Trick That Makes Coding Agents More Effect-ive](https://effect.website/blog/the-one-weird-git-trick-that-makes-coding-agents-more-effect-ive), which uses `git subtree`. Submodules are used here instead so that a public repo doesn't republish other projects' code. The application code depends on the published artifacts, not on these files. You only need them if you work on this repo with a coding agent:

```bash
scripts/vendor.sh init                 # fetch pinned sources (shallow)
scripts/vendor.sh pin pekko v1.7.2     # move a pin, then commit
scripts/vendor.sh add pekko-management https://github.com/apache/pekko-management.git v1.2.1
```

## License

[Apache-2.0](LICENSE). The repositories referenced as submodules are under their own licenses.
