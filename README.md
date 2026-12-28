# rabbitmq

A [RabbitMQ](https://www.rabbitmq.com) client for [BinX](https://github.com/binx-lang/compiler), written in BinX. It speaks AMQP 0-9-1, RabbitMQ's own protocol.

```sh
binx add github.com/binx-packages/rabbitmq
```

```
import rabbitmq

fn main() -> ! {
  let conn = rabbitmq.connect("amqp://guest:guest@localhost/?recover=true")?
  let ch = conn.channel()?
  let _ = ch.declare_queue("emails", rabbitmq.queue().quorum())?

  // A producer publishes, and waits for RabbitMQ to say it has the message...
  ch.publish_confirmed("", "emails", rabbitmq.message("\{\"to\": \"ana@example.com\"}").persistent())?

  // ...and a worker takes messages as they come.
  let emails = ch.consume("emails", rabbitmq.consuming().prefetch(10))?
  match emails.next_within(5_000)? {
    some(d) -> {
      print(d.text())
      d.ack()?
    }
    none -> print("nothing in 5 seconds")
  }

  conn.close()
}
```

What it does, in short:

- **All of AMQP 0-9-1 as RabbitMQ speaks it**: exchanges (direct, fanout, topic, headers, exchange-to-exchange bindings), queues (classic, quorum, streams), consumers, `get`, acknowledgements, publisher confirms, transactions, mandatory messages sent back, flow control, `update-secret`.
- **Recovery**: with `recover=true`, a lost connection opens again by itself, and its channels, exchanges, queues, bindings and consumers are set up as they were.
- **One connection for many processes**: each channel and consumer can live in its own process. A consumer that stops reading ends only itself.
- **TLS**, with certificates always checked, and logins by password (PLAIN, AMQPLAIN) or client certificate (EXTERNAL).
- **Time limits** on every operation, **heartbeats**, **tracing** for OpenTelemetry, and **failures with a kind** (`NotFound`, `Conflict`, `Forbidden`...).
- Tested against **RabbitMQ 4.3 and 4.4**, with every line of the package run by the tests.

An example that uses most of it: [examples/orders.bx](examples/orders.bx).

## Contents

- [Connecting](#connecting)
- [Channels](#channels)
- [Exchanges and queues](#exchanges-and-queues)
- [Publishing](#publishing)
- [Consuming](#consuming)
- [Confirms and transactions](#confirms-and-transactions)
- [Events](#events)
- [Recovery](#recovery)
- [Time limits](#time-limits)
- [Failures](#failures)
- [Tracing](#tracing)
- [Compared with Go and Rust](#compared-with-go-and-rust)
- [Server versions](#server-versions)
- [Tests](#tests)
- [License](#license)

## Connecting

```
let conn = rabbitmq.connect("amqp://ana:s3cret@rabbit.montreal.example/shop?heartbeat=30")?
let secure = rabbitmq.connect("amqps://ana:s3cret@rabbit.montreal.example/?cacertfile=ca.pem")?
```

`amqp://` uses port 5672 and `amqps://` (TLS) 5671 unless the address says otherwise. The user and password are `guest` and `guest` when left out. The virtual host is what follows the first `/`, URL-decoded. Nothing there means `/`, so `amqp://host`, `amqp://host/` and `amqp://host/%2F` all use `/`, as in Go's amqp091-go and Python's pika.

| Setting | Means | Default |
|---|---|---|
| `heartbeat` | Seconds between heartbeats; 0 turns them off | 60 |
| `connection_timeout` | Milliseconds to connect and log in | 30000 |
| `channel_max` | The most channels (the server may lower it) | 2047 |
| `frame_max` | The largest frame, in bytes (the server may lower it; RabbitMQ 4 refuses less than 8192) | 131072 |
| `auth_mechanism` | `plain`, `amqplain`, or `external` (a TLS client certificate) | `plain` |
| `certfile`, `keyfile` | A client certificate and its key (TLS) | |
| `cacertfile` | The certificate authorities to trust (TLS) | the system's |
| `server_name_indication` | The name to check the server's certificate against | the host |
| `connection_name` | Shown in RabbitMQ's management UI | |
| `recover` | `true`: open the connection again by itself when it's lost ([Recovery](#recovery)) | `false` |
| `recover_delay` | Milliseconds before the first try to reconnect, doubling at each try | 1000 |
| `recover_max_delay` | The longest wait between tries | 30000 |
| `recover_attempts` | Tries before giving up; 0 never gives up | 0 |

A setting this package doesn't know is refused (`Invalid`), so a typo never goes unnoticed.

| Function | Does |
|---|---|
| `conn.channel()` | A new channel. |
| `conn.events()` | The connection's [events](#events): blocked, unblocked, recovering, closed. |
| `conn.with_timeout(ms)` | A copy whose operations wait at most `ms` for an answer ([Time limits](#time-limits)). |
| `conn.server_version()` | The server's version (`"4.4.2"`). |
| `conn.server` | What the server says about itself: product, version, capabilities. |
| `conn.update_secret(secret, reason)` | A new password or token for this connection (OAuth 2 tokens that expire). |
| `conn.is_closed()` | Whether it has ended. |
| `conn.close()` | Closes it; its channels and consumers end. Closing twice does nothing. |

## Channels

A channel is a line of work on a connection: its own consumers, prefetch, confirms and transactions. Channels are cheap. Use one per process that publishes or consumes, and close it when done. A failure the server reports on a channel (a queue not found, say) closes that channel, and the others carry on.

`ch.no_wait()` gives a copy of the channel whose declares, binds, deletes and purges are sent without waiting for the server's answer, like Go's `noWait`. Setting up thousands of queues then takes one trip instead of thousands. The server still checks each one: a refusal closes the channel, and its next call fails with why.

## Exchanges and queues

```
ch.declare_exchange("orders", rabbitmq.exchange(rabbitmq.Topic).durable())?
let _ = ch.declare_queue("montreal-orders", rabbitmq.queue().quorum().dead_letters("failed"))?
ch.bind_queue("montreal-orders", "orders", "order.montreal.*", {})?
```

| Queue setting | Means |
|---|---|
| `durable()` | Survives a restart of RabbitMQ. |
| `exclusive()` | Only this connection uses it; deleted with it. |
| `auto_delete()` | Deleted when its last consumer goes. |
| `passive()` | Only checks it exists (`NotFound` if not); changes nothing. |
| `quorum()` | Replicated on several nodes (durable). |
| `stream()` | An append-only log that consumers read from any point (durable). |
| `message_ttl(ms)` | Messages expire after `ms`. |
| `expires(ms)` | The queue is deleted after `ms` without use. |
| `max_length(n)`, `max_bytes(n)` | Limits. Past them, `overflow(how)` says what happens: `rabbitmq.DropHead` (the default: the oldest message goes), `rabbitmq.RejectPublish` (the new one is refused) or `rabbitmq.RejectPublishDlx` (refused, and dead-lettered). |
| `dead_letters(exchange)`, `dead_letter_key(key)` | Where rejected, expired or dropped messages go. |
| `max_priority(n)` | A priority queue, with priorities up to `n`. |
| `delivery_limit(n)` | Quorum queues: dropped (or dead-lettered) after `n` failed deliveries. |
| `single_active_consumer()` | Only one consumer at a time gets messages; another takes over if it goes. |
| `arg(name, value)` | Any other argument (`x-...`). |

`rabbitmq.exchange(kind)` takes the kind of exchange:

| Kind | Where a message goes |
|---|---|
| `rabbitmq.Direct` | The queues bound with exactly its routing key |
| `rabbitmq.Fanout` | Every queue bound to it |
| `rabbitmq.Topic` | By pattern: `order.montreal.*`, `order.#` |
| `rabbitmq.Headers` | By its headers |
| `rabbitmq.LocalRandom` | One queue at random, among those on the node the publisher talks to |
| `rabbitmq.ConsistentHash`, `rabbitmq.ModulusHash`, `rabbitmq.Random`, `rabbitmq.RecentHistory` | The plugins that come with RabbitMQ, once enabled |
| `rabbitmq.Delayed` | The delayed message plugin, installed apart: add `arg("x-delayed-type", rabbitmq.text("topic"))` |
| `rabbitmq.OtherKind("x-...")` | Another plugin's |

Its settings: `durable()`, `auto_delete()`, `internal()` (only other exchanges publish to it), `passive()`, `alternate(exchange)` (where messages no queue takes go) and `arg(name, value)`.

| Function | Does |
|---|---|
| `ch.declare_queue(name, settings)` | Creates it if it doesn't exist; `""` lets RabbitMQ name it. Gives its name and its message and consumer counts. `Conflict` if it exists with other settings. |
| `ch.inspect_queue(name)` | Its counts; `NotFound` if it doesn't exist. |
| `ch.delete_queue(name, if_unused, if_empty)` | Deletes it: how many messages it had. |
| `ch.purge_queue(name)` | Deletes its messages: how many. |
| `ch.bind_queue(queue, exchange, key, args)`, `ch.unbind_queue(...)` | Routes from an exchange to a queue (headers exchanges match `args`). |
| `ch.declare_exchange(name, settings)`, `ch.delete_exchange(name, if_unused)` | |
| `ch.bind_exchange(destination, source, key, args)`, `ch.unbind_exchange(...)` | Routes from one exchange to another. |

Names and routing keys are checked before they're sent: at most 255 bytes, no zero byte.

## Publishing

```
let m = rabbitmq.message(json.encode(order))
  .content_type("application/json")
  .persistent()
  .message_id("order-{order.id}")
  .header("city", rabbitmq.text("Montréal"))
ch.publish("orders", "order.montreal.new", m)?
```

`rabbitmq.message(text)` and `rabbitmq.message_bytes(bytes)` start a message. Its settings: `content_type`, `content_encoding`, `persistent()` (written to disk on durable queues), `transient()`, `priority(0..255)`, `header(name, value)`, `headers(map)`, `correlation_id`, `reply_to`, `expires_in(ms)`, `message_id`, `timestamp(time)`, `kind`, `user_id`, `app_id`, and `mandatory()` (sent back if no queue takes it: see [Events](#events)).

Header values are `rabbitmq.text(s)`, `int(n)`, `real(x)`, `flag(b)`, `raw(bytes)`, `moment(time)`, `items(list)` and `table(map)`. A received one is a `Value`: `v.text()` and `v.int()` read it, or `match` its kind.

`ch.publish` returns once the message is written to the connection. For RabbitMQ's word that it has it, use [confirms](#confirms-and-transactions).

## Consuming

```
let c = ch.consume("montreal-orders", rabbitmq.consuming().prefetch(20))?
for d in c.deliveries {
  handle(d.text())
  d.ack()?
}
```

| Consumer setting | Means | Default |
|---|---|---|
| `prefetch(n)` | At most `n` messages unacknowledged at once (sets the channel's `basic.qos`) | 100 |
| `auto_ack()` | Acknowledged as they're sent: faster, but a message in flight is lost if the program crashes | off |
| `exclusive()` | The only consumer of the queue | off |
| `tag(t)` | A name of your choice (RabbitMQ needs one; this package makes one up otherwise) | |
| `priority(p)` | Consumers with a higher priority get messages first | |
| `offset(from)` | Streams: where to start. `rabbitmq.First`, `rabbitmq.Last` (the last chunk written), `rabbitmq.Next`, `rabbitmq.At(500)` (an offset), `rabbitmq.Since(time)` or `rabbitmq.Within("1h")` | `rabbitmq.Next` |
| `arg(name, value)` | Any other argument | |

A consumer's messages come through its own process. If your code stops reading them, closes `c.deliveries`, or crashes, only that process ends: the connection cancels the consumer, and the others carry on. Its unacknowledged messages go back to the queue when the channel closes (or `ch.recover(true)` sends them again).

| Function | Does |
|---|---|
| `c.next()` | The next message; `none` once the consumer has ended. |
| `c.next_within(ms)` | The next message, or `none` if none came in time; `Unavailable` once the consumer has ended. |
| `c.deliveries` | The messages, as a channel: `for d in c.deliveries`. |
| `c.cancel()` | Stops the consumer: messages already sent still come, then it ends. |
| `ch.get(queue, auto_ack)` | One message without a consumer, or `none` if the queue is empty. Simple, but a round trip each: consumers are much faster. |
| `d.text()`, `d.body`, `d.props`, `d.header(name)` | The message. |
| `d.redelivered`, `d.exchange`, `d.routing_key`, `d.consumer`, `d.tag` | Where it came from. |
| `d.ack()` | Done: RabbitMQ deletes it. |
| `d.nack(requeue)`, `d.reject(requeue)` | Refused: back to the queue (`true`), or dropped or dead-lettered (`false`). |
| `ch.ack(tag, multiple)`, `ch.nack(tag, multiple, requeue)` | The same by tag, `multiple` covering every earlier one too. |
| `ch.qos(count, global)` | The prefetch, by hand. |
| `ch.recover(requeue)` | Sends again every unacknowledged message of the channel. |
| `ch.flow(active)` | Asks the server to pause or resume sending to this channel. |

## Confirms and transactions

Confirms are RabbitMQ's word that it has a message (written to disk for persistent messages on durable queues):

| Function | Does |
|---|---|
| `ch.confirm()` | Turns confirms on for the channel. |
| `ch.publish_confirmed(exchange, key, m)` | Publishes and waits for the confirm (turning confirms on if needed). `Failed` (field `nack`) if RabbitMQ refused it. |
| `ch.publish_later(exchange, key, m)` | Publishes, and gives a `Confirmation` to wait for later: publish many, then wait. |
| `confirmation.wait()` | Waits for that one. |
| `ch.wait_confirms()` | Waits for everything published so far on the channel. |

Transactions group publishes and acknowledgements: `ch.tx()` once, then `ch.commit()` or `ch.rollback()`. They're slower than confirms, which RabbitMQ recommends instead.

## Events

`ch.events()` and `conn.events()` give a channel of `Event`s:

| Event | When |
|---|---|
| `Returned(code, reason, exchange, routing_key, body, props)` | A `mandatory()` message no queue took, sent back. |
| `Cancelled(consumer)` | RabbitMQ cancelled a consumer (its queue was deleted, say). |
| `Flow(active)` | The server asked to pause or resume publishing on the channel. |
| `Blocked(reason)`, `Unblocked` | RabbitMQ stopped reading this connection's publishes (a memory or disk alarm), and started again. |
| `Recovering(reason)`, `Recovered` | The connection was lost and is being opened again, then it was ([Recovery](#recovery)). |
| `Closed(reason)` | The channel or connection ended; `"closed"` if the program closed it. |

## Recovery

With `recover=true`, a connection that's lost (the network, heartbeats that stop coming, RabbitMQ restarting, or closing it with 320 `CONNECTION_FORCED`) is opened again by itself:

1. What was waiting fails with `Unavailable` and the field `recovering` set to `yes`, and the events say `Recovering(reason)`.
2. The package waits `recover_delay`, then tries to connect, doubling the wait after each failed try, up to `recover_max_delay`. While it's down, calls fail at once the same way, so the program can try again later. Closing the connection stops the tries.
3. Once connected, it sets everything up as it was: the exchanges, queues and bindings this connection declared (minus those it deleted), each channel with its prefetch, confirms and transactions, then the consumers. The events say `Recovered`, and consumers carry on with the same `Consumer`.
4. After `recover_attempts` failed tries (if not 0), it gives up: the connection ends, with why.

What to know:

- **A queue that RabbitMQ named** (declared with `""`) gets a new name when it's declared again. Its bindings and consumers follow it, but a name your program kept from before now points nowhere. Name queues yourself when others publish to them by name.
- **Messages unacknowledged at the drop** come again (`redelivered` is `true`). Acknowledging one with its old delivery tag does nothing, so it can never acknowledge another message by mistake.
- **A confirm that never came** fails with the field `recovered`: send the message again (it may arrive twice, as with any AMQP client: give messages an id to spot copies). Confirms that came before the drop still count.
- **What RabbitMQ refuses on the way back** (a queue someone declared again with other settings, say) is left out, and the rest is set up.
- **A server that breaks the protocol** isn't tried again: that's a bug to fix, not a network problem.

Recovery covers what this connection declared. Declare everything at start (it's idempotent), and the program is right after a restart too.

## Time limits

Every operation waits at most 30 seconds for an answer, then fails with `Unavailable` and the field `timeout`. `conn.with_timeout(ms)` gives a copy with another limit (0 waits as long as it takes). With heartbeats on, a server silent for two heartbeats is taken as gone.

## Failures

| Kind | When |
|---|---|
| `Unauthorized` | A wrong user or password, or a certificate RabbitMQ didn't accept. |
| `Forbidden` | The user may not do this (403 `ACCESS_REFUSED`, 530 `NOT_ALLOWED`). |
| `NotFound` | No such queue or exchange (404). |
| `Conflict` | Declared again with other settings, or something in use (405, 406 `PRECONDITION_FAILED`). |
| `Invalid` | Something wrong in what was asked: a name too long, a setting this package doesn't know, a message too large for the server (311), or a feature it doesn't have (540). |
| `Unavailable` | The server is unreachable, closed the connection (320), is out of a resource (506), didn't answer in time, or the connection is recovering. |
| `Failed` | Anything else, with the server's reply code. |

Failures from the server carry the fields `code`, `reply` (its text), `class_id` and `method_id`. Passwords never appear in a failure's message.

## Tracing

`conn.traced(start, end)` gives a copy of the connection that reports each operation, with OpenTelemetry's attribute names: `messaging.system` (`rabbitmq`), `messaging.operation.name` (`publish`, `receive`, `queue.declare`...), `messaging.destination.name` (the exchange), `messaging.rabbitmq.destination.routing_key`, `server.address` and `server.port`. `end` gets `messaging.message.id` when the message has one, and `error.type` and `error.message` when it failed. The [observe](https://github.com/binx-packages/observe) package turns them into spans.

## Compared with Go and Rust

| | rabbitmq | [amqp091-go](https://github.com/rabbitmq/amqp091-go) (Go) | [lapin](https://crates.io/crates/lapin) (Rust) |
|---|---|---|---|
| Exchanges, queues, bindings, consumers, `get`, acks, qos | ✅ | ✅ | ✅ |
| Publisher confirms | ✅ | ✅ | ✅ |
| Transactions | ✅ | ✅ | ✅ |
| Mandatory messages sent back, flow, blocked notices | ✅ | ✅ | ✅ |
| Quorum queues, streams, single active consumer (by arguments) | ✅ with named settings | ✅ by arguments | ✅ by arguments |
| `update-secret` (OAuth 2 tokens) | ✅ | ✅ | ✅ |
| No-wait declares and binds | ✅ `no_wait()` | ✅ `noWait` | ✅ `nowait` |
| TLS, client certificates, EXTERNAL login | ✅ | ✅ | ✅ |
| Heartbeats | ✅ | ✅ | ✅ |
| Automatic recovery (reconnect, set everything up again) | ✅ `recover=true` | ❌ (by hand, with `NotifyClose`) | ✅ `enable_auto_recover` |
| Time limit on every operation | ✅ | ❌ (contexts on publish only) | ❌ |
| A consumer that stops reading ends alone | ✅ | ❌ (it blocks the connection) | ❌ |
| Tracing (OpenTelemetry spans) | ✅ | ❌ | ❌ (logs through `tracing`) |
| Names checked before sending, settings checked by name | ✅ | ❌ | ❌ |

## Server versions

The package speaks AMQP 0-9-1, which RabbitMQ has kept the same since 2.0. To keep working with versions that don't exist yet, it reads every method the protocol names, and says clearly when the server sends one it doesn't know. Its tests run against RabbitMQ 4.3 and 4.4 on every change, and once a week even when nothing changed. RabbitMQ 4 refuses queues that are neither durable nor exclusive: declare queues `durable()` or `exclusive()`.

## Tests

```sh
./test.sh                                 # RabbitMQ 4.4
RABBITMQ_VERSION=4.3 ./test.sh            # the other one
./test.sh --all                           # both, one after the other
```

`test.sh` starts RabbitMQ in Docker (with TLS, the EXTERNAL login and the management API), runs every test with coverage, then runs [examples/orders.bx](examples/orders.bx). Less than 100% of the package's lines run is a failure. Recovery is tested by closing connections through the management API. What a healthy server never does (broken frames, a server that stops reading, drops in the middle of recovering) is played by pretend servers (`tests/odd_test.bx`). The certificates in `tests/data/` are for these tests only: the key of their certificate authority was thrown away.

## License

Apache License, Version 2.0: see [LICENSE](LICENSE) and [NOTICE](NOTICE).
