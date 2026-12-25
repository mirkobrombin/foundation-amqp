# amqp

A client for AMQP 0-9-1, the protocol of RabbitMQ, for Foundation programs. It needs no other library than OpenSSL for TLS.

- `At`, `SecureAt` and `FromAddress` make the settings.
- `Open` connects. The client has a `Handle` to ask things and `Events` to read what comes.
- `MakeQueue`, `MakeExchange` and `Bind` build the ways of the messages, `DropQueue`, `DropExchange` and `Unbind` remove them.
  `QueueOf` tells how many messages wait, and `Purge` removes them.
- `Publish` sends a message, and is done when the server has taken it. With `MustArrive` it fails when no queue wants the message.
- `Consume` asks for the messages of a queue, with a limit of how many are in work at once.
- `Done`, `Again` and `Never` tell what became of a message.
- Headers and arguments hold numbers, words, bytes, times, lists and tables.

A lost connection comes back by itself. The queues, the exchanges, the bonds and the consumers that this client has made come back
too. `Events` tells all this. A message that was not done over the old connection comes again, so `Done` fails with `Old` for the
first one. When `Publish` fails with `Network`, nobody knows whether the message has arrived; the program decides whether to send
it again.

There is no need to think about channels: orders, each exchange and each consumer have their own, so that a mistake in one place
does not stop the others.

## Use

```
dependency amqp ^0.1.0 registry foundation
dependency octets ^0.1.2 registry foundation
```

```foundation
import amqp
import octets

fn main() i32 {
    const opening = amqp.Open(amqp.At("localhost"))
    const client = $opening.wait() else reason {
        print(amqp.Reason(reason))
        return 1
    }
    const amqp.Client { Handle Events Running } = client
    const starting = spawn start(Handle.Clone())
    const started = $starting.wait()
    started else reason {
        print(amqp.Reason(reason))
        return 1
    }
    const working = spawn work($Events, Handle.Clone())
    $working.wait()
    0
}

task start($handle amqp.Handle) Result<void, amqp.Error> {
    const making = handle.MakeQueue(amqp.NewQueue("orders"))
    const made = $making.wait()
    const _queue = made else reason {
        return .Err(reason)
    }
    const asking = handle.Consume(amqp.NewConsumer("orders"))
    const asked = $asking.wait()
    const _consumer = asked else reason {
        return .Err(reason)
    }
    const order = amqp.ToQueue("orders", octets.FromText("tea"))
    const sending = handle.Publish(order)
    const sent = $sending.wait()
    sent
}

task work($events Receiver<amqp.Event>, $handle amqp.Handle) void {
    while true {
        const received = events.receive()
        const event = received else {
            return
        }
        match event {
            Arrived(delivery): {
                print(delivery.Message.Key)
                const telling = handle.Done(delivery)
                const told = $telling.wait()
                match told {
                    Ok: {}
                    Err(reason): print(amqp.Reason(reason))
                }
            }
            Lost(reason): print(reason)
            _: {}
        }
    }
}
```

## License

MIT OR Apache-2.0.
