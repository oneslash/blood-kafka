# blood-kafka

A client for [Apache Kafka](https://kafka.apache.org/) in pure [Blood](https://github.com/anomalyco/blood),
without C libraries. It has a producer, a consumer and an admin client.

> [!WARNING]
> **Do not use this in production yet.** Blood is a very new language and still changes, its TLS
> library has no security audit, and this client is new too.

## Features

- **Producer**: sends to all brokers at the same time. A key goes to the same partition as with the
  Java client. After a problem, it sends the records again, and Kafka does not store them two times
  (idempotent producer). With transactions, other consumers get all records of a group of records, or
  none of them. A queue sends the records of many tasks together in the background.
- **Exactly once**: a program can read records, write its results, and save its position in one
  transaction.
- **Consumer**: reads from all brokers and saves the offsets of a group in Kafka. Kafka can share the
  partitions between the consumers of a group, or you choose them. It can read from a broker in the same data center.
- **Share groups**: Kafka gives single records to the consumers of a group, as in a queue of jobs (Kafka 4.2 or newer).
- **Admin client**: creates and deletes topics, adds partitions, reads and changes the settings of topics and brokers,
  deletes old records, and lists, describes and deletes groups. It also changes the offsets of groups, the access
  rules (ACLs), the limits for clients (quotas), and the passwords of users (SCRAM), it moves partitions to other
  brokers, it shows, adds and removes controllers, it shows and changes the features of the cluster, it removes old
  brokers, and it finds open transactions and ends those that hang.
- **Monitoring**: counters for records, bytes, new tries, problems and connections, and the lag of a consumer.
- **Compression**: gzip, snappy, lz4 and zstd.
- **Security**: TLS 1.3, and logins with PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER.
- **Kafka versions**: CI tests it with Kafka 3.8.1, 3.9.1, 4.0.0, 4.1.1, 4.2.0 and 4.4.0, all with KRaft. Clusters with
  ZooKeeper are not tested.

Not supported: TLS 1.2, client certificates, OAuth and Kerberos.

## Install

You need Blood 0.0.28. First allow the TLS package of Blood to read the certificates of the operating
system. Add this to your `package.blood`, or to `workspace.blood` if you have one:

```blood
grants: [
    Grant { via: ["kafka", "tls"], source: .Blood, caps: [.Fs] },
],
```

Then add the package:

```sh
blood pkg add https://github.com/oneslash/blood-kafka --name=kafka --tag=v0.5.0 --caps=Clock,Fs,Net,Random
```

`Fs` is for the certificates of the operating system, and `Random` is for TLS and SCRAM. Blood needs
both, also if you do not use them.

The [changelog](CHANGELOG.md) has the changes of each version, and the Blood version that it needs.

## Send records

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random, std.sys.Stdio }
    fails { kafka.Error }
{
    let producer = kafka.Producer.open(kafka.ProducerConfig { hosts: ["localhost:9092"] })?
    defer producer.close()

    let results = producer.send([
        kafka.ProducerRecord.new("events", .Some("user-1"), .Some("signed up"), []),
        kafka.ProducerRecord.new("events", .None, .Some("no key"), []),
    ])?
    for r in results {
        match r.offset {
            .Ok(offset) => std.sys.Stdio.eprintln("partition ${r.partition}: stored at offset ${offset}"),
            .Err(e) => std.sys.Stdio.eprintln("partition ${r.partition}: ${e}"),
        }
    }
}
```

- The topic must exist. After `create_topics`, the brokers need a moment to know it, so `send` and `open` of a consumer
  try again for up to 5 seconds before they fail with `Broker(3)`.
- `send` returns one result for each batch, and `r.records` has the positions of its records in your list. Most calls
  need one batch for each partition.
- To choose the partition or the time of a record, set its `partition` or `timestamp`:

  ```blood
  let record = kafka.ProducerRecord.new("events", .None, .Some("from a sensor"), [])
  record.partition = .Some(3)
  record.timestamp = .Some(1_797_752_972_000) // milliseconds since 1970
  ```
- `send` waits for Kafka, so give many records to each call. If one partition gets more than 1 MB, its records go
  in more than one batch, one after the other and in order. If one of these batches fails, `send` does not send the
  next ones of this partition, and their records are in the same result.
- Kafka refuses a batch of more than about 1 MB with `Broker(10)`. If a topic has a smaller limit
  (`max.message.bytes`), set `max_batch_bytes` in `ProducerConfig`. For larger records, the topic needs a larger limit.
- `send` ends after at most `connection.timeout_ms`, by default 30 seconds. Only a DNS lookup can take
  longer.
- After a temporary problem, for example if a broker stops, `send` tries again until this time ends.
  Kafka does not store the records two times. This needs `acks: .All`, which is the default.
- After an error like `Closed`, `TimedOut` or `Broker(-1)`, Kafka can have the records. If you call `send` with them
  again, Kafka can have them two times. The docs of `SendResult.offset` have all these codes.

## Send in a transaction

With a `transactional_id`, consumers get all records between two calls of `commit`, or none of them. The
records can be in many partitions and topics.

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random }
    fails { kafka.Error }
{
    let producer = kafka.Producer.open(kafka.ProducerConfig {
        hosts: ["localhost:9092"],
        transactional_id: .Some("payments-1"),
    })?
    defer producer.close()

    try {
        // The first `send` starts the transaction.
        for r in producer.send([
            kafka.ProducerRecord.new("payments", .Some("alice"), .Some("-10"), []),
            kafka.ProducerRecord.new("payments", .Some("bob"), .Some("+10"), []),
        ])? { let _ = r.offset? }
        producer.commit()?
    } catch { e => {
        // Consumers never get these records. If this works, you can send them again.
        producer.abort()?
        fail e
    } }
}
```

- Consumers must read only committed records. This is the default of our `Consumer`, but Java consumers
  need `isolation.level=read_committed`.
- After an error of `send`, also in one of its results, `send` and `commit` fail with the same error until
  you call `abort`. So you cannot commit only a part of the records.
- After an error like `Closed` or `TimedOut` from `commit`, Kafka can have the commit. The docs of `commit` list the
  codes where this is also true. Call `commit` again, or `abort`: if `abort` works, Kafka did not do the commit, and
  never will. But it can fail too, and in the old way (see below) it always does then. If nothing works, close the
  producer.
- Give each producer that works at the same time its own `transactional_id`, and use the same one after a
  restart. A new producer aborts the open transaction of the old one. The old one then fails with
  `Broker(47)`, `Broker(49)` or `Broker(90)`, also in `abort`, and you can only close it.
- Kafka aborts a transaction that is open for longer than `transaction_timeout_ms`, by default 1 minute.
  Then the producer gets the same errors, and you need a new one. Since Kafka 4.0.1, `commit` can fail with `Broker(48)`
  then, `abort` works, and you can go on with the same producer.
- While a transaction is open, consumers wait with all later records of its partitions. So keep it short.
  `close` aborts an open transaction.
- Each `commit` needs some requests and writes to all partitions of the transaction. For many records, use
  large transactions. `SendQueue` does not support them.
- **Kafka 4 has a newer way for transactions** (KIP-890), and the producer uses it if the brokers have it. Each
  transaction gets its own number, so a late request can never come into the next one, and there are fewer requests.
  Your code is the same. New clusters have it. After an update from Kafka 3, turn it on:
  `admin.upgrade_feature("transaction.version", 2)`. A producer that is already open uses it only after it connects again
  and aborts a transaction, so it is easier to open a new one.
- In the old way, `abort` fails in rare cases with `Broker(47)` or `Broker(90)` because a broker stops at the same time.
  Then close the producer, and open a new one if no other program uses the ID.

## Send in the background

A `SendQueue` takes single records from many tasks. While Kafka stores some of them, the next records
collect, and then go together in the next request. So single records are fast too.

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random, std.sys.Stdio }
    fails { kafka.Error }
{
    let producer = kafka.Producer.open(kafka.ProducerConfig { hosts: ["localhost:9092"] })?
    // By default, at most about 32 MB of records wait in the memory.
    let queue = kafka.SendQueue.new(move producer, kafka.SendQueueConfig {})?
    defer queue.close()

    provide { std.tasks.PoolTasks } {
        scope {
            let running = fork {
                queue.run { move record, e => std.sys.Stdio.eprintln("${record.topic}: no offset, ${e}") }
            }
            // Sends the rest, and waits for it.
            defer {
                queue.finish()
                running.join_ok()
            }

            queue.push(kafka.ProducerRecord.new("events", .Some("user-1"), .Some("signed up"), []))?
            let stored = queue.send(kafka.ProducerRecord.new("events", .None, .Some("no key"), []))?
            std.sys.Stdio.eprintln("partition ${stored.partition}: stored at offset ${stored.offset}")
        }
    }
}
```

- `push` does not wait for Kafka. If the record does not get an offset, `run` calls your function with it. After some
  errors, Kafka can have the record: `SendResult.offset` lists these errors. If the queue
  is full, `push` waits for free space.
- `send` waits until Kafka has the record, and returns its partition and offset. It is fast if many
  tasks call it at the same time.
- `flush` waits until there is a result for all records before it, and fails if a `push` failed since
  the last `flush`.
- Records with the same key or the same `partition` keep their order if one task sends them.
- The queue follows the same rules as `Producer.send` after a problem. A partition with a problem does
  not stop the others. But if a broker does not answer, all records wait for it, for about half of
  `connection.timeout_ms` in each try. In the worst case, a result takes three times this time.
- If the task of `run` is cancelled, the records without a result fail with `Closed`.
- If your `package.blood` has a list of `caps`, `PoolTasks` needs `.Scheduler` in it.

## Read records

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random, std.sys.Stdio }
    fails { kafka.Error, kafka.PollError }
{
    let consumer = kafka.Consumer.open(kafka.ConsumerConfig {
        hosts: ["localhost:9092"],
        topics: [kafka.ConsumerTopic { name: "events" }],
        start: .Earliest,
        group: .Some("my-group"),
    })?
    defer consumer.close()

    while true {
        for found in consumer.poll()? {
            for i in 0..found.records.len() {
                let r = found.records.record(i)
                if r.value is .Some(value) {
                    std.sys.Stdio.eprintln("partition ${found.partition}, offset ${r.offset}: ${value.len()} bytes")
                }
            }
        }
        consumer.commit()?
    }
}
```

- `start` is for partitions without a saved offset. After `commit`, the next consumer of the group
  continues after the last record.
- `start` can be `.Earliest`, `.Latest`, or a time in milliseconds since 1970, for example
  `.Time(1_797_752_972_000)`. With `.Fail`, you choose the offset with `consumer.seek`.
- To read old records again, call `consumer.seek_all(.Time(1_797_752_972_000))?`. It also moves the
  partitions that have a saved offset.
- `consumer.partitions()` returns the partitions of this consumer, and `lag()` of each one says how far
  it is behind. It does not ask Kafka, because `poll` already gets these numbers.
- If the program stops before `commit`, the next consumer gets the same records again.
- If your work with some records failed, `consumer.seek_to_last_commit()` goes back, and `poll` returns the
  records after the last `commit` again.
- Call `commit` also if there are no new records. Kafka deletes a saved offset after some time, by
  default after 7 days, and `commit` prevents this.
- An error of `poll` does not lose records. You can wait a short time and call it again.
- Kafka itself can lose records, for example if a disk breaks, or if a broker without the newest records had to become
  the leader. Then other records can get the same offsets. `poll` finds this, also after a restart of your program, and
  fails one time with `LostRecords` for each partition. The error has the first lost offset. The next `poll` continues
  there, so you get all records that now have these offsets.
- `open`, `commit` and `seek_all` end after at most `connection.timeout_ms`, by default 30 seconds.
  `poll` can also wait `limits.max_wait_ms` for new records, by default 0.5 seconds. Only a DNS lookup
  can take longer.
- `ConsumerTopic { name: "events", partitions: [0, 1] }` reads only these partitions. Without
  `partitions`, the consumer reads all of them. It finds new partitions after at most 5 minutes, and
  reads them from their first record, also with `.Latest`. With `.Time`, it uses the time for them too.
- If producers use transactions, the consumer gets only the records of committed ones. While a
  transaction is open, it waits with all later records of the partition. To get all records at once,
  use `isolation: .ReadUncommitted`.
- If one batch needs more than 64 MiB after decompression, `poll` fails with `TooLarge`. Then use a
  higher `max_records_bytes`.
- Each broker remembers which partitions the consumer reads (KIP-227, fetch sessions), so `poll` sends only the changes,
  and the answers leave out the partitions without news. With many partitions, this saves a lot of traffic if there are
  few new records. You do not have to do anything for it: if a broker forgets the partitions, the consumer sends all of
  them again. `close` tells the brokers that they can forget them.

### Read from a broker near you

By default, a consumer reads each partition from its leader. In the cloud, traffic between data centers costs money. With
`rack`, the consumer reads from a broker in its own data center, if this broker has a copy of the partition:

```blood
let consumer = kafka.Consumer.open(kafka.ConsumerConfig {
    hosts: ["localhost:9092"],
    topics: [kafka.ConsumerTopic { name: "events" }],
    start: .Earliest,
    group: .Some("my-group"),
    rack: .Some("europe-west1-b"),
})?
```

- The brokers need two settings: `broker.rack`, with the same names, and
  `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector`. Without them, the consumer reads from
  the leaders, and there is no error.
- `consumer.partitions()` shows in `reads_from` which broker the consumer uses for each partition.
- New records come a little later, because the leader has them first.
- If there is a problem with this broker, the consumer reads from the leader for one minute. `poll` does not fail because of
  it, but `stats().problems` counts it.

### Pause a partition

If you cannot take more records of one partition now, for example because its work is slow, pause it. The other partitions
go on, and the consumer stays in its group:

```blood
let paused: Vec<(str, i32)> = []
for p in consumer.poll()? {
    // `poll` can return a partition two times. These are the later records of a partition that we paused here.
    let key = (p.topic.clone(), p.partition)
    if paused.contains(key) { continue }
    if has_space(p.partition) {
        work_on(p)
    } else {
        // `poll` returns these records again after `resume`.
        consumer.seek(p.topic, p.partition, p.records.record(0).offset)?
        consumer.pause(p.topic, p.partition)?
        paused.push(key)
    }
}
consumer.commit()?
for p in consumer.partitions() {
    if p.is_paused && has_space(p.partition) { consumer.resume(p.topic, p.partition)? }
}
```

- Call `poll` again and again, also if all partitions are paused. Then it waits for `limits.max_wait_ms` and returns no
  records, and the consumer stays in its group.
- `commit` also saves the position of a paused partition.
- You can also pause a partition that has a problem, for example a damaged batch. Then `poll` does not fail because of it,
  and reads the others.
- If the consumer gets a partition, it is not paused, also if the consumer had it before. In the old way, without
  `CooperativeSticky`, this is so after each change of the group. `take_changes` shows it.

## Share the partitions of a group

With `share_partitions: true`, Kafka shares all partitions of the topics between the consumers of the
group. If a consumer comes or goes, Kafka moves some partitions.

```blood
let consumer = kafka.Consumer.open(kafka.ConsumerConfig {
    hosts: ["localhost:9092"],
    topics: [kafka.ConsumerTopic { name: "events" }],
    start: .Earliest,
    group: .Some("my-group"),
    share_partitions: true,
})?
```

- Call `commit` after each `poll`, as in the example above. The next `poll` can give partitions to other
  consumers, and they start at the last `commit`. So no record is lost, but a consumer can get some
  records again.
- Kafka removes a consumer that is silent for some time, by default 45 seconds. `poll` and `commit` tell
  Kafka that the consumer works. If you need longer for the records of one `poll`, call
  `consumer.keep_alive()?` during this work, for example after each record. But if Kafka wants to move
  partitions, it waits only 5 minutes for the next `poll`, and then it removes the consumer.
- If `commit` or `keep_alive` fails with `Broker(22)`, `Broker(25)`, `Broker(27)`, `Broker(69)` or `Broker(110)`, the
  consumer lost its place in the group. Other consumers usually get the records since the last `commit` again. Both
  functions fail until you call `poll`, which joins the group again. Only with `CooperativeSticky`, `Broker(27)` means
  something else, see below.
- `close` leaves the group, and the other consumers get the partitions soon. After a crash, this takes
  as long as Kafka waits for a silent consumer.
- With `instance_id`, a consumer keeps its partitions during a restart, see below.
- Consumers with and without `share_partitions` cannot use the same group at the same time. Java consumers can be in
  the group, also with their default settings. But if somebody changed their `partition.assignment.strategy`, it must
  have one of the `assignors` of our consumer, see below. If not, `open` or `poll` can fail with `Broker(23)`.

Kafka 4.0 has a new way to share partitions (KIP-848), and the consumer uses it if the cluster has it. With older
versions, and if the feature `group.version` is 0, it uses the old way, which Java calls `classic`. Your code is the same,
but the old way has some differences:

- If a consumer comes or goes, all consumers of the group give back all partitions, and get new ones after all of them
  called `poll`. So one slow consumer stops the others, for at most 5 minutes. In the new way, only the partitions that
  move stop. The old way can do this too, see the next section.
- `open` returns before the consumer has partitions. Then `poll` returns nothing until they come. For the first consumer
  of a group, this takes 3 seconds by default.
- If a topic gets more partitions, the group finds them after at most 5 minutes.
- After an update from Kafka 3 to Kafka 4, a consumer that is already in a group stays in the old way until it opens
  again or loses its place in the group. Consumers of both ways can be in the same group, so you can restart them one
  after the other.
- On Kafka 4, somebody can forbid groups with both ways (`group.consumer.migration.policy` of the brokers). Then a
  consumer also uses the old way while the group has consumers in the old way. If the group already has the new way, a
  consumer that is still in the old way gets `Broker(23)` one time, and then `poll` joins in the new way.

### Keep something for each partition

If your program keeps something for each partition, for example a count or a cache, it must know when its partitions
change. `take_changes` returns what changed since the last call:

```blood
// How many records came from each partition since this consumer has it.
let counts = Map.new<(str, i32), u64>()
while true {
    let records = consumer.poll()?
    for change in consumer.take_changes() {
        let key = (change.topic.clone(), change.partition)
        match change.kind {
            .Added => { let _ = counts.insert(key, 0) }
            // Another consumer can have it now.
            .GivenBack | .Lost => { let _ = counts.remove(key) }
        }
    }
    for p in records {
        let key = (p.topic.clone(), p.partition)
        let count = (counts.lookup(key) ?? 0) + p.records.len()
        let _ = counts.insert(key, count)
    }
    consumer.commit()?
}
```

- Call it after each `poll`, and before you use the records. The first call returns the partitions from `open`.
- If `poll`, `commit` or `keep_alive` fails, the changes are not lost: the next `take_changes` returns them. `commit`,
  `seek_all` and `Producer.commit_with_offsets` can also change the partitions if they do not fail.
- `GivenBack` means that the consumer gave the partition back in time, as far as it knows. `Lost` means that another
  consumer can already have read it before, for example after a long time without `poll`. Then other consumers usually get
  the records since the last `commit` again.
- If somebody deleted a topic and created it again, its partitions are gone too, and then they can come back. Most of the
  time, this is `Lost`. But it can also be `GivenBack`, if the group gives the partitions back at the same time.
- In the old way, without `CooperativeSticky`, each change of the group gives back all partitions. The ones that come
  back are two times in the list: first `GivenBack`, then `Added`. Begin again with them, because another consumer can have
  had them in the meantime.

Be careful if you save such a state outside of your program, for example in a database, so that the next owner of the
partition can go on with it:

- Save the state and the next offset together in one atomic write, before each `commit`. When you see `GivenBack` or
  `Lost`, it is too late, because another consumer can already work with the partition.
- For `Added`, load both, and do not use records before the saved offset. After a crash or a failed `commit`, they come
  again, and would count two times.
- A consumer that lost its place can be slow, and save an old state over a newer one. A version in the database stops
  this. For `Added`, increase the version in the same step that loads the state. Then write only if the version is still
  yours. If it is not, another consumer has the partition: forget the state, and do not work with this partition before
  the next `Added`.
- It is not enough to compare the offsets, because they can go back after `seek` or `LostRecords`. And if somebody deletes
  a topic and creates it again, they start again at 0. Then delete the saved states of this topic too.
- If the results go to Kafka, a transaction does all this for you, see "Read, process and write exactly once".

### Read on while the group changes

In the old way, the consumers can keep their partitions while the group changes (`CooperativeStickyAssignor` in Java,
KIP-429). Then only the partitions that move stop for a moment:

```blood
let consumer = kafka.Consumer.open(kafka.ConsumerConfig {
    hosts: ["localhost:9092"],
    topics: [kafka.ConsumerTopic { name: "events" }],
    start: .Earliest,
    group: .Some("my-group"),
    share_partitions: true,
    assignors: [.CooperativeSticky],
})?
```

- All consumers of a group need the same setting. To change a group that runs with the default `[.Range]`, restart all
  consumers two times, one after the other: first with `[.CooperativeSticky, .Range]`, and then with
  `[.CooperativeSticky]`. Java consumers can be in the group, and need the same two restarts.
- Until all consumers have only `CooperativeSticky`, the ones that also have `Range` still give back all partitions.
- A partition that moves has no consumer until the old one called `poll`.
- `commit` works during the change. But it can wait for the consumer that shares the partitions, until this one calls
  `poll`, `commit` or `keep_alive`. So do not use two consumers of one group in the same thread. If this takes too long,
  it fails, for example with `Broker(27)` or `TimedOut`. Then the consumer can still have its partitions: call `commit`
  again, or go on with the next `poll`, use its records too, and then call `commit`.
- Kafka does not remove a consumer that calls only `keep_alive` for a long time. But the partitions that it must give
  back have no consumer until its next `poll`.
- If the group cannot use `CooperativeSticky` any more, `commit` and `keep_alive` can also fail with `Broker(23)`. Then the
  consumer left the group, and the next `poll` joins it again, if possible.
- The new way of Kafka 4 does not use this setting, because there, consumers always read on.

### Restart a consumer without a change of the group

Without more settings, a restart moves partitions two times: when the consumer leaves, and when it comes back. If each
consumer has its own `instance_id` (`group.instance.id` in Java), Kafka keeps the partitions for it:

```blood
let consumer = kafka.Consumer.open(kafka.ConsumerConfig {
    hosts: ["localhost:9092"],
    topics: [kafka.ConsumerTopic { name: "events" }],
    start: .Earliest,
    group: .Some("my-group"),
    share_partitions: true,
    instance_id: .Some("worker-1"),
})?
```

- `close` does not give the partitions to other consumers. If the consumer opens again in time, it gets the same
  partitions, and the others do not notice it. Until then, nobody reads these partitions.
- The time is 45 seconds by default. In the new way of Kafka 4, it is the setting `consumer.session.timeout.ms` of the
  group, see "Settings of a group". In the old way, it is `session_timeout_ms` in the config of the consumer.
- With `CooperativeSticky`, `close` leaves the group if the group changes and this consumer perhaps must give back
  partitions. If the consumer crashes at such a moment and comes back in time, a few partitions can have no consumer for
  some minutes. If the consumer that shares the partitions is a Java one, this can take until the next change of the group.
- If the consumer does not come back soon, use `close_and_leave`. Then the others get the partitions at once. Use it
  also before you open the consumer again with other `topics`: in the old way, Kafka does not see this change.
- If a consumer crashed or was closed and does not come back at all, an admin client can remove it from the group, and the
  others get its partitions at once: `admin.remove_members("my-group", ["worker-1"])?`. Each ID has its own result. The
  error is `Broker(25)` if the group has no such member. First stop the consumer: if it still works, it joins again. After an
  error like `TimedOut` or `Closed`, or the code -1, 7, 15 or 16, Kafka can have removed it. Then call it again only if no
  consumer with this ID started since then.
- After a crash, the new way of Kafka 4 needs the same time until the ID is free. Until then, `open` tries again, and
  after `connection.timeout_ms` it fails with `Broker(111)`. Then call it again. In the old way, the consumer gets its
  partitions back at once.
- Two consumers must not have the same ID at the same time. In the old way, the newer one takes the place, and the older
  one sees this after at most 3 seconds. Then it always fails with `Broker(82)`: close it. In the new way, the newer one
  gets `Broker(111)`.

## Share groups

In a share group, Kafka does not give partitions to the consumers, but single records. So you can have more
consumers than partitions, and a record that fails does not stop the records after it. This is good for a queue of
jobs. It needs Kafka 4.2 or newer. Kafka 4.1 has share groups only as a preview, which you must turn on.

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random, std.sys.Stdio }
    fails { kafka.Error, kafka.PollError, kafka.AcknowledgeError }
{
    let consumer = kafka.ShareConsumer.open(kafka.ShareConsumerConfig {
        hosts: ["localhost:9092"],
        topics: ["jobs"],
        group: "workers",
    })?
    defer consumer.close()

    while true {
        for found in consumer.poll()? {
            for i in 0..found.records.len() {
                let r = found.records.record(i)
                let is_good = r.value is .Some(value) && do_job(value)
                // A job that fails each time must not come again and again.
                let bad: kafka.Acknowledge = if found.deliveries[i] < 3 { .Release } else { .Reject }
                let how: kafka.Acknowledge = if is_good { .Accept } else { bad }
                consumer.acknowledge(found.topic, found.partition, r.offset, how)?
            }
        }
        consumer.commit()?
    }
}

fn do_job(job: [u8]) -> bool needs { std.sys.Stdio } {
    std.sys.Stdio.eprintln("a job with ${job.len()} bytes")
    true
}
```

- Kafka locks the records of `poll` for this consumer, by default for 30 seconds. Without a `commit` in this time,
  for example after a crash, another consumer gets them. So each record comes at least one time, but it can come
  again, and the order can change.
- `acknowledge` only keeps the result of a record: `.Accept` means that it is done, `.Release` that any consumer can
  try it again, and `.Reject` that nobody gets it again. `commit` sends all results to Kafka, and accepts the
  records without a result. `release` does the same, but gives these records back.
- After 5 deliveries (the default), Kafka does not give a record to the group again, also if nobody accepted it.
  `deliveries` has the number for each record.
- If your work needs longer than the lock, call `consumer.renew()?` during this work, for example after each record.
  Then all records since the last `commit` have the full time again. This needs Kafka 4.2.
- If `commit` fails, `failed` in the error has the partitions with a problem. The other partitions are fine. The
  group can get these records again. But after an error like `TimedOut`, `Closed` or `Broker(15)`, Kafka can also have
  the results. `Broker(121)` means that you were too slow.
- You can call `poll` again before `commit`, to get more records. But Kafka locks only 2000 records of a partition
  at the same time (the default).
- A new group starts with the records that come after `open`. To start with the first ones, change a [setting of the
  group](#settings-of-a-group) before you open the first consumer: `set: [("share.auto.offset.reset", "earliest")]`.
- If producers use transactions, a share group also gets the records of transactions that were aborted or are still
  open. If you do not want this, set `share.isolation.level` to `read_committed` for the group.
- `close` gives all records without a `commit` back to Kafka at once.
- If your brokers end each login after some time (`connections.max.reauth.ms`), the consumer logs in again on the same
  connection, and you keep your records. If this is not possible, `commit` fails, for example with `Broker(58)` if the
  password is not valid any more, and the group gets these records again.
- The admin client shows [how much work is left](#offsets-of-a-share-group), and can make the group read records again.

## Read, process and write exactly once

If your program reads records from Kafka and writes the results to Kafka, one transaction can have both the
results and the position of the consumer. Then each record has its result exactly one time, also if the
program stops in the middle.

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random, std.sys.Stdio }
    fails { kafka.Error, kafka.PollError }
{
    // Open the producer first. It ends the open transaction of the last run, and the consumer waits for this.
    let producer = kafka.Producer.open(kafka.ProducerConfig {
        hosts: ["localhost:9092"],
        transactional_id: .Some("sizes-1"),
    })?
    defer producer.close()
    let consumer = kafka.Consumer.open(kafka.ConsumerConfig {
        hosts: ["localhost:9092"],
        topics: [kafka.ConsumerTopic { name: "events" }],
        start: .Earliest,
        group: .Some("sizes"),
    })?
    defer consumer.close()

    while true {
        let results: Vec<kafka.ProducerRecord> = []
        for found in consumer.poll()? {
            for i in 0..found.records.len() {
                let r = found.records.record(i)
                let size = (r.value ?? b"").len()
                results.push(kafka.ProducerRecord.new("sizes", r.key, .Some("${size}"), []))
            }
        }
        try {
            for r in producer.send(results)? { let _ = r.offset? }
            producer.commit_with_offsets(mut consumer)?
        } catch { e => {
            std.sys.Stdio.eprintln("try again after ${e}")
            // If this fails too, the program must open a new producer and a new consumer.
            producer.abort()?
            consumer.seek_to_last_commit()
        } }
    }
}
```

- Use `commit_with_offsets` and not `consumer.commit()`. It also saves the position if there are no results,
  and it does nothing if nothing is new.
- This is only for results in Kafka. For example, an email or a row in a database is not in the transaction.
- Consumers of the results must read only committed records, as for all transactions.
- With `share_partitions`, some programs can share the work. Each one needs its own `transactional_id`.
  `commit_with_offsets` fails with `Broker(22)`, `Broker(25)`, `Broker(27)`, `Broker(69)` or `Broker(110)` if another program
  has some of the partitions now. Then `abort` and go on as in the example. With `CooperativeSticky`, `Broker(27)` means
  that the change of the group is not done. Do the same.
- If a program stops in the middle of `commit_with_offsets`, the next consumer of its partitions waits until
  the transaction ends. A new producer with the same `transactional_id` ends it at once. If there is none,
  Kafka does it after `transaction_timeout_ms`. If this takes longer than `connection.timeout_ms`, `open` or
  `poll` fails with `Broker(88)`, and you can call it again.

## Create and delete topics

```blood
namespace app

pub fn main()
    needs { std.sys.Net, std.sys.Dns, std.sys.Poll, std.sys.Clock, std.sys.Random, std.sys.Stdio }
    fails { kafka.Error }
{
    let admin = kafka.Admin.open(kafka.AdminConfig { hosts: ["localhost:9092"] })?
    defer admin.close()

    let topics = [
        kafka.NewTopic {
            name: "orders",
            partitions: .Some(6),
            replicas: .Some(3),
            settings: [("retention.ms", "86400000")],
        },
        // With the defaults of the brokers.
        kafka.NewTopic { name: "sizes" },
    ]
    for r in admin.create_topics(topics)? {
        match r.error {
            .None => std.sys.Stdio.eprintln("${r.topic} is new"),
            // It exists already.
            .Some(e) => if e.code != 36 { std.sys.Stdio.eprintln("${r.topic}: ${e.message} (${e.code})") }
        }
    }
}
```

- `delete_topics(["orders"])` deletes topics with all their records.
- `add_partitions([kafka.MorePartitions { topic: "orders", total: 12 }])` adds partitions. After this, new records
  with the same key can go to another partition than the old ones.
- With `.OnlyCheck`, as in `create_topics(topics, .OnlyCheck)`, Kafka changes nothing and only says what would
  happen. `add_partitions` and `change_settings` have this too.
- `delete_records([kafka.RecordsBefore { topic: "orders", partition: 0, offset: .Some(1000) }])` deletes all records
  before this offset. With `.None`, it deletes all records that the partition has now. This cannot be undone. Each
  partition has its own result, also if a broker does not answer. After an error like `TimedOut`, `Closed` or `Broker(7)`,
  Kafka can have deleted the records: `DeletedRecords.error` lists these errors. Then the same call again is safe with an
  offset, if the topic is still the same one. With `.None`, it can delete newer records.
- `metadata(["orders"])` returns the partitions of a topic, with their leader and the brokers that have a copy.
  `metadata([])` returns all topics.
- `topic_settings(["orders"])` returns all settings of a topic. `is_own` is true if the topic has its own value and
  not the default of the brokers.
- `change_settings([kafka.TopicChange { topic: "orders", set: [("retention.ms", "3600000")], reset: ["cleanup.policy"] }])`
  changes only these settings. The ones in `reset` get the default of the brokers again.
- Each call ends after at most `connection.timeout_ms`, by default 30 seconds. Only a DNS lookup can take longer.
- If a call fails with an error like `TimedOut` or `Closed`, or a result has the code 7 or -1, Kafka can have done the
  work. Then the same call again can say that a topic exists (36), or that it does not exist (3) after `delete_topics`.
- A connection that was idle for `connection.max_idle_ms`, by default 3 minutes, is not used again. The next call opens a
  new one. This must be less than the limit of the brokers (`connections.max.idle.ms`, by default 10 minutes) and of all
  firewalls on the way. If a broker closes a connection at the moment of a change, the call fails with `Closed`.
- After a change, it can take a moment until all brokers know it.

## List and delete groups

The admin client of the last example also shows who reads your topics:

```blood
for g in admin.groups()? { std.sys.Stdio.eprintln("${g.name}: ${g.kind}, ${g.state}") }

for d in admin.describe_groups(["billing"])? {
    if d.error is .Some(e) { std.sys.Stdio.eprintln("${d.group}: ${e.message} (${e.code})") }
    for m in d.members {
        for t in m.topics { std.sys.Stdio.eprintln("${m.client_id} at ${m.host} reads ${t.topic} ${t.partitions}") }
    }
}

for r in admin.delete_groups(["old-billing"]) {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.group}: ${e}") }
}
```

- `groups()` asks all brokers, and fails if one of them does not answer. If not, some groups would be missing.
- `describe_groups` works for our consumers, for Java consumers, and for groups that only save offsets. Such a group
  has no members, also while a consumer without `share_partitions` uses it.
- `delete_groups` also deletes the saved offsets, and this cannot be undone. The error is `Broker(68)` if the group has
  members, and `Broker(69)` if it does not exist. Each group has its own result, also if a broker does not answer. After
  an error like `TimedOut`, `Closed` or `Broker(16)`, Kafka can have deleted the group.

You can also see how far a group is, and change it. This makes the group read the records of the last hour again:

```blood
for o in admin.group_offsets("billing")? {
    std.sys.Stdio.eprintln("${o.topic} ${o.partition}: the next record is ${o.offset}")
}

let hour_ago = std.sys.Clock.wall().ns / 1_000_000 - 3_600_000
let start = admin.find_offsets(["orders"], .Time(hour_ago))?
for r in admin.set_group_offsets("billing", start)? {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.topic} ${r.partition}: ${e}") }
}
```

- `find_offsets(["orders"], .Earliest)` returns the first record of each partition, and `.Latest` returns the end. The
  group still has to read the records between `group_offsets` and the end.
- Stop all consumers of the group before you change its offsets. If the group has members, the error is `Broker(25)`.
  But Kafka does not know the consumers without `share_partitions`, and their next commit replaces your change.
- For one partition, use `[kafka.GroupOffset { topic: "orders", partition: 0, offset: 100 }]`. The other partitions stay
  as they are. A group that does not exist is created.
- After an error like `TimedOut` or `Closed`, or if a result has the code -1, 7, 15 or 16, Kafka can have saved or
  deleted the offsets. Look at `group_offsets` to see it.
- `delete_group_offsets("billing", ["old-orders"])` deletes the saved offsets of a topic that the group does not read any
  more. This cannot be undone. Each partition has its own result. The error is `Broker(86)` if a member of the group
  still reads the topic, and `Broker(68)` for all topics if the members are not consumers, for example in Kafka Connect.
  First stop the consumers without `share_partitions` that read the topic, because Kafka does not know them. The list is
  also empty if you may not see the topic.
- By default, Kafka deletes offsets that were saved more than 7 days ago, if no member of the group reads the topic.
  This can also happen to consumers without `share_partitions` that have nothing new to commit for so long. For a group
  of Java consumers, the 7 days can also start when the last one stops.

### Offsets of a share group

[Share groups](#share-groups) have their own functions. This shows how much work is left, and then makes the group read
the records of the last hour again:

```blood
for o in admin.share_group_offsets("workers")? {
    if o.lag is .Some(lag) { std.sys.Stdio.eprintln("${o.topic} ${o.partition}: ${lag} offsets are left") }
}

let an_hour_ago = std.sys.Clock.wall().ns / 1_000_000 - 3_600_000
let first = admin.find_offsets(["jobs"], .Time(an_hour_ago))?
for r in admin.set_share_group_offsets("workers", first)? {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.topic} ${r.partition}: ${e}") }
}
```

- `lag` also counts offsets without a record, for example the end of a transaction. It is `.None` if Kafka does not know
  it. Use it and not `offset` to see if there is work left, because Kafka moves `offset` later.
- Stop all consumers of the group before you change something. If not, the error is `Broker(68)`.
- After `set_share_group_offsets`, the group reads all records from there, also those that it finished or rejected. A
  group that does not exist is created. This needs Kafka 4.2, the other functions work with 4.1 too.
- `delete_share_group_offsets("workers", ["old-jobs"])` deletes the offsets of a topic that the group does not read any
  more. This cannot be undone. Each topic has its own result, and `Broker(3)` means that there is nothing to delete.
- After an error like `TimedOut`, `Closed` or `Broker(16)`, Kafka can have made the change. Look at
  `share_group_offsets` to see it.
- `describe_groups` and `delete_groups` also work for share groups.

### Settings of a group

With Kafka 4.0 or newer, a group can have its own settings. Here, Kafka waits longer for a consumer that does not answer:

```blood
let slow = kafka.GroupChange { group: "billing", set: [("consumer.session.timeout.ms", "60000")] }
if admin.change_group_settings(slow)? is .Some(e) { std.sys.Stdio.eprintln("${e.message} (${e.code})") }
for s in admin.group_settings("billing")? {
    if s.is_own { std.sys.Stdio.eprintln("${s.name} = ${s.value ?? "?"}") }
}
```

- The settings with `consumer.` are for consumers with `share_partitions`, and for Java consumers with
  `group.protocol=consumer`. Kafka does not use them for other consumers, or in the old way to share partitions. Those
  with `share.` are for [share groups](#share-groups).
- `group_settings` returns all settings. Those without `is_own` have the default of the brokers.
- The group does not need to exist, and its settings stay if you delete the group. To remove them, use `reset`.
- The result is an error if Kafka refuses the change, for example with 40 for an unknown name or a wrong value. The
  brokers have limits for the values, for example `group.consumer.max.session.timeout.ms`. With `.OnlyCheck` after the
  change, Kafka changes nothing and only says if it would work.
- The code 30 means that you may not do this, and 42 that Kafka is too old. `group_settings` fails with them, and
  `change_group_settings` has them in its result. The code 42 is also for an empty name of a group, and for a setting
  that is in a change two times.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. You can make the same call again.

## Brokers and their settings

With an open `kafka.Admin`:

```blood
for b in admin.cluster_info()?.brokers {
    std.sys.Stdio.eprintln("broker ${b.node_id}: ${b.host}:${b.port}")
}
for s in admin.broker_settings(.Some(1))? {
    if s.source == .Broker { std.sys.Stdio.eprintln("${s.name} = ${s.value ?? "?"}") }
}
for d in admin.log_dirs(1)? {
    for p in d.partitions { std.sys.Stdio.eprintln("${d.path}: ${p.topic} ${p.partition} has ${p.bytes} bytes") }
}
let change = kafka.BrokerChange { broker: .None, set: [("log.cleaner.threads", "2")] }
if admin.change_broker_settings(change)? is .Some(e) { std.sys.Stdio.eprintln("${e.message} (${e.code})") }
```

- `cluster_info` returns the ID of the cluster and its brokers. With Kafka 4.0 or newer, the list also has brokers that
  are down, with `is_fenced`.
- `broker_settings(.Some(1))` returns all settings of the broker with this `node_id`, and where each value comes from.
  Kafka never shows secret values. `broker_settings(.None)` returns only the values that are for all brokers.
- `change_broker_settings` changes settings of one broker, or of all brokers with `broker: .None`. This needs no
  restart, and the settings stay after a restart. It can take a moment until all brokers use them. A value for one
  broker wins over a value for all. The settings in `reset` lose their value from an earlier call.
- With `.OnlyCheck` after the change, Kafka changes nothing and only says if it would work.
- The result is an error if Kafka refuses the change, for example with 42 for a wrong value or for a setting that only
  the configuration file can change. A mistake in a name is **not** an error: Kafka takes names that it does not know.
- For all brokers, only one of them checks the values. If another one cannot use a value, it only writes this to its log.
- `Broker(31)` means that you may not see the settings. `change_broker_settings` has the 31 in its result. `Broker(5)`
  means that the broker is not there, and each call waits for it until the end of `connection.timeout_ms`.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. You can make the same call again.

### Disk use

- `log_dirs(1)` returns the directories of the broker with this `node_id`, how much space its disks have, and the size of
  each partition there. A broker only knows its own disks. For all of them, call it for each broker of `cluster_info`.
- Each broker with a copy of a partition needs space for it. The sizes are without the index files.
- If a disk is broken, its directory has an `error`, and the other directories still have their values.
- `Broker(31)` means that you may not see this, and `Broker(5)` that the broker is not there.

### Controllers

The controllers keep the metadata of the cluster: its topics, settings, access rules and so on. More than half of them
must work, or the cluster cannot change anything. With an open `kafka.Admin`:

```blood
let quorum = admin.quorum()?
std.sys.Stdio.eprintln("controller ${quorum.leader} is the leader")
let now: i64 = 0
for v in quorum.voters {
    if v.node_id == quorum.leader { now = v.last_caught_up_ms ?? 0 }
}
for v in quorum.voters {
    if v.last_caught_up_ms is .Some(ms) && now - ms < 10_000 { continue }
    std.sys.Stdio.eprintln("controller ${v.node_id} is down or slow")
}
```

- `voters` are the controllers, and `observers` are the servers that only read the metadata, for example the brokers.
- `last_fetch_ms` says when a server last asked for new metadata, and `last_caught_up_ms` when it last had all of it. If
  these times are old, the server is down or slow. They come from the clock of the leader, and for the leader itself,
  they are always now.
- The `hosts` of the config can also be the controllers, for example if all brokers are down.
- `Broker(31)` means that you may not see this. If there is no leader, the call waits for one until the end of
  `connection.timeout_ms`.

### Add and remove controllers

Since Kafka 3.9, the list of voters can change. For example, replace controller 3 because its computer is broken. First
format the disk of the new controller 4, with the ID of your cluster (the `id` of `cluster_info`), and start it:

```sh
kafka-storage.sh format --cluster-id <ID> --config controller.properties --no-initial-controllers
```

Then, with an open `kafka.Admin`:

```blood
let quorum = admin.quorum()?
for old in quorum.voters {
    if old.node_id != 3 { continue }
    if admin.remove_voter(3, old.directory_id ?? "")? is .Some(e) {
        std.sys.Stdio.eprintln("${e.message} (${e.code})")
        return ()
    }
}
for new in quorum.observers {
    if new.node_id != 4 { continue }
    let address = kafka.QuorumListener { name: "CONTROLLER", host: "controller-4", port: 9093 }
    if admin.add_voter(4, new.directory_id ?? "", [address])? is .Some(e) {
        std.sys.Stdio.eprintln("${e.message} (${e.code})")
    }
}
```

- The feature `kraft.version` must be 1. If it is 0, the cluster has a fixed list of voters, and you get the code 35. A
  new cluster has 1 if you format it without `controller.quorum.voters`, and with `--standalone` or
  `--initial-controllers`. Since Kafka 4.1, an old cluster can change: **first** call
  `upgrade_feature("kraft.version", 1)`, and only after that replace the setting `controller.quorum.voters` by
  `controller.quorum.bootstrap.servers` on all servers, and restart them one by one. In the other order, the controllers
  do not find each other.
- `controller.quorum.bootstrap.servers` is in the file of each server, and these functions do not change it. Write all
  controllers there, and update it after a change, so that each server finds the leader, also after a restart.
- Change one voter at a time. Remove a **broken** controller before you add the new one, because it counts as a voter
  that does not work. If the old controller still **works**, add the new one first. Then one controller can fail during
  the change.
- Since Kafka 4.2, controllers can have the setting `controller.quorum.auto.join.enable`. Then a new controller adds
  itself when it starts, so start it after you removed the broken one. A controller that still runs adds itself again
  after you removed it, so first turn the setting off and restart it. Do not stop it before you remove it, unless more
  than half of the voters still work without it.
- The `hosts` of the config can also be the controllers, for example if all brokers are down. Do not mix brokers and
  controllers there.
- `add_voter` returns 7 if the new controller is down, or if it does not have all metadata yet. Wait a moment, and make
  the call again.
- Other codes are 126 (there is a voter with this `node_id`), 127 (there is no such voter, or it is the last one), 42 (an
  address is missing or wrong), and 31 (you may not do this).
- If the call fails with an error like `TimedOut` or `Closed`, or its result has the code 6, 7, 41 or -1, Kafka can have
  made the change. Look if `quorum` has a voter with this `node_id` and this `directory_id`. The codes 126 and 127 after
  a second call are not enough to know it.

### Remove a broker

Kafka remembers a broker that stopped. If it never comes back, remove it:

```blood
if admin.unregister_broker(3)? is .Some(e) { std.sys.Stdio.eprintln("${e.message} (${e.code})") }
```

- First [move its partitions](#move-partitions) to other brokers, and then stop it. **Kafka does not check this.** If a
  partition has copies only on this broker, nobody can use it any more.
- A broker that still runs gets no more work, and comes back after a restart.
- The result is an error if Kafka refuses this, for example with 102 if it does not know the broker, or with 31 if you
  may not do it.
- If the call fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  removed the broker. You can call it again if the broker did not start since then.

### Features of the cluster

The whole cluster must agree on some things, for example on the format of the metadata. Kafka calls these features, and
each one has a level. An update of Kafka does not change the levels. With an open `kafka.Admin`:

```blood
for f in admin.features()? {
    if f.supported is .Some(range) && f.level is .Some(level) && level < range.max {
        std.sys.Stdio.eprintln("${f.name} is at ${level}, and this server can use ${range.max}")
    }
}
if admin.upgrade_feature("group.version", 1, .OnlyCheck)? is .Some(e) {
    std.sys.Stdio.eprintln("${e.message} (${e.code})")
}
```

- `features` asks one server. A level of 0 means that the feature is off.
- Use `upgrade_feature` after all servers have the new version of Kafka and work well. Kafka refuses it with 95 if one
  of them cannot use this level. With `.OnlyCheck`, Kafka changes nothing and only says if it would work.
- **Often there is no way back.** `downgrade_feature` sets a lower level, but Kafka refuses this if it would lose
  metadata. So after an upgrade of `metadata.version`, you often cannot go back to the older version of Kafka.
- `31` means that you may not change the features. Everybody can see them.
- `kraft.version` never goes back. Kafka 3.9 and 4.0 return no error for a change of it, but they do not make it. Newer
  versions can upgrade it, and refuse the way back with 95.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. You can make the same call again.

### Log levels

If a broker has a problem, it can write more to its log for some time. With an open `kafka.Admin`:

```blood
let more = kafka.LogChange { broker: 1, set: [("kafka.server.KafkaApis", .Debug)] }
if admin.change_log_levels(more)? is .Some(e) { std.sys.Stdio.eprintln("${e.message} (${e.code})") }
for l in admin.log_levels(1)? {
    if l.level == .Debug || l.level == .Trace { std.sys.Stdio.eprintln("${l.name} writes very much") }
}
```

- `log_levels(1)` returns all loggers of the broker with this `node_id`, and their level. `root` is above all others.
- `change_log_levels` works at once, but only for this broker, and only until it restarts. For all brokers, call it for
  each broker of `cluster_info`.
- `Debug` and `Trace` can write very much and fill the disk. **Set the old level again** when you are ready.
- A logger without its own level has the one of the next logger above it, so a change of `kafka` also changes many
  others. `log_levels` does not say which loggers have their own level.
- A logger in `reset` loses its own level and has the one of the next logger above it. This is not always the level from
  the configuration file.
- Kafka refuses a logger that the broker does not have, with the code 40. It makes some loggers only when it needs them.
- With `.OnlyCheck` after the change, Kafka changes nothing and only says if it would work.
- `Broker(31)` and `Broker(5)` mean the same as for the settings. If a change fails with an error like `TimedOut` or
  `Closed`, or its result has the code -1, Kafka can have made it. You can make the same call again.

## Move partitions

A new broker gets no old partitions by itself, and before you remove a broker, its partitions must go away. With an open
`kafka.Admin`:

```blood
let moves = [
    kafka.PartitionMove { topic: "orders", partition: 0, brokers: .Some([3, 1]) },
    kafka.PartitionMove { topic: "orders", partition: 1, brokers: .Some([1, 3]) },
]
for r in admin.move_partitions(moves)? {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.topic} ${r.partition}: ${e.message} (${e.code})") }
}
for m in admin.running_moves()? {
    std.sys.Stdio.eprintln("${m.topic} ${m.partition}: to ${m.adding}, away from ${m.removing}")
}
// Later, when all moves are ready.
for r in admin.elect_leaders([("orders", 0), ("orders", 1)])? {
    // 84: the preferred broker is the leader already.
    if r.error is .Some(e) && e.code != 84 { std.sys.Stdio.eprintln("${r.topic} ${r.partition}: code ${e.code}") }
}
```

- `brokers` has the `node_id` of each broker that must have a copy, and the first one is the preferred leader. With
  another number of brokers, you change the number of copies. `Admin.cluster_info` lists the brokers, and
  `Admin.metadata` says where the partitions are now.
- `move_partitions` only starts the moves. They are ready when `running_moves` does not list them any more. Producers
  and consumers can work during this time. With `.None` for `brokers`, a running move stops, and the partition goes
  back. **Stop a running move before you start another one for the same partition**, because Kafka can mix the two.
- If the leader keeps its copy, it stays the leader after a move, also if it is not the first broker any more.
- `elect_leaders` makes the preferred broker the leader, also after a broker was down. By default, Kafka does this
  itself after some minutes. **With `.Unclean` it can lose records**, so use that only if a partition has no leader and
  the brokers with all records do not come back.
- Kafka copies as fast as it can. To leave time for the clients, set the limits `leader.replication.throttled.rate` and
  `follower.replication.throttled.rate` (bytes for each second) for each broker, and
  `leader.replication.throttled.replicas` and `follower.replication.throttled.replicas` (`*` for all) for the topic,
  and reset them after the move. Before Kafka 4.0, the two rates do nothing with `broker: .None`.
- If a call fails with an error like `TimedOut` or `Closed`, or a result has the code 7, 41 or -1, Kafka can have done
  the work. You can make the same call again. Then the codes 85 (no move to stop) and 84 can mean that the first call
  worked.

## Find open transactions

Consumers with `ReadCommitted`, which is the default, do not get the records after an open transaction. If a consumer
waits but the topic has new records, an open transaction can be the reason. With an open `kafka.Admin`:

```blood
for t in admin.transactions()? { std.sys.Stdio.eprintln("${t.id}: ${t.state}") }
for d in admin.describe_transactions(["billing-1"])? {
    std.sys.Stdio.eprintln("${d.id}: ${d.state}, partitions ${d.topics}, error ${d.error}")
}
// Who blocks the consumers of this topic?
for t in admin.open_transactions(["orders"])? {
    std.sys.Stdio.eprintln("partition ${t.partition}: open since offset ${t.first_offset}, producer ${t.producer_id}")
}
// These never end by themselves.
for t in admin.hanging_transactions(["orders"])? {
    if admin.abort_transaction(t)? { std.sys.Stdio.eprintln("partition ${t.partition}: the consumers can continue") }
}
```

- `transactions` lists all transactional IDs, also those without an open transaction. `describe_transactions` says since
  when a transaction is open, in which partitions, and after what time Kafka aborts it.
- `open_transactions` asks the leaders of the partitions. Most open transactions are healthy, and end soon. To end the
  one of a program that is gone, open a new `Producer` with the same `transactional_id`, or wait for its time limit.
- `hanging_transactions` returns only those that no coordinator knows any more, so they never end. This is rare, and
  comes from errors in old versions of Kafka or of a client. The last records must be older than 15 minutes. If
  `transaction.max.timeout.ms` of your brokers is larger, give this value as the second argument.
- **You must be allowed to describe all transactional IDs**, else `hanging_transactions` usually fails with `Broker(53)`.
  But if a rule hides only some IDs from you, for example all with the same prefix, Kafka does not say it, and the
  result can have a healthy transaction. It also needs the permission to describe the topic `__transaction_state`.
- **Use `abort_transaction` only for a transaction from `hanging_transactions`.** If a transaction is healthy, its
  records until now are lost, but Kafka can still commit the later ones. It needs `Alter` for the cluster.
- `abort_transaction` first looks if exactly this transaction is still open, and returns `false` if not. If it fails with
  an error like `TimedOut` or `Closed`, or with a code like 7, 20 or -1, Kafka can have done the work, and you can make
  the same call again.

## Limits for clients

Limits (quotas) stop one client from using all of a broker. With an open `kafka.Admin`:

```blood
let change = kafka.QuotaChange {
    target: .UserAndClient(.Name("billing"), .Default),
    set: [("producer_byte_rate", 1_000_000.0)],
    reset: ["consumer_byte_rate"],
}
for r in admin.change_quotas([change])? {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.target}: ${e.message} (${e.code})") }
}
// All limits for this user, with and without a client ID.
for q in admin.quotas(kafka.QuotaFilter { user: .Some(.Name("billing")) })? {
    for (name, value) in q.limits { std.sys.Stdio.eprintln("${q.target}: ${name} = ${value}") }
}
```

- A limit is for a `User`, a `Client` (the `client_id`), a `UserAndClient` or an `Ip`. All clients that fit share it.
  With `.Default` instead of a name, it is for everybody without a limit of their own, and each of them has it alone.
- If more than one limit fits, Kafka uses only one: first those for the user, then those for only the `client_id`. The
  comment of `QuotaTarget` has the full order.
- The limits are `producer_byte_rate` and `consumer_byte_rate` (bytes for each second), `request_percentage` (100 is one
  thread of the broker), `controller_mutation_rate` (partitions for each second that are created or deleted), and, only
  for an `Ip`, `connection_creation_rate`.
- Each broker counts for itself, so a client of two brokers can have twice as much. Only `controller_mutation_rate` is
  for the whole cluster.
- Each target has its own result. If one of its changes is wrong, Kafka makes none of them, for example with the code 42
  for a wrong name or value. With `.OnlyCheck` after the changes, Kafka changes nothing and only says if it would work.
- A client over its limit gets no error. Kafka tells it how long to wait, and does not read its next request before
  that. This client then waits before it sends, and asks another broker if it can. If the wait is longer than
  `connection.timeout_ms`, calls fail with `TimedOut`, so do not set very small limits. `Consumer.poll` does not fail:
  it reads only from the other brokers, or returns no records. In this time, a client can open one more connection, for
  small questions like the one for a new leader, and for the requests of a consumer to its group. Without it, Kafka
  could remove the consumer, because its heartbeats are late.
- Two limits are different. Over the `controller_mutation_rate`, the client waits too, but Kafka also does not create or
  delete the topic or the partitions, and the result has the code 89. Try it again later. Over the
  `connection_creation_rate`, Kafka closes the new connection after some time.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. You can make the same call again.

## Metrics of clients

With an open `kafka.Admin`, you can say which metrics Kafka asks from its clients, for example how long their requests
take. A subscription says which clients send which metrics:

```blood
let set = [("metrics", "org.apache.kafka.producer."), ("interval.ms", "60000"), ("match", "client_id=billing.*")]
let billing = kafka.MetricsChange { subscription: "billing", set: set.to_vec() }
if admin.change_metrics_subscription(billing)? is .Some(e) { std.sys.Stdio.eprintln("${e.message} (${e.code})") }
for name in admin.metrics_subscriptions()? {
    for s in admin.metrics_subscription(name)? {
        if s.is_own { std.sys.Stdio.eprintln("${name}: ${s.name} = ${s.value ?? "?"}") }
    }
}
```

- This library does not send such metrics itself, but for example the Java clients do. The brokers need a plugin that
  takes the metrics. Without it, you can save a subscription, but no client sends anything.
- `metrics` has the starts of the names, with commas between them. `*` means all. Without `metrics`, the clients send
  nothing for this subscription.
- `interval.ms` is from 100 to 3600000. The default is 300000 (5 minutes). Kafka also saves a time over 5 minutes,
  but then the clients still send every 5 minutes.
- `match` has regular expressions for the clients, with commas between them. Each one must fit the whole value, for
  example the whole `client_id`, and a client must fit all of them. Use each name only one time: if not, Kafka refuses
  the change or only uses the last one. Without `match`, all clients send the metrics.
- `metrics_subscription` also returns the defaults with Kafka 4.1 or newer (without `is_own`), but not with an older one.
- To delete a subscription, use `reset: ["metrics", "interval.ms", "match"]`.
- The result is an error if Kafka refuses the change, for example with 42 for an unknown setting or an interval that is
  too short or too long, and 40 for a wrong `match`. With `.OnlyCheck` after the change, Kafka changes nothing and only
  says if it would work.
- The code 31 means that you may not do this, and 42 is also for an empty name. `metrics_subscriptions` and
  `metrics_subscription` fail with them, and `change_metrics_subscription` has them in its result.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. You can make the same call again.

## Passwords of users

For logins with SCRAM, Kafka itself keeps the users. With an open `kafka.Admin`:

```blood
let billing = kafka.NewScramPassword { user: "billing", password: std.Redacted.new(move password) }
let old = kafka.OldScramPassword { user: "reports", mechanism: .Sha256 }
let results = admin.set_scram_passwords([billing])?
for r in admin.delete_scram_passwords([old])? { results.push(r.clone()) }
for r in results {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.user}: ${e.message} (${e.code})") }
}
for p in admin.scram_passwords()? { std.sys.Stdio.eprintln("${p.user}: ${p.mechanism}, ${p.rounds} rounds") }
```

- **Set passwords only with TLS.** The password itself is not sent, but somebody who can read the request can log in as
  the user.
- `set_scram_passwords` makes a new user, or replaces the password of a user. The mechanism is `.Sha512` if you do not
  say something else, and a user can have one password for each mechanism.
- Each user can be there only one time in a call. For both mechanisms, make two calls. Each user has its own result, for
  example with the code 91 if you delete a password that does not exist.
- After a delete, nobody can log in with the password, but open connections can still work until their next login. A
  password for the other mechanism stays, so look at `scram_passwords` to delete all of a user. The access rules stay
  too.
- It can take a moment until all brokers know a change.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. You can make the same call again, but a second delete can have the code 91.

## Access rules

If the brokers have an authorizer, access rules (ACLs) say who can do what:

```blood
let rules = [
    kafka.AccessRule { kind: .Topic, name: "orders", user: "User:billing", operation: .Read },
    // All groups with a name that starts with "billing-".
    kafka.AccessRule { kind: .Group, name: "billing-", name_type: .Prefix, user: "User:billing", operation: .Read },
]
for r in admin.add_access_rules(rules)? {
    if r.error is .Some(e) { std.sys.Stdio.eprintln("${r.rule.name}: ${e.message} (${e.code})") }
}

// All rules that Kafka uses for the topic, also those for "*" and for a prefix.
let of_topic = admin.access_rules(kafka.AccessFilter { kind: .Some(.Topic), name: .Some("orders") })?
for r in of_topic { std.sys.Stdio.eprintln("${r.access} ${r.operation} for ${r.user} from ${r.host}") }

for r in admin.delete_access_rules(rules)? {
    if r.error is .Some(e) {
        // The user can still have access.
        std.sys.Stdio.eprintln("${r.rule.name}: ${e.message} (${e.code})")
    } else if !r.existed {
        std.sys.Stdio.eprintln("there was no such rule for ${r.rule.name}")
    }
}
```

- A consumer needs `Read` for its topics and its group. A producer needs `Write` for its topics, and for its
  transactional ID if it has one.
- `.Deny` is stronger than `.Allow`. Without a rule, only super users have access, but the brokers can have another
  default.
- `delete_access_rules` deletes only exactly the same rules. Look at `error` and at `existed`: if there is an error, or
  if `existed` is false, the user can still have access.
- If a change fails with an error like `TimedOut` or `Closed`, or its result has the code 7, 41 or -1, Kafka can have
  made it. Make the same call again: Kafka never has a rule two times. But after a second delete, `existed` can be
  false.
- The code 54 means that the brokers have no authorizer, and 31 that you may not see or change the rules. `access_rules`
  fails with `Broker(54)` or `Broker(31)`. The other two functions have the code in the `error` of each result.
- It can take a moment until all brokers know a change.

## Monitoring

`producer.stats()`, `queue.stats()` and `consumer.stats()` (also of a `ShareConsumer`) return counters. They start at 0
with `open` and only grow, except `used_bytes`, so you can give them to your monitoring from time to time. They do not
ask Kafka.
`admin.stats()` returns only the numbers of the network.

```blood
let s = producer.stats()
std.sys.Stdio.eprintln("${s.records} stored, ${s.failed_records} failed, ${s.retries} new tries")
std.sys.Stdio.eprintln("${s.records / std.num.max(s.batches, 1)} records in each batch")
```

- For the producer, look at `failed_records` and `retries`. If `records` is not much more than `batches`, give more
  records to each `send`, or use a `SendQueue`.
- Any task can call `queue.stats()`. If `used_bytes` is often near `max_bytes`, Kafka is slower than your tasks.
- For the consumer, look at `problems`, and at `lag()` of each partition in `consumer.partitions()`.
- For a `ShareConsumer`, look at `released`, `rejected` and `problems`. If `records` grows much faster than `accepted`,
  the group gets many records again.
- `network` has the connections, the requests and the bytes. Many new `connections` mean that brokers or the
  network have problems. But a client that is quiet for `connection.max_idle_ms`, by default 3 minutes, also opens
  new ones. If `throttle_ms` grows, the client is over a limit, see [Limits for clients](#limits-for-clients).

## TLS and login

`ProducerConfig`, `ConsumerConfig`, `ShareConsumerConfig` and `AdminConfig` have a `connection`:

```blood
connection: kafka.Config {
    tls: .Some(kafka.Tls.system()?),
    login: .Some(kafka.Login {
        mechanism: .ScramSha512,
        username: "alice",
        password: std.Redacted.new("alice-secret"),
    }),
},
```

`Tls.system` trusts the certificates of the operating system, and `main` then also needs
`std.sys.TlsRoots`. For your own certificates, use `Tls.from_pem`.

Kafka can end each login after some time (`connections.max.reauth.ms`). If this time is almost over, the client logs in
again on the same connection before its next request. If this is not possible, it opens a new connection.

With OAUTHBEARER, the password is a token from another service. Your program gets the token, for example with an HTTP
request:

```blood
login: .Some(kafka.Login { mechanism: .OAuthBearer, password: std.Redacted.new(token) }),
```

- A token is only good for some time. Get a new one before 80% of this time is over, and give it to each client:
  `consumer.set_login(login)`. This sends nothing. The open connections use it for their next login.
- `Consumer`, `ShareConsumer`, `Producer`, `SendQueue`, `Admin` and `Connection` have `set_login`. It also works for a
  new password, but not for a client that was opened without a login.
- After the end of the token, requests fail with `Broker(58)` until the client has a new one. A `Connection` is not
  usable after this error, so connect again.
- Some services need more names and values, for example `logicalCluster`. Put them in `extensions`.

## More control

`Connection` is one connection to one broker, with the requests `metadata`, `produce` and `fetch`.
Use it with `BatchBuilder` and `RecordSet`, for example to use your own offsets without a `Consumer`. The
comments in the code describe all types: `blood map 'kafka.*' --docs`.

## Tests

```sh
blood pkg fetch
blood test
broker-tests/run.sh
```

`broker-tests/run.sh` starts two Kafka brokers in Docker, and also compares this client with the Java
tools. There are two more programs, which CI does not run:

- `broker-tests/run.sh long 30` works for 30 minutes while the brokers restart and die, and finds lost
  records, copies, a wrong order and growing memory. It needs Kafka 4. Consumers that share a group can
  get copies, because Kafka moves their partitions.
- `broker-tests/run.sh speed` measures the producer and the consumer. With 1 million records of 100 bytes
  and 10,000 records for each `send`, both were at least as fast as the Java tools of Kafka 4.4.0 on the
  same computer. One record for each `Producer.send` is slow, because each call waits for Kafka. With
  `SendQueue.push`, single records were almost as fast as 10,000 records for each `send`.

## Licence

[MIT](LICENSE). The design comes from [kafkang](https://github.com/oneslash/rs-kafka), a Kafka client
in Rust.
