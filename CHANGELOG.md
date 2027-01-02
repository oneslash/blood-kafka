# Changelog

All important changes for users of this library. The format comes from [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

Before version 1.0, a new minor version (0.x) can change the public API.

## [Unreleased]

### Added

- **Logins with a token (OAUTHBEARER):** `Login` has the mechanism `.OAuthBearer` and `extensions`. All clients and `Connection` have `set_login`, so a new token or password needs no new client, and the open connections keep working. See "TLS and login" in the README.
- **Add and remove controllers:** `Admin.add_voter` makes a controller a voter of the cluster, and `Admin.remove_voter` removes one, for example because its computer is broken. This needs Kafka 3.9 or newer. See "Add and remove controllers" in the README.
- **Consumer groups with Kafka 3:** `ConsumerConfig.share_partitions` also works with Kafka 3.8 and 3.9, and with a Kafka 4 cluster where the new group protocol is turned off. Before, `open` failed there. Your code does not change, but these clusters stop all consumers of a group for a moment if one comes or goes. Java consumers with default settings can be in the same group. See "Share the partitions of a group" in the README.
- **More than 1 MB for one partition in one `send`:** the records now go in more than one batch, one after the other and in order. Before, they were one batch, and Kafka refused it with `Broker(10)`. `ProducerConfig.max_batch_bytes` sets the limit (before compression, by default 1,000,000), also for `SendQueue`.
- **Restart a consumer without a change of the group** (`group.instance.id`, KIP-345): with `ConsumerConfig.instance_id`, Kafka keeps the partitions of a consumer that closes, and the consumer gets them back if it opens again in time. `Consumer.close_and_leave` gives them to the other consumers at once. `ConsumerConfig.session_timeout_ms` sets the time for the old group protocol. See "Restart a consumer without a change of the group" in the README.
- **Read on while the group changes, also with Kafka 3** (`CooperativeStickyAssignor`, KIP-429): with `ConsumerConfig.assignors: [.CooperativeSticky]`, the consumers of the old group protocol keep their partitions if one comes or goes, and only the partitions that move stop. The default stays `[.Range]`. Java consumers with the same setting can be in the group. To change a running group, see "Read on while the group changes" in the README.
- **See which partitions a consumer got, gave back or lost:** `Consumer.take_changes` returns what changed since the last call, so a program can keep something for each partition, for example a count. Java has a `ConsumerRebalanceListener` for this. See "Keep something for each partition" in the README.
- **Remove a consumer with an `instance_id` from its group:** `Admin.remove_members` gives its partitions to the other consumers at once, if it does not come back after a crash or after `close`. Without this, they wait until the session timeout ends.
- **Pause a partition:** after `Consumer.pause`, `poll` does not read this partition until `Consumer.resume`. The other partitions go on, and the consumer stays in its group. `ConsumerPartition` has the new field `is_paused`. See "Pause a partition" in the README.
- **Read from a broker near you:** with `ConsumerConfig.rack` (`client.rack` in Java), a consumer reads from a broker in the same data center and not from the leader. `ConsumerPartition` has the new field `reads_from`, and `FetchPartition` has `preferred_replica`. See "Read from a broker near you" in the README.
- **The newer transactions of Kafka 4** (KIP-890, `transaction.version` 2): a producer with a `transactional_id` uses them if the brokers have them. Each transaction has its own epoch, so a late request can never come into the next transaction, and a small transaction needs fewer requests. If you cannot know if Kafka did a `commit`, `abort` can now solve this: if it works, Kafka did not do the commit and never will. With Kafka 3, or with a lower level of the feature, nothing changes. See "Send in a transaction" in the README.
- **Smaller requests for consumers with many partitions** (fetch sessions, KIP-227): each broker remembers which partitions a consumer reads, so `poll` sends only the changes, and the broker leaves out the partitions without news. In a test with 40 partitions and no new records, the requests of one `poll` need 102 bytes and not 1,458. Your code does not change. `Connection.fetch` works as before, without a session.

### Changed

- Since Kafka 4.0.1, `Producer.commit` can fail with `Broker(48)` and not with `Broker(47)` or `Broker(90)` if the transaction was open for longer than `transaction_timeout_ms`. Then `abort` works, and the producer can go on.
- `Producer.send` returns one result for each batch, so a partition can have more than one result. Before, each partition had exactly one. This is different only for calls with more than about 1 MB for one partition. If you compress the records, such a call worked before in one batch if this was small enough after compression. To keep that, set a larger `max_batch_bytes`. If a batch fails, the next ones of its partition are not sent, and their records are in the same result.
- A `Login` with PLAIN or SCRAM that has no user name, or a zero byte in the user name or the password, fails with `InvalidInput` before the first connection. Before, an empty user name was `Broker(58)`.
- **The client logs in again on the same connection** (KIP-368) if the brokers end each login after some time (`connections.max.reauth.ms`). Before, it opened a new connection each time, and a `ShareConsumer` lost the records that the program worked on: `commit` failed with `Closed`, and other consumers got them again. This also works for a `Connection` that you use without the other clients.
- `Admin.set_group_offsets` and `Admin.delete_group_offsets` do not send a change again after `Broker(16)`. Before, a new try could replace or delete an offset that a consumer saved after the first one. Now you get this error if the group moves to another broker at this moment.
- `Admin.delete_records` with `offset: .None` does not send the request again after an answer from the leader. Before, a new try could also delete records that came later. Now you can get `Broker(6)` if the leader moves at this moment. With an offset, there is still a new try, but not if somebody deleted the topic and created it again. If the new try fails, you get an error that says that Kafka can have deleted the records. Before, you could get for example `Broker(1)`.

### Fixed

- **A topic that is only some moments old:** `Producer.send`, `SendQueue` and `open` of `Consumer` and `ShareConsumer` try again for up to 5 seconds if Kafka says that a topic does not exist. Before, they failed at once with `Broker(3)` if they asked a broker that did not know the new topic yet. So for a wrong name, the error comes later now.
- **`Producer.commit` and `commit_with_offsets`:** if Kafka can have done the commit, a later error like `Broker(53)` does not hide this any more: you get the error after which Kafka can have the commit, and `abort` fails. This is now also so after the codes 48, 49 and 90, which Kafka can send after it saved the commit. The docs of `commit` list all these codes.
- **`ShareConsumer.commit` and `release`:** if they fail and Kafka can have the results of a first try, you get the error of this try. Before, a later try could replace it with `Broker(121)`, which says that Kafka did not take the results.
- `Producer.send` in a transaction and the functions of `Admin` that change topics fail with `Malformed` if an answer of Kafka has a partition two times, or two different results for a topic. Before, they did not see this.
- The docs of all changes of `Admin` list the codes after which Kafka can have made the change.
- **Groups that Kafka 4 does not change to the new protocol:** a consumer with `share_partitions` now joins them with the old protocol. Before, `open` and `poll` failed with `Broker(69)`.
- **Errors of `send`:** the docs of `SendResult.offset` say after which errors Kafka can have the records, for example after `Broker(-1)`. Before, they named only errors like `Closed` and `TimedOut`, so a program could send the same records again after another code.
- `send` and `SendQueue` refuse an answer that has the same partition two times with `Malformed`. Before, they used the first result.
- **Controllers as `hosts`:** if the `hosts` of an `Admin` are controllers, a change like `Admin.unregister_broker` now goes to the active controller. Before, it could go to another one, which refuses it each time.

## [0.5.0] - 2027-01-01

Needs Blood 0.0.28.

### Added

- **Share groups:** `ShareConsumer` reads as a member of a share group. Kafka gives it single records and not partitions, so more consumers than partitions can work at the same time, as with a queue. `acknowledge` says for each record if it is done, if another consumer must try it again, or if nobody can use it. `commit` sends these results to Kafka, and `renew` keeps the records longer. This needs Kafka 4.2 or newer, or 4.1 with share groups turned on. See "Share groups" in the README. ([#63](https://github.com/oneslash/blood-kafka/pull/63))
- **Offsets of share groups:** `Admin.share_group_offsets` says how far a share group is and how much is left, `Admin.set_share_group_offsets` makes it read from another place, and `Admin.delete_share_group_offsets` forgets topics. `Admin.describe_groups` also works for share groups. This needs Kafka 4.1 or newer, and `set_share_group_offsets` needs 4.2. See "Offsets of a share group" in the README. ([#64](https://github.com/oneslash/blood-kafka/pull/64))
- **Passwords of users:** `Admin.scram_passwords` lists the SCRAM passwords of users (without the password itself), `Admin.set_scram_passwords` sets passwords, also for new users, and `Admin.delete_scram_passwords` deletes them. See "Passwords of users" in the README. ([#48](https://github.com/oneslash/blood-kafka/pull/48))
- **Moves of partitions:** `Admin.move_partitions` moves partitions to other brokers and changes the number of copies, and `Admin.running_moves` lists the moves that are not ready. `Admin.elect_leaders` makes the preferred brokers the leaders again. See "Move partitions" in the README. ([#49](https://github.com/oneslash/blood-kafka/pull/49))
- **Open transactions:** `Admin.transactions` lists the transactions, `Admin.describe_transactions` explains them, and `Admin.open_transactions` finds those that are open in a topic. `Admin.hanging_transactions` finds those that never end and block consumers, and `Admin.abort_transaction` ends one. See "Find open transactions" in the README. ([#50](https://github.com/oneslash/blood-kafka/pull/50))
- **Disk use:** `Admin.log_dirs` returns the directories of a broker, how much space its disks have, and the size of each partition. See "Disk use" in the README. ([#54](https://github.com/oneslash/blood-kafka/pull/54))
- **Log levels:** `Admin.log_levels` reads how much each part of a broker writes to its log, and `Admin.change_log_levels` changes it until the broker restarts. See "Log levels" in the README. ([#59](https://github.com/oneslash/blood-kafka/pull/59))
- **Settings of groups:** `Admin.group_settings` reads the settings of a group, for example how long Kafka waits for a consumer that does not answer, and `Admin.change_group_settings` changes them. This needs Kafka 4.0 or newer. See "Settings of a group" in the README. ([#60](https://github.com/oneslash/blood-kafka/pull/60))
- **Metrics of clients:** `Admin.change_metrics_subscription` says which metrics Kafka asks from its clients, for example from Java clients. `Admin.metrics_subscriptions` lists these subscriptions, and `Admin.metrics_subscription` reads one. This library does not send such metrics itself. See "Metrics of clients" in the README. ([#61](https://github.com/oneslash/blood-kafka/pull/61))
- **Controllers and old brokers:** `Admin.quorum` shows the controllers of the cluster, which one is the leader, and how far each server has read the metadata. `Admin.unregister_broker` removes a broker that never comes back. See "Controllers" and "Remove a broker" in the README. ([#65](https://github.com/oneslash/blood-kafka/pull/65))
- **Features of the cluster:** `Admin.features` shows which features the cluster uses, for example `metadata.version`, and what its software can use. `Admin.upgrade_feature` and `Admin.downgrade_feature` change them, for example after an update of Kafka. See "Features of the cluster" in the README. ([#66](https://github.com/oneslash/blood-kafka/pull/66))
- `Config.max_idle_ms`: a `Producer`, a `Consumer` and an `Admin` open a new connection if the old one was idle for this time, by default 3 minutes. Before, a broker or a firewall could close an idle connection at the moment of a change. Then the call failed with `Closed` or `TimedOut`, and nobody knew if Kafka made the change. Less than 1000 is `InvalidInput`. ([#53](https://github.com/oneslash/blood-kafka/pull/53))
- **Waits because of a limit (quota):** if Kafka tells a client to wait, the client does this before its next request, or asks another broker. Before, it sent the request at once and got no answer in this time, so a call could fail with `TimedOut` too early, and after a change nobody knew if Kafka made it. `Consumer.poll` reads from the other brokers in this time. For small questions and for the requests to its group, a client can open one more connection, so heartbeats are not late. `NetworkStats.throttle_ms` is the sum of these times. ([#57](https://github.com/oneslash/blood-kafka/pull/57))
- `PartitionMetadata.leader_epoch` is larger after each change of the leader of a partition. ([#50](https://github.com/oneslash/blood-kafka/pull/50))

### Changed

- `Error` has a new case, `LostRecords`. If your code has a `match` for all errors, add this case. ([#62](https://github.com/oneslash/blood-kafka/pull/62))
- `FetchPartition` is not `Copy` any more. ([#62](https://github.com/oneslash/blood-kafka/pull/62))

### Fixed

- **Lost records:** Kafka can lose records, for example if a disk breaks, or if a broker without the newest records had to become the leader. Before, a consumer that already read them continued at its old offset and skipped the new records with the lost offsets, without an error. Now `Consumer.poll` fails one time with the new error `LostRecords`, and then continues at the first lost offset. `Consumer.commit` and `Producer.commit_with_offsets` save what the next consumer needs to find this too. In the API for single requests, `FetchPartitionRequest` has `last_epoch` and `leader_epoch`, and `FetchPartition` has `diverging`. ([#62](https://github.com/oneslash/blood-kafka/pull/62))
- A consumer does not go back to an old leader if a broker answers with old metadata. ([#62](https://github.com/oneslash/blood-kafka/pull/62))
- If Kafka gives an error code and then no broker answers until the time limit, the functions of `Admin` return this code. Before, it could fail with `TimedOut`, for example after a change of the settings of a broker that is down. This looked as if Kafka could have made the change. ([#51](https://github.com/oneslash/blood-kafka/pull/51))
- The same for `Producer.send` while it gets the metadata and the producer ID, for `Consumer.open` while it waits for the group, and for `Consumer.keep_alive`. For example, `Broker(14)` is not replaced by a later `TimedOut`. After `Consumer.commit`, the last error is still the result, because Kafka can have saved the offsets. ([#58](https://github.com/oneslash/blood-kafka/pull/58))
- `Admin.delete_groups` sends the request for a group only one time. Before, there was a new try after `Broker(14)` and `Broker(16)`, although Kafka can already have deleted the group, or the offsets of a share group. Now you get this error, and you can call it again. ([#52](https://github.com/oneslash/blood-kafka/pull/52), [#64](https://github.com/oneslash/blood-kafka/pull/64))
- `Admin.set_group_offsets` and `Admin.delete_group_offsets`: if a group moves, Kafka can have made the change (`Broker(16)`). If Kafka refuses the new try, for example with `Broker(30)`, this does not replace the result any more. It looked as if nothing changed. ([#52](https://github.com/oneslash/blood-kafka/pull/52), [#64](https://github.com/oneslash/blood-kafka/pull/64))
- If an answer for `Consumer.poll` has a partition that is wrong or is there two times, the consumer uses nothing of this answer, and the next `poll` reads the records again. Before, it could use a part of it. `Metadata.decode` also refuses an answer that has a topic or a partition two times. ([#56](https://github.com/oneslash/blood-kafka/pull/56))
- A wrong answer with a very long name, for example of a topic with many partitions, could need far too much memory. Now the client refuses it if a name or a text is longer than Kafka allows (32767 bytes), or if the copies of the names need more than 100 MiB and more than 50 times the size of the answer. ([#55](https://github.com/oneslash/blood-kafka/pull/55))

## [0.4.0] - 2026-12-31

Needs Blood 0.0.28.

### Added

- **Consumer groups:** with `ConsumerConfig.share_partitions`, Kafka shares the partitions between the consumers of a group, and moves them if a consumer comes or goes. This needs Kafka 4.0 or newer. `Consumer.keep_alive` is for programs that need long for their records. See "Share the partitions of a group" in the README. ([#27](https://github.com/oneslash/blood-kafka/pull/27), [#28](https://github.com/oneslash/blood-kafka/pull/28))
- **Send in the background:** `SendQueue` takes single records from many tasks, and sends them together. `push` does not wait for Kafka, `send` returns the partition and the offset, and `flush` waits for all records before it. See "Send in the background" in the README. ([#30](https://github.com/oneslash/blood-kafka/pull/30))
- **Transactions:** with `ProducerConfig.transactional_id`, consumers get all records between two calls of `Producer.commit`, or none of them. `Producer.abort` drops them. See "Send in a transaction" in the README. ([#32](https://github.com/oneslash/blood-kafka/pull/32))
- **Exactly once:** `Producer.commit_with_offsets` saves the position of a consumer in the transaction with the results. See "Read, process and write exactly once" in the README. ([#33](https://github.com/oneslash/blood-kafka/pull/33))
- **Topics:** `Admin` creates and deletes topics, adds partitions, and reads and changes the settings of topics. `Admin.stats` counts its connections, requests and bytes. See "Create and delete topics" in the README. ([#35](https://github.com/oneslash/blood-kafka/pull/35), [#36](https://github.com/oneslash/blood-kafka/pull/36))
- **Groups:** `Admin.groups` lists all groups, `Admin.describe_groups` returns the members of a group with their partitions, and `Admin.delete_groups` deletes groups with their saved offsets. See "List and delete groups" in the README. ([#37](https://github.com/oneslash/blood-kafka/pull/37), [#40](https://github.com/oneslash/blood-kafka/pull/40))
- **Offsets of groups:** `Admin.group_offsets` returns the saved offsets of a group, and `Admin.set_group_offsets` changes them, for example to read records again. `Admin.delete_group_offsets` deletes the offsets of topics that the group does not read any more. `Admin.find_offsets` returns the first offsets of topics, the last ones, or those at a time. See "List and delete groups" in the README. ([#41](https://github.com/oneslash/blood-kafka/pull/41), [#42](https://github.com/oneslash/blood-kafka/pull/42), [#43](https://github.com/oneslash/blood-kafka/pull/43))
- **Access rules:** `Admin.access_rules` lists the access rules (ACLs) of Kafka, `Admin.add_access_rules` adds some, and `Admin.delete_access_rules` deletes them. See "Access rules" in the README. ([#44](https://github.com/oneslash/blood-kafka/pull/44))
- **Brokers:** `Admin.cluster_info` lists the brokers of the cluster. `Admin.broker_settings` reads the settings of a broker, and `Admin.change_broker_settings` changes them for one broker or for all. See "Brokers and their settings" in the README. ([#45](https://github.com/oneslash/blood-kafka/pull/45))
- **Limits for clients:** `Admin.quotas` lists the limits (quotas) of users, client IDs and IP addresses, and `Admin.change_quotas` changes them. See "Limits for clients" in the README. ([#46](https://github.com/oneslash/blood-kafka/pull/46))
- **Delete old records:** `Admin.delete_records` deletes all records of a partition before an offset. See "Create and delete topics" in the README. ([#38](https://github.com/oneslash/blood-kafka/pull/38))
- **Monitoring:** `Producer.stats`, `SendQueue.stats` and `Consumer.stats` return counters for records, bytes, new tries, problems and connections. See "Monitoring" in the README. ([#34](https://github.com/oneslash/blood-kafka/pull/34))
- `Consumer.seek_to_last_commit` goes back to the last commit, to read the same records again. ([#33](https://github.com/oneslash/blood-kafka/pull/33))
- `PartitionMetadata.replicas` and `PartitionMetadata.in_sync` are the brokers with a copy of a partition. ([#36](https://github.com/oneslash/blood-kafka/pull/36))
- `Metadata.controller` is a broker for changes of topics. ([#35](https://github.com/oneslash/blood-kafka/pull/35))
- You can read the `topic`, `key` and `value` of a `ProducerRecord`. ([#30](https://github.com/oneslash/blood-kafka/pull/30))
- **Start from a time:** `Start.Time` starts at the first record with this time or a later one. `Consumer.seek_all` moves all partitions to the start, to the end or to a time, also if the group has saved offsets. ([#31](https://github.com/oneslash/blood-kafka/pull/31))
- `Consumer.partitions` returns the partitions of a consumer with their position, their end and the lag. ([#31](https://github.com/oneslash/blood-kafka/pull/31))
- `ProducerRecord.partition` and `ProducerRecord.timestamp` choose the partition and the time of a record. ([#31](https://github.com/oneslash/blood-kafka/pull/31))
- `FetchPartition.last_stable_offset` is the first offset of the oldest open transaction. ([#31](https://github.com/oneslash/blood-kafka/pull/31))
- `ConsumerConfig.isolation` says if the consumer gets the records of open and aborted transactions. ([#26](https://github.com/oneslash/blood-kafka/pull/26))

### Changed

- With `isolation: .ReadCommitted`, which is the default, a consumer waits for the saved offsets that are in an open transaction. Before, it started at the older offset. If the transaction is open for longer than `connection.timeout_ms`, `Consumer.open` or `Consumer.poll` fails with `Broker(88)`. ([#33](https://github.com/oneslash/blood-kafka/pull/33))
- `PartitionMetadata` is not `Copy` any more, because it has lists now. Use `.clone()`. ([#36](https://github.com/oneslash/blood-kafka/pull/36))
- If one broker refuses the login or has a wrong certificate, and another one is down, you get the error of the first one. Before, it was often `TimedOut`. ([#35](https://github.com/oneslash/blood-kafka/pull/35), [#36](https://github.com/oneslash/blood-kafka/pull/36))
- `Start` has a new case, `Time`. If your code has a `match` for it, add this case. ([#31](https://github.com/oneslash/blood-kafka/pull/31))
- `Consumer.close` needs `std.sys.Dns`, `std.sys.Clock` and `std.sys.Random` too, because it can leave a group. `Producer.close` needs them too, because it can abort a transaction. ([#28](https://github.com/oneslash/blood-kafka/pull/28), [#32](https://github.com/oneslash/blood-kafka/pull/32))

### Fixed

- The consumer does not return the records of aborted transactions any more. While a transaction is open, it waits with all later records of the partition, also with `Start.Latest`. For the old behaviour, use `isolation: .ReadUncommitted`. `Connection.fetch` still returns all records. ([#26](https://github.com/oneslash/blood-kafka/pull/26))
- `Consumer.open` waits, for at most `connection.timeout_ms`, if a broker still creates the partitions of a new topic or if a partition gets a new leader. Before, it could fail at once with `Broker(6)`. ([#29](https://github.com/oneslash/blood-kafka/pull/29))
- `Producer.send` tries again if the metadata says that a topic has no leader (`Broker(5)`), for example for a new topic. Before, it stopped at once with this error. ([#30](https://github.com/oneslash/blood-kafka/pull/30))
- If one broker refuses the login, `Producer.send` asks the other brokers for a producer ID. Before, it could stop at once. ([#37](https://github.com/oneslash/blood-kafka/pull/37))
- If a task is cancelled, for example with `with_timeout`, requests to Kafka end soon with `Closed`. Before, they waited until their time limit. ([#30](https://github.com/oneslash/blood-kafka/pull/30))

## [0.3.1] - 2026-12-30

Needs Blood 0.0.28.

### Added

- You can install the library with `blood pkg add`. A clone is not necessary any more. See "Install" in the README. ([#24](https://github.com/oneslash/blood-kafka/pull/24))

### Changed

- The library needs Blood 0.0.28. Version 0.3.0 does not compile with it. ([#24](https://github.com/oneslash/blood-kafka/pull/24))
- `Record` can be copied, like `Header`. ([#24](https://github.com/oneslash/blood-kafka/pull/24))

## [0.3.0] - 2026-12-24

Needs Blood 0.0.22.

### Added

- **Idempotent producer:** after a temporary problem, `send` sends the records again until its time limit, and Kafka does not store them two times. This needs `acks: .All`, which is the default. ([#21](https://github.com/oneslash/blood-kafka/pull/21), [#22](https://github.com/oneslash/blood-kafka/pull/22))
- `ConsumerConfig.max_records_bytes` sets the memory limit for decompressed records. The default is still 64 MiB. ([#20](https://github.com/oneslash/blood-kafka/pull/20))

### Changed

- `open`, `send` and `commit` end after at most `connection.timeout_ms`. `poll` can also wait `limits.max_wait_ms`. Before, some calls took two or three times longer. Only a DNS lookup can take longer than the limit. ([#17](https://github.com/oneslash/blood-kafka/pull/17), [#19](https://github.com/oneslash/blood-kafka/pull/19))
- With the default settings, a broker has about 15 seconds for one answer, not 30, so that there is time for a new try. On a very slow network, use a higher `timeout_ms`. ([#19](https://github.com/oneslash/blood-kafka/pull/19), [#21](https://github.com/oneslash/blood-kafka/pull/21))
- If no broker answers, `send` tries again until its time limit. Before, it could fail at once. ([#21](https://github.com/oneslash/blood-kafka/pull/21))

### Fixed

- `commit` does not save an old offset for a topic that was deleted and created again. This needs a broker with OffsetCommit v10, for example Kafka 4.4.0. ([#18](https://github.com/oneslash/blood-kafka/pull/18))

## [0.2.1] - 2026-12-24

Needs Blood 0.0.22.

### Fixed

- `hosts` accepts IPv6 addresses like `[::1]:9092`. Before, they failed with `HostNotFound`. ([#15](https://github.com/oneslash/blood-kafka/pull/15))

## [0.2.0] - 2026-12-24

Needs Blood 0.0.22.

### Added

- The consumer finds new partitions of a topic while it runs, and reads them from their first record. This is only for topics without a `partitions` list. ([#12](https://github.com/oneslash/blood-kafka/pull/12))

### Fixed

- `commit` saves all offsets again every hour, also if they did not change. Before, Kafka could delete the offset of a partition without new records, by default after 7 days. Call `commit` also if there are no new records. ([#13](https://github.com/oneslash/blood-kafka/pull/13))

## [0.1.0] - 2026-12-24

The first version. Needs Blood 0.0.22.

### Added

- **Producer:** sends records to the leaders of their partitions. A key goes to the same partition as with the Java client. ([#9](https://github.com/oneslash/blood-kafka/pull/9))
- **Consumer:** reads topics from all brokers and saves the offsets of a group in Kafka. ([#5](https://github.com/oneslash/blood-kafka/pull/5), [#6](https://github.com/oneslash/blood-kafka/pull/6), [#8](https://github.com/oneslash/blood-kafka/pull/8))
- **Connection:** one connection to one broker, with the requests `metadata`, `produce` and `fetch`. ([#1](https://github.com/oneslash/blood-kafka/pull/1), [#2](https://github.com/oneslash/blood-kafka/pull/2))
- **Compression:** gzip, snappy, lz4 and zstd. ([#4](https://github.com/oneslash/blood-kafka/pull/4))
- **Security:** TLS 1.3, and logins with PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512. ([#7](https://github.com/oneslash/blood-kafka/pull/7), [#10](https://github.com/oneslash/blood-kafka/pull/10))
