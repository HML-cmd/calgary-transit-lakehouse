# Event contracts

Each contract defines the JSON events produced for one GTFS-Realtime feed.
These rules apply to all of them.

## Encoding

- One event per feed entity, as one compact UTF-8 JSON object in the Kafka
  record value.
- Field names are snake_case, as listed in the contract.
- An optional field the feed leaves unset is omitted, not null.
- Enums are their GTFS-Realtime names, such as `SCHEDULED`.
- Times are POSIX seconds, as the feed sends them.
- Protobuf `float` values are written as the shortest decimal that reads back
  as the same 32-bit value.

## Envelope

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| feed_timestamp | uint64 | required | FeedHeader.timestamp of the snapshot the event came from. |
| entity_id | string | required | From FeedEntity.id. Unique within a single feed message. |

An event depends only on its snapshot, so decoding the same raw snapshot again
gives the same bytes. When the event was collected is the Kafka record's
timestamp. The same event can be delivered more than once, and a redelivered
event is identical byte for byte. `feed_timestamp` with `entity_id` doesn't
always identify an event: the TripUpdates feed has repeated entity IDs within
a snapshot.
