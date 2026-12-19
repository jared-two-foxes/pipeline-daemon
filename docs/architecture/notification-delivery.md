# Notification delivery

The daemon wires a durable [queue](../../crates/pipeline-core/src/queue.rs)
to an optional [Slack sink](../../crates/daemon/src/slack.rs). Both implement
interfaces defined by [notification-delivery](../../crates/notification-delivery/src/lib.rs).
The delivery crate owns the notification event schema and retry calculation.
Queue records and the API feed retain their existing JSON fields.

## One delivery pass

1. The queue records an event in the same write as the job transition.
2. Delivery asks the outbox for a snapshot of due events. The queue releases
   its lock before any network calls.
3. Slack renders each event and posts it to the configured webhook. It keeps
   the URL private and reports sanitized errors.
4. Delivery records each outcome before trying the next event. Acceptance
   ends retries. Failure schedules another attempt 10, 20, 40, 80, 160 or
   300 seconds after the failure, with subsequent delays capped at 300 seconds.
   The next daemon pass picks up eligible events.

A send failure leaves later events eligible in the same pass. A storage error
stops the pass. If Slack accepts a message but the daemon exits before recording
acceptance, the next pass can send it again. Operators may see duplicates.

Without a sink, the outbox marks all pending events delivered, including future
retries. They remain visible in the feed until normal pruning. Enabling a sink
later does not replay them. Delivery never changes the job outcome or supplies
an operator answer.
