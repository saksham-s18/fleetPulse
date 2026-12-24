"""Notifications: from a recorded fleet event to a member who should know.

``intelligence_events`` is the transactional outbox: an event is written in the
transaction of the change it describes, so it exists exactly when the change
does. Everything after that is asynchronous and done by
:mod:`app.workers.notification_worker`:

1. :mod:`.conditions` records events nobody triggers (silent devices, due
   maintenance, expiring licences);
2. :mod:`.dispatcher` turns a pending event into at most one notification per
   recipient (:mod:`.catalog` words it, :mod:`.recipients` chooses who);
3. :mod:`.delivery` hands e-mails to the provider, with retries.

Creation is idempotent (unique constraints). E-mail is at-least-once: a worker
that dies after the provider accepted a message, but before it recorded that,
sends it again under the same Message-ID.
"""
