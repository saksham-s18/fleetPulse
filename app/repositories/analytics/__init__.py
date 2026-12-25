"""Aggregate queries for analytics.

PostgreSQL does the counting; Python receives one row per group, never a table.
Two rules hold for every statement here:

- it names the organization itself, on the ``vehicles``, ``shipments``,
  ``drivers`` or ``routes`` row it starts from. The session's tenant filter
  would add it too, but not to tables without an owner column (trips, stops,
  telemetry, events), and there is none in a worker;
- it is bounded: by the period, by ``LIMIT``, or by one row per vehicle.
"""
