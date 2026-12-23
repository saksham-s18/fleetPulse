"""Shipment intelligence: route progress, ETA, delivery windows, trips and stops.

The package is split into pure, deterministic calculations (no I/O, fully
unit-tested) and the components that apply them to persisted state:

==========================  ===================================================
module                      role
==========================  ===================================================
``route_geometry``          polyline validation, length and point projection
``route_provider``          planning interface (deterministic straight-line
                            provider; a routing service can be plugged in)
``eta``                     explainable ETA from position, speed and plan
``delay``                   delivery-window classification with hysteresis
``movement``                trip / stop state machine
``events``                  versioned intelligence event schemas
``config``                  thresholds, built from settings
``engine``                  applies one GPS event to PostgreSQL state
``sweeper``                 periodic re-evaluation when GPS goes quiet
==========================  ===================================================

PostgreSQL is the source of truth for every derived state; nothing here keeps
decisions in memory across events, so a restarted or rebalanced worker reaches
the same result.
"""
