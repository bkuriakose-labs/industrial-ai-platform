# 0010: Evidence packages that know what time it is

Date: 2026-12-20. Status: accepted.

## Context

The investigation agent will rank causes for an alert and cite its evidence. Two things could
make it look better than it is: seeing what happened later, and reading answers that we wrote.

## Decision

`python -m evidence.package --alert <time>` collects what was known about an alert.

- **As of a moment.** Every package has an `as_of`, by default when the alert fired. Later
  readings, records, episodes and reports are left out, and so is how the alert ended. A test
  adds readings, a work order and a data fault after that moment and requires the same package.
- **IDs and provenance.** Each item has an ID to cite and one of three origins: *measured*
  (signals, the last 24 hours, data faults, earlier episodes), *reported* (the operator's four
  failure reports) or *synthetic* (manual, work orders, parts). The database allows "reported"
  only for operator reports.
- **Similar episodes by scores, at the same age.** An episode is its highest score per signal so
  far, on a log scale. An alert one hour old is compared with the first hour of each earlier
  episode, and the package then shows how that episode went on. An episode counts as similar up
  to about a factor of two on every signal; that limit was set by its meaning, not tuned.
- **Plain Postgres.** With 23 episodes and 24 records, a scan and full-text search are enough.
  A vector database would add a service and an embedding model, and nothing to the result.
- **Synthetic records are routine jobs only.** They say nothing about any failure or episode,
  carry no date near a failure, and a test checks both.

## What the search finds

Three hours into failure 3, the nearest earlier episode is failure 2 (distance 0.12). When the
alert before failure 4 fires, the similar episodes are the two earlier leaks, 2 March and
8 July. The short bursts of full load in July match each other (0.02 to 0.05).

Right when an alert fires, similarity says less: a dryer alert resembles both the half-hour
episodes and the day-long ones, because they start alike.

## Consequences

- Part names come only from synthetic text. The January and June work orders mention an overdue
  drain valve, which is a planted lead for a leak. An agent that names it shows that it reads
  evidence. Whether that valve failed is not known, so this can never count as accuracy.
- The first alerts have few or no earlier episodes, and the package says so by being short.
- Alerts must be recorded first (`python -m detection.run --record`).
