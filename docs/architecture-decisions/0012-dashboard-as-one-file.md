# 0012: The dashboard is one HTML file

Date: 2026-12-20. Status: accepted.

## Context

An engineer needs to see an alert, its signals, the answer and the sources in one place. The data
is seven months of history that no longer changes, and the laptop this runs on has 8 GB of memory.

## Decision

`python -m dashboard.build` reads the database once and writes `build/dashboard.html`, with the
data inside.

- **No server.** The file opens with a double click and can be hosted anywhere for free. It makes
  no network requests, and its content policy forbids them. The
  public copy is built with `--visit-counter`, which lets Cloudflare's visit counter through. Streamlit or Grafana would add a
  service to run, and Grafana does not fit an answer with citations.
- **Answers are computed again at every build**, so the page cannot show an old answer next to
  new evidence.
- **The moment comes first.** The page shows an alert as it looked when it fired or 1, 2 or 4 hours
  later, and the charts stop there. What happened next is behind a checkbox, in grey. The list
  does show how long each alert lasted and whether a failure was reported, and says that this is
  hindsight.
- **Every citation is a link** to the chart or record it names, and every record says whether it
  was measured, reported or is synthetic.
- **Three charts, not one with three scales.** Each has a table with the same numbers, and
  urgency has a shape and a word as well as a colour.

## Consequences

- It is a report on the past and not monitoring: new alerts appear only after another build. A
  live unit would need a service and notifications.
- The page has no build step and no libraries. Its Python side is tested in CI; how it looks is
  checked by eye.
