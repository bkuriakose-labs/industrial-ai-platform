# 0002: Claude for the investigation agent, with a cost cap and recorded responses

Date: 2026-12-16. Status: accepted; agent hosting decided in week 5.

## Context

For each anomaly, the platform should retrieve evidence (sensor windows, similar past episodes,
maintenance records, the manual), rank probable causes, state its confidence, and produce a
recommendation an engineer can audit. That needs a language model that uses tools reliably.

A local open model was considered. The development laptop has 8 GB of RAM, with about 3 GB
given to Docker, so only small models would fit and investigation quality would suffer.

## Decision

- Use Claude Opus 5.5 (`claude-opus-5-5`) through the Claude API.
- Set a hard monthly spending limit on the API account, and a token budget for each
  investigation, so a bug cannot run up a bill.
- Record model responses for the evaluation set. CI and the demo replay them, so they run with no
  API key and no cost.
- Every recommendation is structured output that cites the evidence it used, so it can be checked.

## Open: who runs the agent loop (week 5)

- **Managed Agents**: Anthropic hosts the loop and the tool sandbox. In beta; bills session run
  time on top of tokens.
- **Our own loop on the Messages API** (the SDK's tool runner): we host it, which makes recorded
  replays in CI simpler.

## Consequences

- Measured cost per investigation becomes one of the benchmarks.
- Evaluation needs ground truth for each case; with four real failures, the evaluation set will
  also include cases built from synthetic records, reported separately.
