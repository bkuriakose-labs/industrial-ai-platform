# 0013: A Claude investigator, recorded once, on a personal plan

Date: 2026-12-25. Status: accepted.

## Context

[ADR 0002](0002-claude-investigation-agent.md) planned a Claude agent on the API with a cost cap.
For now the project avoids paid services, and [ADR 0011](0011-rule-based-investigator.md) gave
a rule-based baseline for a model to beat.

## Decision

`python -m investigation.claude` asks Claude through the Claude Code command line (`claude -p`),
signed in with the author's own Claude plan. Anthropic's page on this (October 2026) says such
use draws from the plan's normal usage limits. It is one person's own use; nobody else's
requests go through the plan.

- **The same evidence, form and checks as the rules.** One question, one answer: no tools, no
  project files, no saved session. Claude's answer must fit the same schema and cite only what
  is in the package, or it is refused. One retry, told what was wrong.
- **Blinded.** MetroPT-3 is public, so Claude may have read about its failures. It sees no unit
  name, no dates (times are relative to the moment investigated), no month names and no work
  order numbers, which hint at a year. IDs are mapped back afterwards.
- **Recorded once.** Each answer is saved in `recorded/claude/` with the model, the Claude Code
  version, a hash of the prompt, token use and the estimated API price. CI, the tests and the
  dashboard read these files and never call Claude. The page says the answers are recorded.
- **One moment: 2 hours after each alert**, the moment by which the rules had told failures 1
  to 3 to stop.

## Results

23 alerts, claude-opus-5-5 at medium effort. All 23 answers passed the checks at the first try.
About 9,000 tokens and 18 seconds per answer; the same calls on the API would cost about
US$0.08 each.

| | Same as the rules | Different |
|---|---|---|
| Urgency | 16 of 23 | 7: "inspect" where the rules said "watch" |
| Most likely cause | 21 of 23 | 2 |

- **The four failures got the same advice.** Stop for failures 1 to 3, and for failure 4 again
  "inspect within 24 hours", although Claude noted the leak had been three times the usual rate for eight hours. Like the
  rules, it followed the manual's line that a raised leak with normal pressure is not a stop.
- **Claude is more cautious on short alerts.** All 7 differences are short alerts with no
  failure report that Claude would inspect and the rules would only watch. It was never less
  urgent than the rules.
- **Its answers say more.** It ranks every possible cause with a reason, orders checks by cost
  and delivery time of parts, and names what would change its mind.
- **It found two faults in the evidence.** It said the failure reports were missing, and they
  were: an integration test reloaded the records without them, deleting them from the local
  database (fixed). It also read a signal's latest value as current where data had stopped 1.5
  hours earlier, so the package now gives the time of each latest reading. The three alerts
  affected were asked again with that one sentence added to the instructions; the other 20 were
  asked without it.

## What this does not show

- **Not a test of diagnosis.** The reports never say where the air escaped, so causes cannot be
  scored, and with four failures the urgency comparison is a description, not an accuracy.
- **Not fully blind.** Claude never saw the failures, but the manual it follows was written
  after looking at them, by the same person who wrote the rules.
- **One run.** Asked again, Claude may answer some alerts differently.
- In 20 files Claude's own text named the hidden IDs ("EP-2"); these were replaced by the real
  ones after recording, and the files say so. Its words are otherwise unchanged.

## Consequences

- On this evidence Claude does not beat the rules at triage. It writes more useful answers for
  the person who inspects, and costs nothing per run once recorded.
- A growing leak needs evidence of a trend, or a rule about one, before either investigator can
  call it urgent. Adding that rule for failure 4 alone would only fit it to one case.
- Running Claude again uses the plan's usage limits, so `--again` is needed to repeat a call.
