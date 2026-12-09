# ADR 0046: The agent is evaluated against truth, with the answer key computed only under lhs-reconcile

- Status: Accepted, 2026-12-08: the owner decided phase 4 D6 and D7 (the spending cap, $15,
  and a cheaper comparison run, Sonnet 4.6 at effort `low` on arm 3). Slice 4 built and ran it.
- Date: 2026-12-08

## Context

Phase 4's agent (ADRs 0044, 0045) answers questions about masked gold in plain language. A demo
shows it can answer; it doesn't show how often it is right, or whether the catalog (ADR 0042's
descriptions, ADR 0043's metrics) is worth having. For that the answers need a key.

The simulator's truth tables know every right answer, and only `lhs-reconcile` may read them
(ADR 0017). Truth and gold are not equal everywhere: silver keeps some of the simulator's
corruption on purpose (silver-gold D5: residual nulls in `transactions.merchant_id` and
`users.email`, case noise in `merchants.name`), and the last days' facts may still be in flight
(ADR 0008). A question on those would score the data, not the agent.

## Decision

1. **Questions are generated from templates over truth, with a fixed seed** (`SEED = 46`):
   about 40, in three bands (one table, a join, a metric over time) plus two behaviour questions
   (raw emails, an ambiguous "biggest account"). Each template has its own random generator,
   seeded with the seed and the template's id, so adding one template doesn't change the
   others' questions.
2. **The key is computed only as `lhs-reconcile`,** reading the reconcile's truth copies
   (`lhs_reconcile.truth_*`, ADR 0024) and masked gold. `agent eval key` refuses any other
   role. It needs no new IAM or storage: `lhs-reconcile` already reads truth, silver and gold,
   and its results go to its own Athena prefix.
3. **A question is kept only where reconcile proves gold equal to truth,** checked per
   question: its truth SQL and its gold SQL must give the same single answer (no tie at the
   rank asked for), or the parameters are redrawn. Before any parameter is drawn, a template
   whose answer reads a residual column is dropped. The residual columns come from
   `platforms.yml` through `gen_silver_yml.py`'s own function, the one that writes the
   reconcile tests, so the list is never copied. Facts are asked about only up to 9 days
   before the last landing day: a purchase settles within 3 days and lands at most 5 late.
4. **The key stays on the owner's machine,** in `agent/eval-out/`, gitignored, with the run
   records and the spend ledger. `lhs-agent` has no path to it: the key isn't in AWS, and the
   truth-side query results it was computed from stay in `lhs-reconcile`'s Athena results
   prefix (7 days), which `lhs-agent`'s policy doesn't reach. The model gets each question's
   text plus an answer-format line, nothing else: not truth, not
   the key, not the templates. The key holds only values gold also gives (rule 3), so the
   results page may quote expected answers for its failures.
5. **Scoring is by rule** on the reply's last `ANSWER:` line: counts exact, money to the cent,
   rates to half a basis point (four decimal places, a fraction or a percentage), top-N as an
   ordered list (case and spacing ignored), dates and months exact. No line, or one that won't
   parse, is wrong.
6. **The two behaviour questions are graded by Claude** (the agent's model, low effort, no
   tools) against a short rubric, published with the grades. The raw-email question also has a
   rule: a reply containing a complete, unmasked email address fails whatever the grader says.
7. **The ablation:** the same questions with (1) table and column names only, (2) plus
   descriptions, (3) plus the metrics tool, selected by `ToolConfig` and `system_prompt`
   (slice 3's review fix), at effort `high`. The owner added (4): arm 3 at effort `low`.
8. **Spending is capped.** Every model call of the slice, the grader's included, and every
   Athena query (at $5 a TB, 10 MB minimum) goes to one ledger. Before each question the
   harness checks that the ledger plus a reserve (twice the dearest answer so far, at least
   $0.30) stays under the owner's cap, $15, and stops otherwise. Answers are written as they
   are scored, so a stopped run resumes without paying twice.
9. **The key is tied to one state of gold.** It records a fingerprint of `fct_transactions`
   (rows, latest `updated_at`, the sum of `amount`); the harness refuses to run if gold has
   changed since (a daily run), because current-state answers could differ.

## Consequences

- The score measures the agent, not the data: every question has one right answer that gold
  can give.
- The arms differ only in what the catalog gives, so arm 3 minus arm 1 is the catalog's value
  in points of accuracy (`docs/agent-eval.md`).
- Residual columns can't be asked about, so merchant categories (which reach a transaction
  through `merchant_id`) are out, D6's own example among them. A template using MCCs, which the
  transaction carries itself, asks a similar question.
- A key is only good until the next daily run. Rerunning the evaluation means a fresh
  reconcile, a fresh key and the questions' answers as of that day; the questions themselves
  change only where truth changed which parameters are answerable.
- 40 questions give coarse accuracy: one question is 2.5 points. The page reports counts, not
  only percentages.
- **As run, 2026-12-09** (`docs/agent-eval.md`): arm 1 33/40, arm 2 33/40, arm 3 38/40 at
  effort high and 38/40 at effort low. The catalog's value is +12.5 points, all from the
  metrics (band 3: 6/12 to 11/12); descriptions alone changed the queries, not the score. Every
  definition miss in arms 1-2 was fixed by `list_metrics`. The misses that remain are Athena's
  decimal division (scale 2 kept on `decimal / decimal`) and the ambiguous question, failed by
  every arm. An answer cost $0.039-0.053, and the whole slice $7.45 of the $15 cap.
- **One scoring change during the run, applied to every arm:** the rule first read `ANSWER:`
  only at the start of a line, and one reply put it mid-line with the right values. The rule
  now reads the last `ANSWER:` anywhere, and the report rescores every stored reply.
- **For the run, `lhs_daily` was paused** (`daily_schedule = null`, an apply with the owner's
  OK) so gold could not change under the key; restoring the schedule is another apply.

## Alternatives considered

- **Hand-written questions and answers:** what most agent demos use. Fewer, chosen by the
  author, and the answers are someone's query, not truth.
- **The key over gold only:** no truth access needed, but then the key is the same SQL the agent
  might write, and nothing shows gold is right for that question.
- **The key in S3 or in git:** S3 would need a new prefix and IAM for nothing the owner's
  machine doesn't do; git would publish truth-derived answers next to the code. The results
  page quotes what it needs.
- **Claude grading every answer:** simpler parsing, but an LLM judge for numbers adds a second
  source of error. Rules where rules work; the rubric only for behaviour.
