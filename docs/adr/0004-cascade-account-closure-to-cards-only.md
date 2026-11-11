# ADR 0004: Cascade cancellations to cards only, and who owns a card's status

- Status: Proposed
- Date: 2026-11-10

## Context

Slice 3 adds `budgets` and `cards`. Several of their changes are consequences of other tables:

- An account closes. Its memberships, budgets and cards could all be ended with it.
- A cardholder's membership is removed. Their card could keep working.
- A budget is archived. Cards that authorize against it could keep working.

Slice 2 already settled part of this: closing an account leaves its memberships as they were, and
`users.is_active` is derived as "has an active membership in an account that isn't closed".
Ending memberships at closure was rejected because `removed_at` would then be partly derived and
`is_active` derived from it, a chain that ADR 0003 rule 4 forbids.

Cards add a new problem. `cards.status` and `canceled_at` change for two different reasons:
random lifecycle events of the card itself (freeze, cancel, expiry), which belong in `advance`,
and fixed consequences of other tables, which ADR 0003 puts in `derive`. ADR 0003 assumed a
column is either one or the other.

## Decision

1. **Only payment instruments cascade.** When an account closes, its active and frozen cards are
   canceled. Memberships and budgets are left as they were.
   - A closed account with usable cards would be a defect: the issuer must stop them.
   - Memberships record who belonged; `users.is_active` already treats a closed account's
     memberships as inactive.
   - Budgets are configuration. Whether a closed account's budgets are "live" is answered by
     joining to the account's status, as for every other child.
2. **A card is also canceled when its cardholder's membership is removed or its budget is
   archived.** A former member must not hold a working card, and a card must always authorize
   against a live budget (`transactions` rules in slice 4 depend on this).
3. **All three cascades live in one deriver, `cards.derive`** (ADR 0003 phase 2). It reads only
   stored columns: `accounts.status` and `closed_at`, `account_user_memberships.removed_at`, and
   `budgets.is_archived` and `updated_at`. It sets `status = canceled` and
   `canceled_at = updated_at =` the triggering event's time (ADR 0003 rule 2).
4. **Ownership rule for a shared column.** `cards.advance` acts only on cards whose account is
   open, whose cardholder is still a member and whose budget is not archived, judged on the
   phase 1 state, which already includes today's changes to those tables because they come
   earlier in `generation_order`. Every other active or frozen card belongs to the cascade.
   - So `advance` never touches a card the cascade will cancel today. That rules out a card
     canceled at 14:00 by `advance` when its account closed at 09:00, which would put
     `canceled_at` after `closed_at`.
   - Card creation follows the same rule: cards are issued only to active members of active
     accounts, against budgets that aren't archived. So no card is created and cascaded on the
     same day.
   - Rule 4 still holds: no deriver reads `cards.status`.
5. **Expiry is part of `advance`**, not a cascade: it depends only on the card's own
   `expiration_date`. Reissued physical cards are new rows created at the same moment.

## Alternatives considered

- **Cascade inside `cards.advance`.** Cards run after accounts, memberships and budgets, so there
  is no ordering problem to solve. Rejected to keep ADR 0003's split: `advance` holds random
  events of the table itself, `derive` holds fixed consequences of other tables. A deriver is
  also a pure function, so the cascade gets a direct recompute-and-compare test (ADR 0003 rule 5).
- **Also end memberships and archive budgets at closure.** Rejected: the memberships part breaks
  rule 4, and the budgets part adds updates that carry no information beyond `accounts.status`.
- **No cascades; leave cards as they are.** Rejected: active cards under closed accounts or
  former members are exactly what a data-quality test in silver would flag as wrong.

## Consequences

- Closure treats children differently. That is deliberate: what ends at closure is what can still
  move money.
- `cards.status` and `canceled_at` have two writers. The ownership rule keeps them from racing; an
  invariant test checks that no card is active or frozen after its account's `closed_at`, its
  cardholder's `removed_at` or its budget's archival, and that `canceled_at` equals the trigger's
  time for cascaded cancellations.
- Analysts can count "canceled by closure" as cards whose `canceled_at` equals their account's
  `closed_at`, without a new column.
- Slice 4's transaction creator must check the account's status, the card's status and the
  budget's `is_archived` from authoritative state, as ADR 0003 rule 6 already requires.
