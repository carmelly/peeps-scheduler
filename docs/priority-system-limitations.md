# Priority System Limitations

## Overview

The scheduler tracks one integer per peep, `Priority`, stored in `members.csv`. It increases by 1 for each period a peep responded but wasn't scheduled, and resets to 0 the moment they attend anything (`models.py:89`). It's the primary signal the scheduler uses to decide who's overdue for a seat, both when filling events and when ranking tied event sequences (`priority_fulfilled` in `scheduler.py:247-277`).

This document catalogs why that single field is too coarse, and lays out possible directions for a more granular replacement. No solution has been chosen — this is a survey, not a plan.

## Evidence: the 2026-10 tie

See [`peeps-data/original/2026-10/notes.md`](/peeps-data/original/2026-10/notes.md) for full context. Summary: two mutually exclusive scheduling options (keep Friday vs. keep Saturday) produced byte-identical `priority_fulfilled` and `system_weight` scores. The reason: every peep who differed between the two rosters already had `Priority=0`, because all of them had attended recently enough to be reset. With most active peeps sitting at 0 in any given period, the field frequently has no discriminating power at all.

The tie was broken manually using each peep's `Index` (their position in `members.csv`, which reflects how recently they were last appended to the back of the scheduling queue). That worked here, but `Index` is an incidental byproduct of list mutation order, not a designed field — see the "block granularity" caveat below.

## Why the current system is insufficient

- **Binary reset, no partial credit.** A peep who wanted 3 sessions and got 1 is treated identically to a peep who wanted 1 and got 1 — both reset to `Priority=0`. The system has no memory of under-fulfilled demand.
- **No opportunity accounting.** A peep who was available for 5 events and got 0 looks the same as a peep who was available for 1 event and got 0. Both accrue `+1` priority, even though the first peep had far more missed chances.
- **No sub-tier granularity.** Once several peeps share the same `Priority` value (the common case), the scheduler has nothing left to rank them by except incidental list order.
- **`Index` isn't a real signal.** It happens to encode recency because `Peep.update_event_attendees` appends successful attendees to the back of the list (`models.py:86-94`), but within one scheduler run, everyone seated in the same event gets appended in one pass, in whatever order the input list already had them. Sub-order _within_ that block carries no new information — it's inherited, not computed. It only worked as a tiebreaker in the 2026-10 case because the comparison was against each peep's _pre-run_ index (from last period), not a post-run block position.

## Proposed directions

### 1. Opportunity-cost weighting

Instead of `+1` per missed period, increase priority by `available_events - attended_events` (or a capped version of that shortfall) each period. Peeps with more missed chances accrue priority faster.

- **Needs:** per-period availability count and attendance count per peep.
- **Tradeoff:** more accurately reflects "how overdue," but requires deciding how to cap it so a peep who's available for many events but ineligible for other reasons doesn't run away with priority.

### 2. Partial reset (fill-ratio based)

Replace the hard reset-to-0 with `priority *= (1 - attended / max_sessions)` or similar, so a peep who got 1 of 3 requested sessions keeps a meaningful priority residue instead of dropping to the bottom of the queue.

- **Needs:** per-period `Max Sessions` (already in `responses.csv`) and attended count.
- **Tradeoff:** smooths out the current all-or-nothing cliff, but makes the field harder to eyeball in a CSV — no longer a simple "periods waited" counter.

### 3. Recency decay (last-attended-based)

Drop the counter entirely; track last-attended date (or period) per peep, and derive an effective priority from elapsed time since then.

- **Needs:** last-attended date per peep, which is directly available from attendance history.
- **Tradeoff:** simplest of the granular options and easy to reason about, but loses the "opportunity" dimension — someone who's rarely available won't naturally rank as high as someone with the same gap who had lots of chances.

### 4. Rolling attendance-rate target

Track attendance rate over a trailing window (e.g., last N periods) and prioritize by shortfall against a target rate, rather than an unbounded lifetime counter.

- **Needs:** same per-period (available, attended) pairs as Option 1, aggregated over a window instead of all-time.
- **Tradeoff:** self-correcting and bounded (an old miss eventually ages out), but requires picking a window size, and peeps with short histories need a fallback rule.

### 5. Explicit last-attended tiebreak field

Keep the existing integer `Priority` for coarse tiering, but add a second, intentionally-persisted field (last-attended date) purely as a tiebreaker within a priority tier — making explicit what `Index` currently does by accident.

- **Needs:** subset of Option 3's data.
- **Tradeoff:** smallest change from the current system, and directly fixes the "block granularity" problem, but doesn't address the opportunity-cost gap (Options 1/4).

## Deriving new values from history

All five options are reconstructable from data that already exists, per period:

- `responses.csv` gives `Max Sessions` and `Availability` (the opportunity side).
- `actual_attendance.json` (or `results.json` where attendance wasn't tracked) gives who was actually seated (the outcome side).
- Peeps join across periods by normalized email, the same convention the codebase already uses (`normalize_email_for_match`).

Two gaps to resolve before any of this is implementable:

- **No existing per-period ledger.** `members.csv` only carries current scalar values (`Priority`, `Index`, `Total Attended`), not a history table. Any of these options requires a one-time backfill that walks every period folder in chronological order and replays the counters — there's no shortcut that reads a single existing field.
- **Inconsistent historical attendance tracking.** Older periods may only have `results.json` (scheduled) rather than `actual_attendance.json` (confirmed attended). Deciding whether "scheduled" is an acceptable proxy for "attended" in that older data is a judgment call, not something the files resolve on their own.

## Open questions

- Which direction (or combination) to adopt is undecided — Options 1-4 each replace or reinterpret the core `Priority` field, while Option 5 layers on top of it without changing its meaning.
- Whether `Priority` should stay a simple, human-eyeballable CSV integer at all, or whether that constraint should be dropped in favor of a richer but less legible field.
