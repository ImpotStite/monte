---
name: changing-venue-logic
description: Change, fix, or review exchange-specific logic in monte, including market data parsers, order entry adapters, recovery, and the order state machine. Use when judging whether a venue corner case is real and where its fix belongs.
---

# Changing venue logic

Read [Changing Venue Logic](../../docs/checklists/changing-venue-logic.md) in full
first. It is the source of truth for evidence, design, review and the PR
description.

Before writing code, state:

1. What the change assumes about the venue, the network, or our own code, and the
   evidence for it. Search the recordings or the venue's docs now, not after the fix.
2. The general problem, and whether an earlier fix already handles another case
   of it.
3. The layer where the fix belongs, and why.

If the change rests on a guess about the venue, stop and report what evidence would
settle it. Do not write the fix.

When reviewing, apply the same test to your own findings before reporting them.
