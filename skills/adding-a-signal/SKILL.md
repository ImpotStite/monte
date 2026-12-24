---
name: adding-a-signal
description: Add a built-in Signal to Monte, including Rust implementation, Python wrapper, Signal Library page, and signal sampling tests.
---

# Adding a Signal

Before starting, read [Writing a New Signal](../../docs/core-workflow/writing-a-new-signal.md)
in full. The guide is the source of truth. Follow every applicable requirement
in all sections of the guide and in the checklists it links to. For private
Signals, follow the extension repo link in the guide.

Start with a concrete input sequence and the expected values and validity
at each relevant event. Use it to choose between composition and custom Rust,
explain the calculation on the Signal page, and check the implementation
independently of the replay fixture.

Before coding, justify each Signal dependency, feed subscription, and callback
in terms of which events require work and which can be skipped. For impulses,
explain when and why they reset and how to handle upstream resets.

For every new or changed Signal implementation, measure a baseline before
coding and repeat after the change. Follow the guide's
[efficiency checks](../../docs/core-workflow/writing-a-new-signal.md#measuring-efficiency)
and include before-and-after Callgrind instruction counts, wall times,
Signal update counts, and profiling results in the PR. Report the change
in instructions and nanoseconds per Signal update as defined in the guide.

Before finishing, check the work against each applicable requirement in the
guide and its linked checklists. Report what you verified and the evidence
for it. List each skipped or unmet requirement, explain why, and distinguish
inapplicable items from unfinished work. Do not claim completion while any
applicable requirement remains unmet. Keep empirical claims separate from
implementation checks.
