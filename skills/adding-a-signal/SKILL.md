---
name: adding-a-signal
description: Add a built-in Signal to Monte, including Rust implementation, Python wrapper, Signal Library page, and signal sampling tests.
---

# Adding a Signal

Before writing code, read [Writing a New Signal](../../docs/core-workflow/writing-a-new-signal.md).
Use its checklist as the source of truth. For private Signals, follow the
extension repo link in the guide.

Start with a concrete input sequence and the expected values and validity
at each relevant event. Use it to choose between composition and custom Rust,
explain the calculation on the Signal page, and check the implementation
independently of the replay fixture.

Follow the guide's documentation and testing sections before finishing.
Report what you verified and any remaining gaps. Keep empirical claims
separate from implementation checks.
