---
name: adding-a-market-data-source
description: Add or upgrade a market-data source in monte, including smart-contract and data-format migrations, and validate raw data, reconstructed books, signal sampling output, and hourly statistics.
---

# Adding or upgrading a market data source

Read [Recording](../../docs/architecture/recording.md) first, then follow
[New Market Data Sources](../../docs/checklists/new-market-data-source.md).
Use that checklist as the source of truth for implementation, validation,
profiling, documentation and handoff.

For upgrades, start with the compatibility section before editing the parser.
Identify the affected paths and use recordings that cover the transition
where available.

Follow the checklist's recorded-data checks from raw events through the book,
Signal outputs and hourly market stats. Report evidence and any checks that
remain unverified.
