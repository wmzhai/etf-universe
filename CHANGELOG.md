# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- `distributionYield` is a decimal ratio. Issuer text `1.02%` is stored as `0.0102`.
- A missing issuer distribution yield stays null. Non-finite, negative, or still-too-large values are dropped instead of stored as zero.
- SEC yield and expense ratio stay issuer percent points and are not copied into the distribution yield.

### Removed

- Removed `ARKF`, `ARKG`, `ARKK`, `ARKQ`, `ARKW`, and `ARKX`. Their published holdings files no longer track the current portfolios.
- Removed `OIH` (VanEck Oil Services ETF).
- Removed `RSP` (Invesco S&P 500 Equal Weight ETF) and `QQEW` (First Trust Nasdaq-100 Select Equal Weight ETF) to deduplicate the registry against `SPY` and `QQQ`.

### Added

- Added `SCHD` (Schwab U.S. Dividend Equity ETF) and `SCHG` (Schwab U.S. Large-Cap Growth ETF) with a Schwab research-holdings adapter.
- Added `VTI` (Vanguard Total Stock Market ETF) with a Vanguard fund-profile adapter.
- Added `IWC` (iShares Micro-Cap ETF) on the existing iShares adapter.

### Fixed

- Holdings export merges rows that normalize to the same symbol and sums their weights.
- A holding with no weight is stored as `0` so the symbol remains in the constituent file.

## [0.1.2] - 2026-09-20

### Added

- Added `SPMO` (Invesco S&P 500 Momentum ETF) to the curated registry.

## [0.1.1] - 2026-08-24

### Removed

- Dropped `GDX` from the curated ETF registry.

## [0.1.0] - 2026-07-14

### Added

- A flat CLI for listing supported ETFs and exporting either the complete
  universe or a requested symbol subset.
- A curated 37-ETF registry with provider adapters for ARK, First Trust,
  Invesco, iShares, SSGA, and VanEck.
- Normalized Zstandard-compressed Parquet holdings and JSON metadata sidecars
  with best-effort fund profile data.
- Optional concurrent Alpaca symbol validation, concurrent non-browser
  fetching, structured runtime logs, and Playwright-backed Invesco support.
- Maintainer-facing architecture documentation covering the fetch pipeline,
  data invariants, provider boundaries, and release confidence checks.

### Fixed

- Updated iShares holdings downloads to use the current official BlackRock
  document API while retaining product-page profile enrichment.

[Unreleased]: https://github.com/wmzhai/etf-universe/compare/v0.1.2...HEAD
[0.1.2]: https://github.com/wmzhai/etf-universe/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/wmzhai/etf-universe/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/wmzhai/etf-universe/releases/tag/v0.1.0
