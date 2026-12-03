# simulators/: rules for coding agents

Simulated operational data with known faults (blueprint §3): the trade generator (Java 21,
`trade-generator/`), its seed builder (Python, `trade-generator/seed/`) and the tick replayer
(Python, `tick-replayer/`). Root `AGENTS.md` applies too.

## Rules
- **Determinism is the product.** The same config, seeds and paths give byte-identical events.
  Never use `UUID.randomUUID()`, `Instant.now()`, `RandomGenerator.getDefault()`, hash-ordered
  iteration or parallel streams in the generator core. Randomness comes from `Rng.stream(seed,
  date, purpose)`, one stream per purpose; ids from `Rng.nameUuid`.
- **Faults draw a fixed number of values per trade**, used or not, so changing one fault rate
  never changes another trade (`faultStreamIndependent` guards this).
- Money and quantities: `Decimal` / `BigDecimal` from text. Floats only for statistics (sigma,
  random draws), never for a price or a quantity. Prices are rounded to the instrument's tick.
- Settlement dates go through the market calendar (`data/reference/calendars.csv`), never
  `plusDays(1)`.
- `sim.fault_log` is ground truth for evaluations. The platform must never read it: only the
  `sim` role may connect. Write fault rows before emitting events.
- Seed securities become ACTIVE only after a person approves `data/seeds/review/proposals.csv`.
- SEC EDGAR needs `TESSERA_SEC_USER_AGENT`, set by the owner in `.env`; code only reads it.
- Specs first: a failing test before the code (JUnit/jqwik, pytest/Hypothesis).

## Commands
`dvc pull` (seeds, closes, golden-day paths) · `make paths D=2026-03-16` ·
`make generate D=2026-03-16` (summary) · `make generate ARGS="--date D --emit [--live --speed 60]"`
(fault log, then Kafka) · `make generate ARGS="--from D1 --to D2 --log-faults"` (fault rates) ·
`./gradlew :simulators:trade-generator:test` · `uv run pytest tests/unit` ·
Seeds (one-off, needs the security master): `uv run python -m seed_builder.build_seed
propose | activate | scale | loans`; closes: `uv run python -m tick_replayer.closes --start --end`.

## Definition of done
Root definition, plus: `./gradlew :simulators:trade-generator:test` and `uv run pytest` green;
`sameSeedSameEvents` and `faultStreamIndependent` still pass; data changes pushed with `dvc push`.
