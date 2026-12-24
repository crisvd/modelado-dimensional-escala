# How AI was used in this repository

This project was built in a pair-programming session with an AI assistant (Claude, Anthropic), working from the repository owner's goals; the commit history declares it with `Co-Authored-By` trailers.

**What the AI did:** proposed the design, wrote the data generator, the portable SQL pipeline, the three engine adapters, the benchmark harness, the invariants and the tests, ran the benchmark and interpreted it (including the Spark-on-Windows problem and the Postgres shared-memory failure it found along the way).

**What the owner did:** chose the project and scope (dimensional modelling with SCD2 at a scale where engine choice matters), the constraints (zero cost, local, public repository) and reviewed the results.

**How correctness is checked, independently of who wrote the code:** the three engines must produce identical digests and identical query results on the same data; the incremental SCD2 update must equal a full rebuild from the event log (hand-made cases and random property tests); eight invariants (no gap or overlap in validity, one current row, fact grain, point-in-time correctness...) are run on every engine, and each invariant has a test that corrupts the model and requires the invariant to notice. If you are evaluating this repository, read `docs/DECISIONS.md` and ask the owner why the incremental step rebuilds from the event log and not from the dimension.
