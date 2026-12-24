# Risk matrix

Likelihood / impact are my judgement for someone reusing this design on real data. "Status" says what the repository does about it.

| ID | Risk | L | I | Mitigation in this repo | Status |
|---|---|---|---|---|---|
| R1 | **Benchmark read as a ranking of engines** | H | M | Envelope stated; README says what it does not prove; 100M caveats listed | Documented |
| R2 | **One run per cell, no intervals, shared machine**: a single query varied 10x between runs at 100M | H | M | Stated; comparisons advised on 1M/10M | Open: repeat runs and report spread |
| R3 | **100M did not complete on Spark and Postgres**: cross-engine equality unverified at that scale | H | M | Logs kept; claims limited to <= 10M | Documented |
| R4 | **A different engine memory setting at 100M** hides in an otherwise uniform comparison | M | M | Recorded in the JSON, in the report header and in DECISIONS #11 | Mitigated |
| R5 | **Late-arriving change splits a version and a fact keeps the old key** (silent wrong "as-was") | M | H | Re-key stage; invariant "fact points to a valid version"; property tests | Mitigated |
| R6 | **Incremental from the dimension loses a return to a previous value** | M | H | Rebuild from the event log; test demonstrates the failure | Mitigated |
| R7 | **Epoch seconds vs timestamps**: time-zone and DST behaviour is not exercised | M | M | Stated | Open |
| R8 | **Synthetic uniform data**: real skew changes join cost and memory | H | M | Stated | Open |
| R9 | **Host memory pressure**: the heavy runs need ~3.5 GB in Docker and WSL on a 11.4 GB laptop | H | L | One engine at a time; WSL capped; stop containers after each run | Documented |
| R10 | **Docker disk relocation lost the data volume** (the vhdx moved, Docker created a new empty one) | M | M | Data is regenerable (deterministic); the volume was recovered by pointing Docker at the original disk | Documented |
| R11 | **Spark GC stall**: a JVM heap near the container limit looks alive but does no work | M | M | CPU and stage progress checked; run killed and logged | Documented |
