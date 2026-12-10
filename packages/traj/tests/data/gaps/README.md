# Gap test data

Sampled from the lakehouse by `sample.py`, for `tests/test_gap_correctness.py`.

- `tracks.parquet`: the trajectories and stops of 27 vessels that start in
  20260310 to 20260313, read with `gap_extract.sql.jinja2` as
  `extract_traj_to_gap.extract` does. Points are WKB.
- `gaps.parquet`: the gaps in `lakehouse.fact.ais_gap_fact` between those
  tracks, with their track keys, gap type and state change names. The
  geometry is WKB.
- `SHA256SUMS`: the checksums of the two files, checked by the tests and
  rewritten by `sample.py`. `../.gitattributes` keeps git from converting
  line endings in, or moving to LFS, the parquet files.

The files are a fixed sample: the tests never read the lakehouse, so the
tests only change when a new sample is committed.

The vessels are chosen to cover: many tracks a day, no tracks on the middle
days, a single track, a null imo, one mmsi with both a null and a set imo (two
vessel_ids), the first or the last day only, and tracks that start just after
midnight.
