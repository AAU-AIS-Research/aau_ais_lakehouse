--------------------------------------------------------------------------------
-- Checks of gaps. Always between stop/traj and stop/traj. All time intervals
-- for gap/stop/traj are half open [vts, vte)
--
-- Constraints on gap/stop/traj:
-- 1  For all internvals vts and vte are required columns (declared as NOT NULL)
-- 2. For all intervals vts < vte
-- 3. Per vessel: The combination of a (vessel_id, start_date_id, start_time_id) must be unique
-- 4. All gap.vts must be in stop.vte UNION traj.vte
-- 5. All gap.vte must be in stop.vts UNION traj.vts
-- 6. Per vessel: There can be no overlap between the internvals in gap UNION ALL stop UNION ALL traj
-- 7. Per vessel: Two consecutive stops/trajs that start in the same run of
--    covered days (days with both trajs and stops) are joined by a gap.
-- 8. Per vessel: Every gap joins two consecutive stops/trajs that start in the
--    same run of covered days.
-- 9. The track keys of a gap (start_traj_id/start_stop_id, end_traj_id/end_stop_id)
--    point to the tracks of the same vessel that end where the gap starts and
--    start where the gap ends.
--
-- Checks 7 and 8 hold once no day is pending (aau_ais_traj.gap_update), and
-- together say the gaps are exactly those a rebuild from the facts would make.
--------------------------------------------------------------------------------

--------------------------------------------------------------------------------
-- Helper/Misc
--------------------------------------------------------------------------------
-- Helper: Any data in the gap fact table?
select count(*)
from lakehouse.fact.ais_gap_fact
;

--------------------------------------------------------------------------------
-- Valid gaps, i.e., gap.vts < gap.vte
-- The query should return zero
--------------------------------------------------------------------------------
select count(*)
from lakehouse.fact.ais_gap_fact
where (start_date_id, start_time_id) >= (end_date_id, end_time_id)
;

--------------------------------------------------------------------------------
-- The combination of a (vessel_id, start_date_id, start_time_id) must be unique
--------------------------------------------------------------------------------
with sources as(
    select * from lakehouse.fact.ais_traj_fact
    union all
    select * from lakehouse.fact.ais_stop_fact
)
select vessel_id
     , start_date_id
     , start_time_id
     , count(*) as cnt
from sources
group by vessel_id, start_date_id, start_time_id
having count(*) > 1
;

-- Helper: The combination of a (vessel_id, start_date_id, start_time_id) must be unique per load.
-- Used to more accurately pinpoint an error in the data.
select vessel_id
     , start_date_id
     , start_time_id
     , load_id
     , count(*) as cnt
from lakehouse.fact.ais_gap_fact
group by vessel_id, start_date_id, start_time_id, load_id
having count(*) > 1
;

-- Helper: Look at gaps for a single vessel
select vessel_id
     , start_date_id
     , start_time_id
     , end_date_id
     , end_time_id
     , load_id
from lakehouse.fact.ais_traj_fact
where vessel_id = 25925
;

-- Helper: Version two: Where using timestamps instead of smartkeys
select vessel_id
     , stot(end_date_id,  end_time_id) as ts
     , count(*) as cnt
from lakehouse.fact.ais_gap_fact
group by vessel_id, end_date_id, end_time_id
having count(*) > 1
order  by 3 desc
;

-- Helper: Find more information on the gaps that have ends that are repeated
with ends as (
    select vessel_id
         , end_date_id
         , end_time_id
    from lakehouse.fact.ais_gap_fact
    group by vessel_id, end_date_id, end_time_id
    having count(*) > 1
)
select vessel_id
     , end_date_id
     , end_time_id
     , ST_AsHexWKB(geom) as geoma
     , ST_GeomFromText(ST_AsText(geom)) as geomb
     , ST_AsText(geom) as geomc
     , geom
from lakehouse.fact.ais_gap_fact
where (vessel_id, end_date_id, end_time_id) in (select * from ends)
order by vessel_id, end_date_id, end_time_id
limit 2
;

--------------------------------------------------------------------------------
-- No overlaps between gaps at a per vessel level.
-- The query should return zero rows.
--------------------------------------------------------------------------------
with gap_numbered as (
    select row_number() over () as gap_id
         , vessel_id
         , stot(start_date_id, start_time_id) as vts
         , stot(end_date_id, end_time_id)     as vte
    from lakehouse.fact.ais_gap_fact
)
select fst.vessel_id
     , greatest(fst.vts, sec.vts) as vts
     , least(fst.vte, sec.vte) as vte
from gap_numbered as fst,
     gap_numbered as sec
where fst.vessel_id = sec.vessel_id             -- per vessel
and   fst.gap_id <> sec.gap_id                  -- do not compare to self
and   (fst.vts < sec.vte and sec.vts < fst.vte) -- interval overlap half-open intervals
;

--------------------------------------------------------------------------------
-- There can be no overlap between the intervals in gap, stop, and trajectory
-- per vessel.
--------------------------------------------------------------------------------
with sources as(
    select row_number() over () as object_id, *
    from (select vessel_id
               , stot(start_date_id, start_time_id) as vts
               , stot(end_date_id, end_time_id)     as vte
          from lakehouse.fact.ais_traj_fact
          union all
          select vessel_id
               , stot(start_date_id, start_time_id) as vts
               , stot(end_date_id, end_time_id)     as vte
          from lakehouse.fact.ais_stop_fact
          union all
          select vessel_id
               , stot(start_date_id, start_time_id) as vts
               , stot(end_date_id, end_time_id)     as vte
          from lakehouse.fact.ais_gap_fact
          )
)
select fst.vessel_id
     , greatest(fst.vts, sec.vts) as vts
     , least(fst.vte, sec.vte) as vte
from sources as fst,
     sources as sec
where fst.vessel_id = sec.vessel_id
and   fst.object_id <> sec.object_id
and   (fst.vts < sec.vte and sec.vts < fst.vte)
;

--------------------------------------------------------------------------------
-- Two consecutive stops/trajs of a vessel that start in the same run of covered
-- days are joined by a gap: the gaps a rebuild from the facts would make that
-- are missing.
-- The query below must return zero rows once no day is pending.
--------------------------------------------------------------------------------
with days as (
    select start_date_id as date_id from lakehouse.fact.ais_traj_fact
    intersect
    select start_date_id from lakehouse.fact.ais_stop_fact
), runs as (
    select
        date_id,
        strptime(date_id::varchar, '%Y%m%d')::date - (row_number() over (order by date_id))::int as run
    from days
), tracks as (
    select vessel_id, ais_traj_id, null::uinteger as ais_stop_id,
        start_date_id, start_time_id, end_date_id, end_time_id
    from lakehouse.fact.ais_traj_fact
    union all
    select vessel_id, null::uinteger, ais_stop_id,
        start_date_id, start_time_id, end_date_id, end_time_id
    from lakehouse.fact.ais_stop_fact
), ordered as (
    select
        t.*,
        r.run,
        lag(r.run)          over w as prev_run,
        lag(ais_traj_id)    over w as prev_traj_id,
        lag(ais_stop_id)    over w as prev_stop_id,
        lag(end_date_id)    over w as prev_end_date_id,
        lag(end_time_id)    over w as prev_end_time_id
    from tracks as t
        inner join runs as r on r.date_id = t.start_date_id
    window w as (
        partition by vessel_id
        order by start_date_id, start_time_id, end_date_id desc, end_time_id desc
    )
), expected as (
    select
        vessel_id,
        prev_traj_id        as start_traj_id,
        prev_stop_id        as start_stop_id,
        ais_traj_id         as end_traj_id,
        ais_stop_id         as end_stop_id,
        prev_end_date_id    as start_date_id,
        prev_end_time_id    as start_time_id,
        start_date_id       as end_date_id,
        start_time_id       as end_time_id
    from ordered
    where prev_run = run
        and (prev_end_date_id, prev_end_time_id) < (start_date_id, start_time_id)
), actual as (
    select
        vessel_id, start_traj_id, start_stop_id, end_traj_id, end_stop_id,
        start_date_id, start_time_id, end_date_id, end_time_id
    from lakehouse.fact.ais_gap_fact
)
select * from expected
except all
select * from actual
order by vessel_id, start_date_id, start_time_id
;

--------------------------------------------------------------------------------
-- All gap.vte must be in stop.vts UNION ALL traj.vts
-- The query below must return zero rows.
--------------------------------------------------------------------------------
with unmatched_gap_ends as (
    select vessel_id, end_date_id, end_time_id
    from lakehouse.fact.ais_gap_fact
    except
    (select vessel_id, start_date_id, start_time_id
    from lakehouse.fact.ais_traj_fact
    union all
    select vessel_id, start_date_id, start_time_id
    from lakehouse.fact.ais_stop_fact)
)
select *
from  unmatched_gap_ends
;

--------------------------------------------------------------------------------
-- Every gap joins two consecutive stops/trajs of a vessel that start in the
-- same run of covered days: the gaps a rebuild from the facts would not make
-- (or would make once only).
-- The query below must return zero rows once no day is pending.
--------------------------------------------------------------------------------
with days as (
    select start_date_id as date_id from lakehouse.fact.ais_traj_fact
    intersect
    select start_date_id from lakehouse.fact.ais_stop_fact
), runs as (
    select
        date_id,
        strptime(date_id::varchar, '%Y%m%d')::date - (row_number() over (order by date_id))::int as run
    from days
), tracks as (
    select vessel_id, ais_traj_id, null::uinteger as ais_stop_id,
        start_date_id, start_time_id, end_date_id, end_time_id
    from lakehouse.fact.ais_traj_fact
    union all
    select vessel_id, null::uinteger, ais_stop_id,
        start_date_id, start_time_id, end_date_id, end_time_id
    from lakehouse.fact.ais_stop_fact
), ordered as (
    select
        t.*,
        r.run,
        lag(r.run)          over w as prev_run,
        lag(ais_traj_id)    over w as prev_traj_id,
        lag(ais_stop_id)    over w as prev_stop_id,
        lag(end_date_id)    over w as prev_end_date_id,
        lag(end_time_id)    over w as prev_end_time_id
    from tracks as t
        inner join runs as r on r.date_id = t.start_date_id
    window w as (
        partition by vessel_id
        order by start_date_id, start_time_id, end_date_id desc, end_time_id desc
    )
), expected as (
    select
        vessel_id,
        prev_traj_id        as start_traj_id,
        prev_stop_id        as start_stop_id,
        ais_traj_id         as end_traj_id,
        ais_stop_id         as end_stop_id,
        prev_end_date_id    as start_date_id,
        prev_end_time_id    as start_time_id,
        start_date_id       as end_date_id,
        start_time_id       as end_time_id
    from ordered
    where prev_run = run
        and (prev_end_date_id, prev_end_time_id) < (start_date_id, start_time_id)
), actual as (
    select
        vessel_id, start_traj_id, start_stop_id, end_traj_id, end_stop_id,
        start_date_id, start_time_id, end_date_id, end_time_id
    from lakehouse.fact.ais_gap_fact
)
select * from actual
except all
select * from expected
order by vessel_id, start_date_id, start_time_id
;

--------------------------------------------------------------------------------
-- All gap.vts must be in stop.vte UNION ALL traj.vte
-- The query below must return zero rows.
--------------------------------------------------------------------------------
with unmatched_gap_starts as (
    select vessel_id, start_date_id, start_time_id
    from lakehouse.fact.ais_gap_fact
    except
    (select vessel_id, end_date_id, end_time_id
    from lakehouse.fact.ais_traj_fact
    union all
    select vessel_id, end_date_id, end_time_id
    from lakehouse.fact.ais_stop_fact
   )
)
select *
from  unmatched_gap_starts
;

-- Helper: Look at gaps not covered by any stop/traj
with data_sources as (
    select * from lakehouse.fact.ais_stop_fact where start_date_id >= 20260101
    union all
    select * from lakehouse.fact.ais_traj_fact where start_date_id >= 20260101
)
select vessel_id
     , stot(start_date_id, start_time_id) as vts
     , stot(end_date_id, end_time_id) as vte

from data_sources as sstop
where vessel_id = 26802
and (stot(start_date_id, start_time_id) not in (select stot(end_date_id, end_time_id)
                                                from lakehouse.fact.ais_gap_fact as ggap
                                                where  sstop.vessel_id = ggap.vessel_id
                                                )
or
stot(end_date_id, end_time_id) not in (select stot(start_date_id, start_time_id)
                                            from lakehouse.fact.ais_gap_fact as ggap
                                            where  sstop.vessel_id = ggap.vessel_id))

order by start_date_id, start_time_id
;

--------------------------------------------------------------------------------
-- Analytics
--------------------------------------------------------------------------------
-- Helper
select *
from lakehouse.fact.ais_gap_fact
limit 10
;

-- Helper
select (floor(meters / 100) * 100)::int AS mint
     , count(*) as cnt
from lakehouse.fact.ais_gap_fact
where true
group by floor(meters / 100) * 100
order by 1
;

-- Helper
select meters
     , count(*) as cnt
from lakehouse.fact.ais_gap_fact
where meters < 200
group by meters
order by 1
;

-- Helper
select count(*) from lakehouse.fact.ais_gap_fact where seconds <= 120;

-- Helper
select seconds
     , count(*) as cnt
from lakehouse.fact.ais_gap_fact
where seconds < 200
group by seconds
order by 1
;

-- Helper
select count(*) from lakehouse.fact.ais_gap_fact where meters < 1000
;

-- Helper
select short_name
      , count(*) as cnt
from lakehouse.fact.ais_gap_fact inner join ais.dim.gap_type_dim using (gap_type_id)
group by short_name
order by 2 desc
;

-- Helper
select ggap.geom as geomA
     , ST_AsText(ggap.geom) as geomB
     , ST_AsHExWKB(ggap.geom) as geomC
from lakehouse.fact.ais_gap_fact as ggap
;

-- Helpers
select ggap.geom as geomA
     , ST_AsText(ggap.geom) as geomB
     , ST_AsHExWKB(ggap.geom) as geomC
     , short_name
     , vessel_type
from lakehouse.fact.ais_gap_fact as ggap
    inner join ais.dim.gap_type_dim using (gap_type_id)
    inner join ais.dim.vessel_type_dim using (vessel_type_id)
where vessel_type = 'fishing'
;

-- Helper
select ggap.geom as geomA,
      ST_AsText(ggap.geom) as geomB
      , ST_AsHExWKB(ggap.geom) as geomC
        , short_name
     , vessel_type
from lakehouse.fact.ais_gap_fact as ggap
    inner join ais.dim.gap_type_dim using (gap_type_id)
    inner join ais.dim.vessel_type_dim using (vessel_type_id)
where short_name in ('st', 'ts')
  and meters < 50
and start_date_id = end_date_id
and vessel_type = 'fishing'
;

--------------------------------------------------------------------------------
-- The track keys of a gap point to exactly one track on each side: a track of
-- the same vessel that ends where the gap starts, and one that starts where it
-- ends.
-- The query below must return zero rows.
--------------------------------------------------------------------------------
select g.ais_gap_id, g.vessel_id
from lakehouse.fact.ais_gap_fact as g
    left join lakehouse.fact.ais_traj_fact as st on st.ais_traj_id = g.start_traj_id
    left join lakehouse.fact.ais_stop_fact as ss on ss.ais_stop_id = g.start_stop_id
    left join lakehouse.fact.ais_traj_fact as et on et.ais_traj_id = g.end_traj_id
    left join lakehouse.fact.ais_stop_fact as es on es.ais_stop_id = g.end_stop_id
where (g.start_traj_id is null) = (g.start_stop_id is null)
    or (g.end_traj_id is null) = (g.end_stop_id is null)
    or (coalesce(st.vessel_id, ss.vessel_id), coalesce(st.end_date_id, ss.end_date_id), coalesce(st.end_time_id, ss.end_time_id))
        is distinct from (g.vessel_id, g.start_date_id, g.start_time_id)
    or (coalesce(et.vessel_id, es.vessel_id), coalesce(et.start_date_id, es.start_date_id), coalesce(et.start_time_id, es.start_time_id))
        is distinct from (g.vessel_id, g.end_date_id, g.end_time_id)
order by g.vessel_id
;
