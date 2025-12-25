-- {{ config(schema='mart') }}

select
  s.snapshot_date,
  a.origin_country,
  count(*) as state_records,
  count(distinct s.icao24) as distinct_aircraft,
  avg(s.velocity) as avg_velocity
from {{ ref('stg_state_vectors') }} s
join {{ ref('stg_aircraft') }} a using (icao24)
group by 1, 2
