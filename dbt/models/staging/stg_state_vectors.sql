with base as (
  select
    icao24::text as icao24,
    nullif(trim(callsign), '') as callsign,
    longitude::double precision as longitude,
    latitude::double precision as latitude,
    baro_altitude::double precision as baro_altitude,
    velocity::double precision as velocity,
    time_position::bigint as time_position,
    last_contact::bigint as last_contact,
    to_timestamp(last_contact) as last_contact_ts,
    ingestion_time::bigint as ingestion_time,
    snapshot_date::date as snapshot_date
  from {{ source('raw', 'state_vectors') }}
),
dedup as (
  select *
  from (
    select
      *,
      row_number() over (
        partition by icao24, last_contact, snapshot_date
        order by ingestion_time desc
      ) as rn
    from base
  ) t
  where rn = 1
)
select * from dedup
