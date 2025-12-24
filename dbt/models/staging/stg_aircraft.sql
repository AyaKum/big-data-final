select
  icao24::text as icao24,
  nullif(trim(origin_country), '') as origin_country
from {{ source('raw', 'aircraft') }}
