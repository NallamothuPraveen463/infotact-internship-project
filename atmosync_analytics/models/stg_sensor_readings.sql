select
    container_id,
    recorded_at,
    temperature_c,
    humidity_percent,
    vibration_g
from {{ source('raw', 'sensor_readings') }}
where container_id is not null
  and recorded_at is not null