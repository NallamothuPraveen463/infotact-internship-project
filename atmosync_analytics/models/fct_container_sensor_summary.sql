select
    container_id,
    count(*) as reading_count,
    min(recorded_at) as first_recorded_at,
    max(recorded_at) as last_recorded_at,
    round(avg(temperature_c), 2) as avg_temperature_c,
    round(max(temperature_c), 2) as max_temperature_c,
    round(avg(humidity_percent), 2) as avg_humidity_percent,
    round(max(vibration_g), 2) as max_vibration_g
from {{ ref('stg_sensor_readings') }}
group by container_id