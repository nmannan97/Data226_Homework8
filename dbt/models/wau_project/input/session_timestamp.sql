WITH base AS (
    SELECT
        session_id,
        MIN(event_time) AS session_start,
        MAX(event_time) AS session_end
    FROM {{ source('raw', 'events') }}
    GROUP BY session_id
)
SELECT * FROM base
