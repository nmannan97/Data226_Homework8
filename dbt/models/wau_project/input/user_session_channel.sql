WITH source AS (
    SELECT
        user_id,
        session_id,
        channel,
        created_at
    FROM {{ source('raw', 'user_sessions') }}
)

SELECT * FROM source
