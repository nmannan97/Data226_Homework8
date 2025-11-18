WITH source AS (
    SELECT
        user_id,
        session_id,
        channel,
        created_at
    FROM USER_DB_BISON.raw.user_sessions
)

SELECT * FROM source