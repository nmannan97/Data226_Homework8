-- models/output/session_summary.sql
WITH sessions AS (
    SELECT
        us.session_id,
        us.user_id,
        us.channel,
        st.session_start,
        st.session_end,
        DATEDIFF('minute', st.session_start, st.session_end) AS session_duration
    FROM {{ ref('user_session_channel') }} us
    JOIN {{ ref('session_timestamp') }} st  -- ✅ confirm name matches file
      ON us.session_id = st.session_id
)
SELECT * FROM sessions