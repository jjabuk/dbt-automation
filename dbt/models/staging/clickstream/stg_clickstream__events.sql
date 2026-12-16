-- One row per event that arrived by `as_of`: the first delivery of each event_id, with the
-- time it happened (a client clock that runs ahead is repaired by the server's) and a bot flag.
-- The files' timestamps carry a zone; they become plain timestamps in UTC here, explicitly, so
-- that a view does not depend on the time zone of the session that reads it. DuckDB 2.0 reads
-- the files' timestamps as timestamptz, the DuckDB 1.5 that dbt bundles (on Linux) as plain
-- timestamps in UTC; the casts make both the same, in a session in UTC (profiles.yml).
with arrived as (
    select * from {{ source('clickstream', 'events') }}
    where dt <= date '{{ var("as_of") }}'
)

select
    event_type,
    dt as arrived_on,
    user_id,
    page_type,
    product_id,
    event_id::varchar as event_id,
    cookie_id::varchar as cookie_id,
    timezone('UTC', least(event_ts::timestamptz, server_ts::timestamptz)) as occurred_at,
    timezone('UTC', server_ts::timestamptz) as received_at,
    -- Bots send no cookie. Some also announce themselves in the user agent.
    (
        cookie_id is null
        or regexp_matches(lower(user_agent), 'bot|crawler|spider|curl|python-requests')
    ) as is_bot
from arrived
qualify row_number() over (partition by event_id order by server_ts, dt) = 1
