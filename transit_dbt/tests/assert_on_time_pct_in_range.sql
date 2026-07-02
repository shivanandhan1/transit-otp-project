-- Singular test: on_time_pct must always be between 0 and 100.
-- A dbt test "passes" when this query returns ZERO rows - so this
-- query intentionally selects any row that VIOLATES the rule, the
-- same way you'd manually spot-check a suspicious number, just
-- automated so it runs every time the pipeline runs instead of
-- relying on someone remembering to eyeball it.

select
    route_id,
    stop_id,
    on_time_pct
from {{ ref('mart_otp_by_stop') }}
where on_time_pct < 0
   or on_time_pct > 100
