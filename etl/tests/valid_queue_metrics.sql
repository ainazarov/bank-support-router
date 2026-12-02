-- Every hourly group has a route and a consistent review denominator.
select *
from {{ ref('hourly_queue_performance') }}
where arrival_hour is null
   or queue is null
   or agreed_count > reviewed_count
   or reviewed_count > ticket_count
