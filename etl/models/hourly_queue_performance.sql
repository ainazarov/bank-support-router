select
    date_trunc('hour', created_at) as arrival_hour,
    predicted_queue as queue,
    count(*) as ticket_count,
    count(*) filter (where reviewed) as reviewed_count,
    count(*) filter (where intent_agreed) as agreed_count,
    round(avg(seconds_to_route), 2) as mean_seconds_to_route,
    current_timestamp as refreshed_at
from {{ ref('ticket_routing_facts') }}
where status = 'processed'
group by 1, 2
