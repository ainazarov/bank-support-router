select
    date_trunc('hour', created_at) as arrival_hour,
    queue,
    count(*) as ticket_count,
    count(reviewed_intent) as reviewed_count,
    count(*) filter (where intent = reviewed_intent) as agreed_count,
    round(avg(extract(epoch from processed_at - created_at)), 2) as mean_seconds_to_route
from {{ source('app', 'tickets') }}
where status = 'processed'
group by 1, 2
