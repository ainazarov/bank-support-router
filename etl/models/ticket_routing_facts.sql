-- One row per stored ticket, including tickets that are still awaiting a prediction.
select
    id as ticket_id,
    created_at,
    stored_at,
    consumed_at,
    processed_at,
    reviewed_at,
    status,
    intent,
    queue as predicted_queue,
    assigned_queue,
    model_version,
    reviewed_at is not null as reviewed,
    case when reviewed_at is not null then reviewed_intent = intent end as intent_agreed,
    extract(epoch from processed_at - created_at) as seconds_to_route
from {{ source('app', 'ticket_routes') }}
