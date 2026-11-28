# Event data contract

Each record represents one synthetic retail event.

| Field | Type | Meaning |
|---|---|---|
| event_id | string | Unique synthetic event identifier |
| event_time | timestamp | Event timestamp, normalised to UTC |
| customer_token | string | Artificial customer token; not a real identifier |
| event_type | string | purchase, refund, view or add_to_cart |
| category | string | Synthetic product category |
| channel | string | web, mobile or store |
| amount | decimal | Event amount; negative values are valid only for refunds |
| quantity | integer | Positive event quantity |
| region | string | Synthetic broad region |

## Validation rules

- All required fields must be present.
- Event time must parse as a timestamp.
- Amount and quantity must be numeric.
- Negative amounts are permitted only for refund events.
- Quantity must be at least one.
- Categorical fields and event_id must be non-empty.
- Duplicate event identifiers are removed during Silver processing, retaining the latest event-time record.

Rejected records carry a rejection_reasons field. The raw Bronze copy is retained for audit and replay.
