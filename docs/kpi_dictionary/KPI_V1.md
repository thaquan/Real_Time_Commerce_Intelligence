# KPI dictionary v1 (proposed definitions)

All metrics require a source, time range and where relevant currency. No cross-source customer joins or combined revenue. Null denominator => NULL, not zero. Deduplicate canonical logical events/transactions before aggregation.

| KPI | Grain / definition | Scope |
|---|---|---|
| Active users | distinct non-null source-scoped user IDs in interval | GA4/sim separately |
| Sessions | distinct source + user + session, excluding incomplete identifiers | GA4/sim |
| Conversion | eligible sessions with ordered view_item, add_to_cart, begin_checkout, purchase / eligible view_item sessions | GA4/sim |
| Step conversion | sessions reaching step in order / sessions reaching previous step | GA4/sim |
| Orders | distinct verified order ID; event-only purchase transactions deduped by transaction ID | per source |
| Gross revenue | verified gross purchase or positive invoice value, currency explicit | per source |
| Net paid revenue | successful payment amount minus successful refund amount | sim only |
| UCI net invoice value | sum quantity * unit price including signed returns, per currency | UCI |
| Average order value | defined revenue / qualifying orders, same scope | per source |
| Refund rate | qualifying orders with completed refund / qualifying paid orders in same cohort and observation window | sim |
| Weekly retention | cohort users active in week n / initial cohort users; exclude incomplete observation windows | GA4/sim/UCI separately |
| RFM | fixed cutoff; recency days since last qualifying purchase, frequency distinct qualifying orders, monetary net amount; document returns and ties | UCI |
| Attribution | session-level last-touch baseline, unknown bucket, non-causal | GA4 |
| Experiment conversion | randomized eligible users converted / randomized eligible users, ITT | synthetic only |
| Pipeline freshness | serving-visible time minus replay-scheduled time; original timestamp preserved | streaming demo |

Business questions: where does funnel drop-off occur, which cohorts return, which products/channels drive value, how do order and payment states change, how quickly is data visible after ingestion? Each case needs reproducible SQL, checks and a bounded recommendation.
