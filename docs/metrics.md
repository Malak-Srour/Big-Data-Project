# Metric definitions

All metrics are computed on **published** complaints with `Product = "Debt collection"`,
after deduplication on `Complaint ID`. Always report the date range used.

| Metric | Definition | Notes |
|---|---|---|
| Complaint count | Number of distinct `complaint_id` | Base unit for everything |
| Sub-issue share | count(sub_issue = X) / count(complaints with non-null sub_issue) | State how many have no sub-issue |
| Complaints per 100k residents | count(state = S) / population(S) × 100,000 | Needs a census population table (TODO) |
| Response category share | count(company_response = R) / count(complaints with a final response) | Decide whether "In progress" is excluded |
| Timely response rate | count(timely = Yes) / count(timely not null) | |
| Relief rate | count(response ∈ {monetary relief, non-monetary relief}) / count(closed) | |
| Month-over-month change | (count_m − count_{m−1}) / count_{m−1} | Recent months are incomplete |

**Interpretation rule:** counts reflect complaints consumers chose to file and the CFPB chose
to publish. They do not measure company quality, market share or true prevalence.

> TODO(Zahraa): finalise denominators once the curated layer exists.
