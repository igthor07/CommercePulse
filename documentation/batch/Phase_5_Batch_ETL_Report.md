# CommercePulse — Phase 5 Relational Batch ETL

## Actual validated results

| Metric | Actual |
|---|---:|
| Source/Silver rows across seven tables | 14,328,942 |
| Scoped orders | 956,777 |
| Delivered orders | 901,762 |
| Gross delivered sales | 412,227,661.50 |
| Refunds linked to delivered orders | 35,640,502.85 |
| Net delivered sales | 376,587,158.65 |
| Observed order dates | 2024-01-01 to 2026-08-18 |
| Covered festival windows | 7 |
| Festive gross delivered sales | 40,969,422.02 |
| Festive share of gross delivered sales | 9.94% |
| Comparable YTD through | 08-18 |
| Scoped return records | 356,174 |
| Scoped tickets | 62,281 |
| Completed tickets | 46,917 |
| Scoped sessions | 6,632,555 |
| Validation | PASS |

## Silver Delta tables

| Table | Rows |
|---|---:|
| customers | 1,000,000 |
| orders | 1,075,683 |
| products | 50,000 |
| order_items | 4,280,732 |
| sessions | 7,455,296 |
| returns | 400,293 |
| support_tickets | 66,938 |

## Gold Delta tables

| Table | Rows |
|---|---:|
| order_fact | 956,777 |
| sales_kpis | 1 |
| monthly_sales | 32 |
| regional_sales | 6 |
| segment_sales | 4 |
| order_status | 4 |
| festival_sales | 7 |
| matched_ytd_sales | 3 |
| category_sales | 6 |
| refunds_by_reason | 24 |
| support_summary | 24 |
| session_conversion | 15 |

## Implementation and limitations

- Seven full-history Silver snapshots; Gold order cohort 2024–2026, child returns/tickets linked to that order cohort without filtering their own dates.
- Existing Phase 4 web-event outputs, raw datasets and Kafka checkpoints are not modified. The two synthetic datasets are never joined.
- Source counts, primary keys, selected foreign keys and order/line checks are enforced. Critical invalid data stops the job rather than silently dropping records. Optional values remain; no relational quarantine table is created.
- Currency unknown. Amounts normalized to decimal(20,2), original values retained in Silver. Order totals and line sums may differ by up to 0.01 per order. Net delivered sales are not profit or accounting revenue.
- Order-grain fact joins aggregated refunds/items/tickets before enrichment to avoid fan-out. Category sales use line totals separately.
- Session conversion uses source flags with known flags as denominator. It is not inferred from the independent web-event dataset.
- Festival dates reuse Phase 4 calendar. Only fully bounded inclusive +/-7-day windows; coverage is based on min/max order dates, not proof of complete observation or causation.
- UTC processing convention; source timezone is not established. Partial 2026 requires matched YTD comparisons.
- Local[2], 3 GB default JVM heap, disk persistence and 32 shuffle partitions; snapshots overwrite per-table transactionally, not atomically across all outputs.
- Validation covers key sets, selected source fields, relationships and aggregate reconciliations, not every derived field or every possible data quality issue.
- Git commit/push and deployment must be verified separately.

## Final technical verification

- All seven Silver Delta tables verified.
- All twelve Gold Delta tables verified.
- All nineteen Delta transaction logs verified.
- Spark JVM heap: 3072 MiB.
- Entire pipeline completed without memory errors.
- Phase 4 web-event outputs remain separate.

## Silver storage consumption

| Table | Disk usage |
|---|---:|
| customers | 14 MiB |
| order_items | 96 MiB |
| orders | 27 MiB |
| products | 1.2 MiB |
| returns | 11 MiB |
| sessions | 80 MiB |
| support_tickets | 1.3 MiB |

Gold order_fact storage: 44 MiB.

End-to-end validation: PASS.
