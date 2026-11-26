# CommercePulse
## Phase 1 - Dataset Profiling Report

Generated: 2026-11-26 18:31:17.370578

## Project Objective

Cloud-based big data platform for festive e-commerce
intelligence and customer behaviour analytics.

## Technology

- Apache Spark
- PySpark
- Python
- Parquet
- WSL Ubuntu

## Dataset Inventory

| Dataset | Records |
|---|---:|
| customers | 1,000,000 |
| orders | 1,075,683 |
| products | 50,000 |
| order_items | 4,280,732 |
| sessions | 7,455,296 |
| returns | 400,293 |
| support_tickets | 66,938 |
| Web Events | 50,000,000 |

## Analysis Scope

- Selected order years: 2024-2026
- Orders data ends on 18 August 2026.
- Web events and relational data are separate sources.

## Key Performance Indicators

| Metric | Value |
|---|---:|
| Filtered orders | 956,777 |
| Delivered orders | 901,762 |
| Web events | 50,000,000 |
| Unique web users | 2,000,000 |
| Unique web sessions | 4,999,776 |
| Gross Delivered Sales | 412,227,661.47 |
| Delivered Order Refunds | 35,640,502.85 |
| Net Delivered Sales | 376,587,158.62 |

## Data Quality Assessment

| Validation | Violations |
|---|---:|
| Duplicate Order Ids | 0 |
| Invalid Order Values | 0 |
| Amount Mismatches | 0 |
| Item Count Mismatches | 0 |
| Orders Without Items | 0 |
| Return Date Violations | 0 |
| Signup Date Violations | 0 |
| Session Date Violations | 0 |
| Ticket Date Violations | 0 |
| orders_customers | 0 |
| orders_sessions | 0 |
| items_orders | 0 |
| items_products | 0 |
| returns_items | 0 |
| tickets_orders | 0 |
| Duplicate event IDs | 0 |
| Invalid timestamps | 0 |
| Sessions with multiple users | 4,997,535 |

## Duration Anomalies

- negative: 0
- above_1_hour: 165032
- above_24_hours: 2641

## Festive Season Analysis

Festival windows cover seven days before and after
each selected festival.

Festive sales contribution: 9.94%

## Detailed E-commerce Profiling

### Record Counts

```json
{
  "customers": 1000000,
  "orders": 1075683,
  "products": 50000,
  "order_items": 4280732,
  "sessions": 7455296,
  "returns": 400293,
  "support_tickets": 66938
}
```

### Schemas

```json
{
  "customers": [
    [
      "customer_id",
      "string"
    ],
    [
      "signup_date",
      "string"
    ],
    [
      "region",
      "string"
    ],
    [
      "segment",
      "string"
    ],
    [
      "lifetime_orders",
      "int"
    ],
    [
      "lifetime_spend",
      "float"
    ],
    [
      "email_domain",
      "string"
    ]
  ],
  "orders": [
    [
      "order_id",
      "string"
    ],
    [
      "customer_id",
      "string"
    ],
    [
      "session_id",
      "string"
    ],
    [
      "order_date",
      "string"
    ],
    [
      "status",
      "string"
    ],
    [
      "item_count",
      "int"
    ],
    [
      "order_total",
      "float"
    ],
    [
      "payment_method",
      "string"
    ]
  ],
  "products": [
    [
      "product_id",
      "string"
    ],
    [
      "category",
      "string"
    ],
    [
      "subcategory",
      "string"
    ],
    [
      "price",
      "float"
    ],
    [
      "cost",
      "float"
    ],
    [
      "brand",
      "string"
    ],
    [
      "launch_date",
      "string"
    ],
    [
      "avg_rating",
      "float"
    ]
  ],
  "order_items": [
    [
      "order_item_id",
      "string"
    ],
    [
      "order_id",
      "string"
    ],
    [
      "product_id",
      "string"
    ],
    [
      "quantity",
      "int"
    ],
    [
      "unit_price",
      "float"
    ],
    [
      "line_total",
      "float"
    ]
  ],
  "sessions": [
    [
      "session_id",
      "string"
    ],
    [
      "customer_id",
      "string"
    ],
    [
      "session_start",
      "string"
    ],
    [
      "device",
      "string"
    ],
    [
      "channel",
      "string"
    ],
    [
      "pages_viewed",
      "int"
    ],
    [
      "converted",
      "boolean"
    ]
  ],
  "returns": [
    [
      "return_id",
      "string"
    ],
    [
      "order_id",
      "string"
    ],
    [
      "order_item_id",
      "string"
    ],
    [
      "product_id",
      "string"
    ],
    [
      "return_date",
      "string"
    ],
    [
      "reason",
      "string"
    ],
    [
      "refund_amount",
      "float"
    ]
  ],
  "support_tickets": [
    [
      "ticket_id",
      "string"
    ],
    [
      "customer_id",
      "string"
    ],
    [
      "order_id",
      "string"
    ],
    [
      "created_date",
      "string"
    ],
    [
      "category",
      "string"
    ],
    [
      "priority",
      "string"
    ],
    [
      "status",
      "string"
    ],
    [
      "resolution_days",
      "int"
    ]
  ]
}
```

### Filtered Orders

```json
956777
```

### Delivered Orders

```json
901762
```

### Missing Values

```json
{
  "order_id": 0,
  "customer_id": 0,
  "session_id": 0,
  "order_date": 0,
  "status": 0,
  "item_count": 0,
  "order_total": 0,
  "payment_method": 0
}
```

### Duplicate Order Ids

```json
0
```

### Foreign Key Checks

```json
{
  "orders_customers": 0,
  "orders_sessions": 0,
  "items_orders": 0,
  "items_products": 0,
  "returns_items": 0,
  "tickets_orders": 0
}
```

### Invalid Order Values

```json
0
```

### Amount Mismatches

```json
0
```

### Item Count Mismatches

```json
0
```

### Orders Without Items

```json
0
```

### Return Date Violations

```json
0
```

### Signup Date Violations

```json
0
```

### Session Date Violations

```json
0
```

### Ticket Date Violations

```json
0
```

### Order Status

```json
[
  {
    "status": "shipped",
    "count": 8943
  },
  {
    "status": "cancelled",
    "count": 37854
  },
  {
    "status": "delivered",
    "count": 901762
  },
  {
    "status": "returned",
    "count": 8218
  }
]
```

### Payment Methods

```json
[
  {
    "payment_method": "card",
    "count": 191223
  },
  {
    "payment_method": "googlepay",
    "count": 191081
  },
  {
    "payment_method": "giftcard",
    "count": 191143
  },
  {
    "payment_method": "applepay",
    "count": 191373
  },
  {
    "payment_method": "paypal",
    "count": 191957
  }
]
```

### Monthly Sales

```json
[
  {
    "year": 2024,
    "month": 1,
    "orders": 11052,
    "sales": 5030727.54,
    "aov": 455.19
  },
  {
    "year": 2024,
    "month": 2,
    "orders": 10743,
    "sales": 4958719.23,
    "aov": 461.58
  },
  {
    "year": 2024,
    "month": 3,
    "orders": 12185,
    "sales": 5565701.57,
    "aov": 456.77
  },
  {
    "year": 2024,
    "month": 4,
    "orders": 12457,
    "sales": 5746822.94,
    "aov": 461.33
  },
  {
    "year": 2024,
    "month": 5,
    "orders": 13412,
    "sales": 6078489.51,
    "aov": 453.21
  },
  {
    "year": 2024,
    "month": 6,
    "orders": 13723,
    "sales": 6232454.78,
    "aov": 454.16
  },
  {
    "year": 2024,
    "month": 7,
    "orders": 15045,
    "sales": 6819367.82,
    "aov": 453.26
  },
  {
    "year": 2024,
    "month": 8,
    "orders": 15588,
    "sales": 7194318.58,
    "aov": 461.53
  },
  {
    "year": 2024,
    "month": 9,
    "orders": 16274,
    "sales": 7476874.74,
    "aov": 459.44
  },
  {
    "year": 2024,
    "month": 10,
    "orders": 17299,
    "sales": 7922785.51,
    "aov": 457.99
  },
  {
    "year": 2024,
    "month": 11,
    "orders": 17425,
    "sales": 7914545.7,
    "aov": 454.21
  },
  {
    "year": 2024,
    "month": 12,
    "orders": 18853,
    "sales": 8610351.26,
    "aov": 456.71
  },
  {
    "year": 2025,
    "month": 1,
    "orders": 20149,
    "sales": 9227675.2,
    "aov": 457.97
  },
  {
    "year": 2025,
    "month": 2,
    "orders": 19084,
    "sales": 8787986.89,
    "aov": 460.49
  },
  {
    "year": 2025,
    "month": 3,
    "orders": 22137,
    "sales": 10192131.7,
    "aov": 460.41
  },
  {
    "year": 2025,
    "month": 4,
    "orders": 22696,
    "sales": 10399600.33,
    "aov": 458.21
  },
  {
    "year": 2025,
    "month": 5,
    "orders": 24360,
    "sales": 11129401.11,
    "aov": 456.87
  },
  {
    "year": 2025,
    "month": 6,
    "orders": 24953,
    "sales": 11433978.96,
    "aov": 458.22
  },
  {
    "year": 2025,
    "month": 7,
    "orders": 27215,
    "sales": 12389274.6,
    "aov": 455.24
  },
  {
    "year": 2025,
    "month": 8,
    "orders": 28573,
    "sales": 13034163.78,
    "aov": 456.17
  },
  {
    "year": 2025,
    "month": 9,
    "orders": 29444,
    "sales": 13281757.64,
    "aov": 451.09
  },
  {
    "year": 2025,
    "month": 10,
    "orders": 32586,
    "sales": 14871798.16,
    "aov": 456.39
  },
  {
    "year": 2025,
    "month": 11,
    "orders": 32869,
    "sales": 15020319.47,
    "aov": 456.98
  },
  {
    "year": 2025,
    "month": 12,
    "orders": 36089,
    "sales": 16555005.0,
    "aov": 458.73
  },
  {
    "year": 2026,
    "month": 1,
    "orders": 38942,
    "sales": 17747479.44,
    "aov": 455.74
  },
  {
    "year": 2026,
    "month": 2,
    "orders": 37347,
    "sales": 17176104.43,
    "aov": 459.91
  },
  {
    "year": 2026,
    "month": 3,
    "orders": 45142,
    "sales": 20674071.92,
    "aov": 457.98
  },
  {
    "year": 2026,
    "month": 4,
    "orders": 47616,
    "sales": 21803104.92,
    "aov": 457.89
  },
  {
    "year": 2026,
    "month": 5,
    "orders": 53944,
    "sales": 24579088.79,
    "aov": 455.64
  },
  {
    "year": 2026,
    "month": 6,
    "orders": 59562,
    "sales": 27258432.67,
    "aov": 457.65
  },
  {
    "year": 2026,
    "month": 7,
    "orders": 74297,
    "sales": 33955572.07,
    "aov": 457.02
  },
  {
    "year": 2026,
    "month": 8,
    "orders": 50701,
    "sales": 23159555.22,
    "aov": 456.79
  }
]
```

### Sales Kpis

```json
{
  "gross_delivered_sales": 412227661.47,
  "delivered_order_refunds": 35640502.85,
  "net_delivered_sales": 376587158.62
}
```

### Category Sales

```json
[
  {
    "category": "Home",
    "quantity": 1632789,
    "sales": 71507871.98
  },
  {
    "category": "Beauty",
    "quantity": 1269353,
    "sales": 31716919.07
  },
  {
    "category": "Apparel",
    "quantity": 2521015,
    "sales": 78763677.67
  },
  {
    "category": "Toys",
    "quantity": 718934,
    "sales": 15758371.74
  },
  {
    "category": "Electronics",
    "quantity": 1801619,
    "sales": 169721092.0
  },
  {
    "category": "Sports",
    "quantity": 1085734,
    "sales": 44759729.04
  }
]
```

### Customer Segments

```json
[
  {
    "segment": "vip",
    "orders": 451705,
    "customers": 69457,
    "aov": 547.52,
    "purchase_frequency": 6.5
  },
  {
    "segment": "new",
    "orders": 42744,
    "customers": 40685,
    "aov": 261.69,
    "purchase_frequency": 1.05
  },
  {
    "segment": "casual",
    "orders": 149892,
    "customers": 121776,
    "aov": 318.88,
    "purchase_frequency": 1.23
  },
  {
    "segment": "loyal",
    "orders": 312436,
    "customers": 147058,
    "aov": 411.0,
    "purchase_frequency": 2.12
  }
]
```

### Regional Orders

```json
[
  {
    "region": "Midwest",
    "count": 159949
  },
  {
    "region": "Southwest",
    "count": 158924
  },
  {
    "region": "Northwest",
    "count": 160263
  },
  {
    "region": "West",
    "count": 159512
  },
  {
    "region": "Northeast",
    "count": 158452
  },
  {
    "region": "Southeast",
    "count": 159677
  }
]
```

### Conversion By Device

```json
[
  {
    "device": "mobile",
    "sessions": 4111964,
    "converted_sessions": 592630,
    "conversion_rate": 14.41
  },
  {
    "device": "tablet",
    "sessions": 530398,
    "converted_sessions": 76442,
    "conversion_rate": 14.41
  },
  {
    "device": "desktop",
    "sessions": 1990193,
    "converted_sessions": 287705,
    "conversion_rate": 14.46
  }
]
```

### Conversion By Channel

```json
[
  {
    "channel": "direct",
    "sessions": 994473,
    "converted_sessions": 143336,
    "conversion_rate": 14.41
  },
  {
    "channel": "email",
    "sessions": 1193103,
    "converted_sessions": 171899,
    "conversion_rate": 14.41
  },
  {
    "channel": "organic",
    "sessions": 1990596,
    "converted_sessions": 287349,
    "conversion_rate": 14.44
  },
  {
    "channel": "paid",
    "sessions": 1459274,
    "converted_sessions": 210692,
    "conversion_rate": 14.44
  },
  {
    "channel": "social",
    "sessions": 995109,
    "converted_sessions": 143501,
    "conversion_rate": 14.42
  }
]
```

### Return Reasons

```json
[
  {
    "reason": "not as described",
    "count": 58901
  },
  {
    "reason": "arrived late",
    "count": 59354
  },
  {
    "reason": "changed mind",
    "count": 59425
  },
  {
    "reason": "wrong size",
    "count": 59654
  },
  {
    "reason": "defective",
    "count": 58997
  },
  {
    "reason": "better price elsewhere",
    "count": 59843
  }
]
```

### Category Refunds

```json
[
  {
    "category": "Home",
    "returns": 34381,
    "refund": 3804827.43
  },
  {
    "category": "Beauty",
    "returns": 21436,
    "refund": 1323142.28
  },
  {
    "category": "Apparel",
    "returns": 192790,
    "refund": 15030335.72
  },
  {
    "category": "Toys",
    "returns": 15020,
    "refund": 829745.58
  },
  {
    "category": "Electronics",
    "returns": 60491,
    "refund": 14248126.01
  },
  {
    "category": "Sports",
    "returns": 32056,
    "refund": 3301263.56
  }
]
```

### Support Categories

```json
[
  {
    "category": "returns",
    "count": 10590
  },
  {
    "category": "billing",
    "count": 21548
  },
  {
    "category": "account",
    "count": 7549
  },
  {
    "category": "complaint",
    "count": 7489
  },
  {
    "category": "product question",
    "count": 7515
  },
  {
    "category": "shipping",
    "count": 7590
  }
]
```

### Support Status

```json
[
  {
    "status": "closed",
    "count": 18689
  },
  {
    "status": "open",
    "count": 6120
  },
  {
    "status": "in_progress",
    "count": 9244
  },
  {
    "status": "resolved",
    "count": 28228
  }
]
```

### Support Resolution

```json
[
  {
    "category": "returns",
    "completed": 7953,
    "avg_days": 7.0
  },
  {
    "category": "billing",
    "completed": 16240,
    "avg_days": 6.95
  },
  {
    "category": "account",
    "completed": 5660,
    "avg_days": 6.96
  },
  {
    "category": "complaint",
    "completed": 5660,
    "avg_days": 6.97
  },
  {
    "category": "product question",
    "completed": 5658,
    "avg_days": 6.94
  },
  {
    "category": "shipping",
    "completed": 5746,
    "avg_days": 6.97
  }
]
```

### Festival Sales

```json
[
  {
    "festival": "Diwali",
    "festival_year": 2025,
    "orders": 15935,
    "sales": 7285384.57,
    "aov": 457.19
  },
  {
    "festival": "Christmas",
    "festival_year": 2025,
    "orders": 17923,
    "sales": 8249458.9,
    "aov": 460.27
  },
  {
    "festival": "Holi",
    "festival_year": 2026,
    "orders": 20991,
    "sales": 9610719.22,
    "aov": 457.85
  },
  {
    "festival": "Holi",
    "festival_year": 2025,
    "orders": 10706,
    "sales": 4956887.9,
    "aov": 463.0
  },
  {
    "festival": "Diwali",
    "festival_year": 2024,
    "orders": 8664,
    "sales": 3972322.12,
    "aov": 458.49
  },
  {
    "festival": "Christmas",
    "festival_year": 2024,
    "orders": 9193,
    "sales": 4204736.93,
    "aov": 457.38
  },
  {
    "festival": "Holi",
    "festival_year": 2024,
    "orders": 5941,
    "sales": 2689912.38,
    "aov": 452.77
  }
]
```

### Festive Sales Contribution Pct

```json
9.94
```

## Detailed Web Events Profiling

### Total Events

```json
50000000
```

### Expected Events

```json
50000000
```

### Schema

```json
[
  [
    "event_id",
    "string"
  ],
  [
    "session_id",
    "string"
  ],
  [
    "user_id",
    "string"
  ],
  [
    "event_type",
    "string"
  ],
  [
    "page_url",
    "string"
  ],
  [
    "device_type",
    "string"
  ],
  [
    "event_timestamp",
    "string"
  ],
  [
    "session_duration_sec",
    "int"
  ]
]
```

### Missing Values

```json
{
  "event_id": 0,
  "session_id": 0,
  "user_id": 0,
  "event_type": 0,
  "page_url": 0,
  "device_type": 0,
  "event_timestamp": 0,
  "session_duration_sec": 0
}
```

### Duplicate Event Ids

```json
0
```

### Invalid Timestamps

```json
0
```

### Date Coverage

```json
{
  "earliest": "2024-01-01 00:00:04",
  "latest": "2026-07-31 23:59:45"
}
```

### Unique Entities

```json
{
  "unique_users": 2000000,
  "unique_sessions": 4999776
}
```

### Event Types

```json
[
  {
    "event_type": "page_view",
    "count": 16998150
  },
  {
    "event_type": "click",
    "count": 12001905
  },
  {
    "event_type": "scroll",
    "count": 7002441
  },
  {
    "event_type": "search",
    "count": 3997840
  },
  {
    "event_type": "add_to_cart",
    "count": 2998943
  },
  {
    "event_type": "login",
    "count": 2251456
  },
  {
    "event_type": "checkout_start",
    "count": 1500949
  },
  {
    "event_type": "logout",
    "count": 1499669
  },
  {
    "event_type": "remove_from_cart",
    "count": 1000209
  },
  {
    "event_type": "purchase",
    "count": 748438
  }
]
```

### Device Distribution

```json
[
  {
    "device_type": "mobile",
    "count": 29000158
  },
  {
    "device_type": "tablet",
    "count": 4002923
  },
  {
    "device_type": "desktop",
    "count": 16996919
  }
]
```

### Monthly Distribution

```json
[
  {
    "year": 2024,
    "month": 1,
    "count": 1645556
  },
  {
    "year": 2024,
    "month": 2,
    "count": 1538364
  },
  {
    "year": 2024,
    "month": 3,
    "count": 1642425
  },
  {
    "year": 2024,
    "month": 4,
    "count": 1591478
  },
  {
    "year": 2024,
    "month": 5,
    "count": 1642386
  },
  {
    "year": 2024,
    "month": 6,
    "count": 1587933
  },
  {
    "year": 2024,
    "month": 7,
    "count": 1644025
  },
  {
    "year": 2024,
    "month": 8,
    "count": 1644965
  },
  {
    "year": 2024,
    "month": 9,
    "count": 1590204
  },
  {
    "year": 2024,
    "month": 10,
    "count": 1641126
  },
  {
    "year": 2024,
    "month": 11,
    "count": 1591117
  },
  {
    "year": 2024,
    "month": 12,
    "count": 1642152
  },
  {
    "year": 2025,
    "month": 1,
    "count": 1644423
  },
  {
    "year": 2025,
    "month": 2,
    "count": 1483854
  },
  {
    "year": 2025,
    "month": 3,
    "count": 1643839
  },
  {
    "year": 2025,
    "month": 4,
    "count": 1592185
  },
  {
    "year": 2025,
    "month": 5,
    "count": 1645505
  },
  {
    "year": 2025,
    "month": 6,
    "count": 1589874
  },
  {
    "year": 2025,
    "month": 7,
    "count": 1642181
  },
  {
    "year": 2025,
    "month": 8,
    "count": 1643841
  },
  {
    "year": 2025,
    "month": 9,
    "count": 1592479
  },
  {
    "year": 2025,
    "month": 10,
    "count": 1643676
  },
  {
    "year": 2025,
    "month": 11,
    "count": 1590238
  },
  {
    "year": 2025,
    "month": 12,
    "count": 1644875
  },
  {
    "year": 2026,
    "month": 1,
    "count": 1643094
  },
  {
    "year": 2026,
    "month": 2,
    "count": 1484823
  },
  {
    "year": 2026,
    "month": 3,
    "count": 1644459
  },
  {
    "year": 2026,
    "month": 4,
    "count": 1590244
  },
  {
    "year": 2026,
    "month": 5,
    "count": 1642823
  },
  {
    "year": 2026,
    "month": 6,
    "count": 1590190
  },
  {
    "year": 2026,
    "month": 7,
    "count": 1645666
  }
]
```

### Duration Statistics

```json
[
  {
    "summary": "count",
    "session_duration_sec": "50000000"
  },
  {
    "summary": "mean",
    "session_duration_sec": "152.459708"
  },
  {
    "summary": "stddev",
    "session_duration_sec": "15067.910679728446"
  },
  {
    "summary": "min",
    "session_duration_sec": "5"
  },
  {
    "summary": "max",
    "session_duration_sec": "91125309"
  }
]
```

### Duration Percentiles

```json
[
  16.0,
  36.0,
  91.0,
  408.0,
  1492.0,
  91125309.0
]
```

### Duration Anomalies

```json
{
  "negative": 0,
  "above_1_hour": 165032,
  "above_24_hours": 2641
}
```

### Multi User Sessions

```json
4997535
```

### Top Pages

```json
[
  {
    "page_url": "/category/home",
    "count": 1064313
  },
  {
    "page_url": "/deals",
    "count": 1064076
  },
  {
    "page_url": "/",
    "count": 1063478
  },
  {
    "page_url": "/category/apparel",
    "count": 1063295
  },
  {
    "page_url": "/products",
    "count": 1063145
  },
  {
    "page_url": "/blog/post",
    "count": 1062848
  },
  {
    "page_url": "/category/electronics",
    "count": 1062744
  },
  {
    "page_url": "/account/orders",
    "count": 1062699
  },
  {
    "page_url": "/help",
    "count": 1062064
  },
  {
    "page_url": "/cart",
    "count": 1061803
  },
  {
    "page_url": "/search",
    "count": 1061774
  },
  {
    "page_url": "/blog",
    "count": 1061632
  },
  {
    "page_url": "/account",
    "count": 1061470
  },
  {
    "page_url": "/products/detail",
    "count": 1061116
  },
  {
    "page_url": "/login",
    "count": 1061052
  },
  {
    "page_url": "/checkout",
    "count": 1060641
  }
]
```

### Events By Device

```json
[
  {
    "event_type": "checkout_start",
    "device_type": "tablet",
    "count": 120406
  },
  {
    "event_type": "login",
    "device_type": "mobile",
    "count": 1306835
  },
  {
    "event_type": "remove_from_cart",
    "device_type": "tablet",
    "count": 79686
  },
  {
    "event_type": "page_view",
    "device_type": "tablet",
    "count": 1361937
  },
  {
    "event_type": "click",
    "device_type": "desktop",
    "count": 4080204
  },
  {
    "event_type": "logout",
    "device_type": "mobile",
    "count": 869361
  },
  {
    "event_type": "checkout_start",
    "device_type": "mobile",
    "count": 870760
  },
  {
    "event_type": "logout",
    "device_type": "desktop",
    "count": 510135
  },
  {
    "event_type": "checkout_start",
    "device_type": "desktop",
    "count": 509783
  },
  {
    "event_type": "add_to_cart",
    "device_type": "desktop",
    "count": 1018228
  },
  {
    "event_type": "purchase",
    "device_type": "mobile",
    "count": 434690
  },
  {
    "event_type": "add_to_cart",
    "device_type": "mobile",
    "count": 1739995
  },
  {
    "event_type": "login",
    "device_type": "tablet",
    "count": 179740
  },
  {
    "event_type": "search",
    "device_type": "tablet",
    "count": 319558
  },
  {
    "event_type": "add_to_cart",
    "device_type": "tablet",
    "count": 240720
  },
  {
    "event_type": "click",
    "device_type": "tablet",
    "count": 960095
  },
  {
    "event_type": "scroll",
    "device_type": "mobile",
    "count": 4059603
  },
  {
    "event_type": "purchase",
    "device_type": "desktop",
    "count": 253861
  },
  {
    "event_type": "search",
    "device_type": "desktop",
    "count": 1359217
  },
  {
    "event_type": "remove_from_cart",
    "device_type": "mobile",
    "count": 579437
  },
  {
    "event_type": "page_view",
    "device_type": "mobile",
    "count": 9858806
  },
  {
    "event_type": "login",
    "device_type": "desktop",
    "count": 764881
  },
  {
    "event_type": "remove_from_cart",
    "device_type": "desktop",
    "count": 341086
  },
  {
    "event_type": "click",
    "device_type": "mobile",
    "count": 6961606
  },
  {
    "event_type": "scroll",
    "device_type": "tablet",
    "count": 560721
  },
  {
    "event_type": "scroll",
    "device_type": "desktop",
    "count": 2382117
  },
  {
    "event_type": "purchase",
    "device_type": "tablet",
    "count": 59887
  },
  {
    "event_type": "page_view",
    "device_type": "desktop",
    "count": 5777407
  },
  {
    "event_type": "search",
    "device_type": "mobile",
    "count": 2319065
  },
  {
    "event_type": "logout",
    "device_type": "tablet",
    "count": 120173
  }
]
```

## Limitations and Decisions

- Both datasets contain synthetic data.
- User IDs and session IDs cannot be joined across sources.
- Dataset currency has not been confirmed.
- Delivered sales are not complete accounting revenue.
- 2026 is an incomplete analysis year.
- Festival tagging indicates calendar proximity.
- Festival sales do not prove causal festival impact.
- Session duration outliers require Silver-layer treatment.
- Duration thresholds are investigative, not final rules.
- Data quality checks do not establish complete data validity.
- Raw datasets remain unchanged.

## Next Phase

Phase 2 - Apache Kafka setup and event ingestion.