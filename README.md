# Fraud / Anomaly Monitoring & Investigation System

## Author

Komal Kaur

---

## Project Objective

Build a fraud monitoring framework for an e-commerce platform.

The system identifies suspicious behavior such as:

- Coupon abuse
- Repeated payment failures
- COD return-to-origin losses
- Suspicious device or location reuse
- Shared device activity

The system prioritizes risky transactions for investigation and supports fraud monitoring decisions.

---

## North Star Metric

### Estimated Fraud Loss Prevented (₹)

```text
Preventable Loss = High Risk Loss Exposure × 70%
```

This metric links fraud detection directly with financial impact.

---

## Dataset Summary

| Metric | Value |
|---|---:|
| Total Orders Processed | 3,951 |
| Total Users | 1,970 |
| High Risk Orders | 395 |
| Medium Risk Orders | 1,094 |
| Low Risk Orders | 2,462 |
| Fraud Density (%) | 10.0% |
| Investigation Queue Size | 1,489 |

---

## Financial Exposure

| Metric | Value |
|---|---:|
| Total Fraud Loss Exposure | ₹24,601,828.66 |
| Estimated Preventable Loss (70% assumption) | ₹2,018,580.31 |

> Preventable loss is estimated using a 70% prevention assumption on high-risk loss exposure.

---

## Fraud Signal Engineering

Fraud signals used in the scoring system:

- `discount_amount`
- `coupon_id`
- `coupon_discount_pct`
- `shipping_pincode`
- `device_reuse_count`
- `pincode_reuse_count`
- `risk_score`
- `risk_band`
- `late_night_order_flag`
- `high_discount_flag`
- `cod_flag`
- `device_reuse_flag`
- `shared_ip_flag`
- `high_session_burst_flag`
- `pincode_reuse_flag`
- `qty_outlier_flag`
- `payment_fail_flag`
- `new_user_flag`
- `rto_flag`
- `high_user_rto_flag`

---

## Risk Scoring Model

Each order receives a fraud risk score between 0 and 100.

### Risk Bands

| Risk Band | Meaning | Recommended Action |
|---|---|---|
| Low Risk | Normal customer behavior | Allow |
| Medium Risk | Suspicious behavior | Monitor / Payment re-verification |
| High Risk | Strong fraud indicators | Manual verification + customer call |

Orders in the High Risk category are prioritized for investigation.

---

## Curated Datasets

### `fact_orders_enriched.csv`

Transaction-level dataset with fraud signals, risk score, and risk band.

### `fact_user_risk_weekly.csv`

Weekly aggregation of user risk behaviour.

### `investigation_queue.csv`

Ranked operational queue of suspicious orders for investigation.

---

## Generated Dataset Files

- `data/fact_orders_enriched.csv`: 3,951 rows, 38 columns
- `data/fact_user_risk_weekly.csv`: 3,816 rows, 12 columns
- `data/investigation_queue.csv`: 1,489 rows, 18 columns

---

## ETL Pipeline

The ETL pipeline performs:

1. Data extraction from raw datasets
2. Schema validation
3. Data quality audit
4. Missing value handling
5. Duplicate resolution
6. Fraud signal engineering
7. Risk score calculation
8. Investigation queue generation
9. Executive monitoring metrics

### Pipeline Execution Command

```bash
python etl/etl_pipeline.py
```

---

## Key Fraud Patterns Identified

### Coupon Abuse

Multiple users exploiting high-discount promotions.

### Payment Failure Behavior

Repeated payment failures before success may indicate card testing.

### COD Return-to-Origin Risk

Cash on Delivery orders sometimes lead to logistics losses.

### New User Fraud

New accounts tend to show higher fraud probability.

### Shared Device Activity

Multiple accounts ordering from the same device may indicate fraud rings.

---

## Dashboard

The fraud monitoring dashboard contains four analytical views:

### 1. Executive Summary

- Refund loss exposure
- RTO rate
- Payment failure rate
- Coupon abuse rate
- Estimated preventable fraud loss
- Total flagged orders

### 2. Fraud Drivers & Patterns

- Fraud loss / exposure by category
- Risk distribution by payment method
- Coupon abuse patterns
- Device and payment risk patterns

### 3. Investigation Queue

- Filter by risk band, city tier, channel, and coupon
- Searchable table with order ID
- Top fraud reasons
- Recommended action

### 4. Controls & Impact

- Projected prevented loss scenario
- Expected manual review volume
- Experiment plan summary
- Control strategy and success threshold

---

## Technology Stack

- Python
- Pandas
- NumPy
- Logging
- Tableau
- Business Analytics
- Fraud Risk Scoring

---

## Project Structure

```text
KomalKaur_Capstone_FraudMonitoring/
│
├── data/
│   ├── fact_orders_enriched.csv
│   ├── fact_user_risk_weekly.csv
│   └── investigation_queue.csv
│
├── etl/
│   └── etl_pipeline.py
│
├── analysis/
│   └── analysis.ipynb
│
├── dashboard/
│   └── fraud_monitoring_dashboard.twbx
│
├── final_story/
│   └── Final_memo.pdf
│
└── README.md
```

---

## Recommended Actions

- Manual verification for high-risk orders
- Payment re-verification for suspicious payment behavior
- Coupon device limits to reduce coupon abuse
- COD OTP verification to reduce fake COD orders
- Continuous monitoring of payment failure and device reuse patterns

---

## How to Run

1. Clone or download this repository.
2. Install required Python libraries.
3. Run the ETL pipeline.
4. Open the Tableau workbook.
5. Review the four dashboard views.

```bash
pip install pandas numpy
python etl/etl_pipeline.py
```

---

## Disclaimer

This project is created for academic and portfolio purposes.

Any sensitive customer information should be anonymized before uploading to GitHub.