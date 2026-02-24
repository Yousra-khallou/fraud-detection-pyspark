# Log Analysis & Fraud Detection Pipeline with PySpark

A PySpark pipeline that analyzes banking transactions logs and detects fraudulent behavior using rule-based detection.

## Project Structure

```
fraud-detection-pyspark/
├── data/
│   └── transactions_logs.json   # Generated dataset (5000 transactions)
├── src/
│   ├── generate_logs.py         # Generates fake transaction dataset
│   ├── pipeline.py              # Main PySpark pipeline
│   ├── detection_rules.py       # 5 fraud detection rules
│   └── report.py                # Fraud score + final CSV report
├── output/
│   └── fraud_report.csv         # Final report with fraud scores
├── .gitignore
└── README.md
```

## Detection Rules

| Rule | Description | Flag |
|---|---|---|
| Night Time | Transaction between 2am and 5am | flag_night |
| Big Amount | Amount > 2x client average | flag_big_amount |
| Unusual Country | Country different from client usual country | flag_unusual_country |
| Velocity | More than 2 transactions in 10 minutes | flag_velocity |
| Multi IP | IP address different from client usual IP | flag_multi_ip |

## Fraud Score

Each transaction receives a score from 0 to 5 based on triggered rules.

| Score | Risk Level |
|---|---|
| 0 | NORMAL |
| 1 | LOW |
| 2 | MEDIUM |
| 3+ | HIGH |

## Results

- 5000 transactions analyzed
- 190 real fraudulent transactions in dataset
- 173 detected (91% detection rate)

## Technologies

- Python 3.11
- PySpark 3.x
- Pandas

## How to Run

1. Generate the dataset:
```bash
python src/generate_logs.py
```

2. Run the pipeline:
```bash
python -m src.pipeline
```

3. Generate the fraud report:
```bash
python -m src.report
```

## Concepts Used

- SparkSession
- DataFrame transformations
- Window Functions
- F.when / F.otherwise
- Timestamp manipulation
- Rule-based fraud detection