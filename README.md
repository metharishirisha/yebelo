# YEBELO Trading Analytics System

Real-time trading analytics system using Redpanda (Kafka), Python data ingestion, Rust RSI processor, and NextJS dashboard.

---

## Project Structure


yebelo-assignment/
│── .gitignore
│── README.md
│── docker-compose.yml
│── trades_data.csv
│── requirements.txt
│
├── ingestion/
│   ├── csv_to_redpanda.py
│   └── requirements.txt
│
├── backend-rust/
│   ├── Cargo.toml
│   └── src/
│       └── main.rs
│
├── bridge/
│   ├── package.json
│   └── index.js
│
├── frontend/
│   ├── package.json
│   └── src/
│       ├── pages/
│       └── components/
│
└── tools/
    ├── start-all.sh
    └── demo.sh


---


## Technologies Used

- **Docker** - Container orchestration
- **Redpanda** - Kafka-compatible streaming platform
- **Python 3.13** - Data ingestion scripting
- **confluent-kafka** - Python Kafka client
- **Rust 1.90** - High-performance RSI calculation
- **NextJS 14 + TypeScript** - Frontend dashboard (optional)
- **Recharts** - Data visualization

---

## Setup Instructions

### Prerequisites

- Docker Desktop (running)
- Python 3.8+
- Rust (from https://rustup.rs/) - for Phase 3
- Node.js 18+ (optional) - for Phase 4

### Phase 1: Start Redpanda
```powershell
# Start containers
docker-compose up -d

# Wait for health check
Start-Sleep -Seconds 15

# Verify running
docker-compose ps

Console: http://localhost:8081

# Create topics
docker exec redpanda rpk topic create trade-data --replicas 1 --partitions 1
docker exec redpanda rpk topic create rsi-data --replicas 1 --partitions 1

# Verify
docker exec redpanda rpk topic list

cd ingestion

# Setup virtual environment
python -m venv venv
.\venv\Scripts\Activate.ps1

# Install dependencies
pip install confluent-kafka

# Run ingestion
python csv_to_redpanda.py

Output:

Connected to Kafka at localhost:9092
Starting ingestion from ../trades_data.csv
Ingestion complete! Total: 5 messages

cd backend-rust
cargo build --release
cargo run --release

View Output:

1. Open: http://localhost:8081
2. Click "Topics" in sidebar
3. Click "trade-data" to view messages
4. Click "rsi-data" to view RSI calculations (when Phase 3 is running)

1. Docker Infrastructure

    Redpanda broker running on port 9092
    Redpanda Console UI on port 8081
    Persistent volumes for data storage

2. Kafka Topics

   trade-data - Receives CSV data
   rsi-data - Receives RSI calculations

3. Data Ingestion

    Reads CSV file with trading data
    Parses and validates rows
    Streams to Kafka in JSON format
    Successfully sent 5 messages

3. Data Visibility

    Messages visible in Redpanda Console
    Can query via command line
    Real-time monitoring available


Challenges Encountered

1. Python Compatibility

    kafka-python 2.0.2 incompatible with Python 3.13
    Solution: Used confluent-kafka instead
    pandas 2.1.4 incompatible with Python 3.13
    Solution: Removed pandas dependency (not actually used)

2. Rust Build Issues

    CMake not initially installed
    Solution: Installed CMake 4.1.2
    Windows path length limitation (260 characters)
    Attempted Solution: Move to C:\yebelo (shorter path)
    rdkafka-sys compilation still failing with OneDrive sync paths

AI Tools Used:

1. ChatGPT
2. Claude
