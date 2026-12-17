
# Real-Time Stock Market ETL Pipeline Using Spark Structured Streaming 📈


![System Architecture](02-ETL-Pipeline-Screenshots/01_system_architecture.png)

An end-to-end real-time market analytics pipeline built using **Kafka, Spark Structured Streaming, PostgreSQL, Airflow, and Grafana**, deployed on **AWS EC2**.

---

## 🏗️ System Architecture

### Data Sources (Dual-API Ingestion)
* **Finnhub WebSocket API:** Streams real-time trade ticks (`symbol`, `price`, `volume`, `event_time`) into Kafka for 1-minute live candle aggregation.
* **Twelve Data REST API:** Used by Apache Airflow to backfill the previous 24 hours of hourly OHLCV candles (`candles_1h_backfill`), ensuring complete historical context alongside live streaming data.

### Data Flow
1. **`finnhub_websocket_producer.py`** streams live Finnhub trades in real time.
2. **Kafka** stores normalized market events in the `market_ticks` topic.
3. **Spark Structured Streaming** reads the topic, handles late records using an event-time watermark, and builds **one-minute OHLCV candles**.
4. **Spark** upserts candles into **PostgreSQL** and refreshes `pair_analysis_24h`.
5. **Airflow** performs an initial backfill of the previous 24 hours of hourly candles to fill gaps in live coverage.
6. **Grafana** visualizes live candlesticks, trading volume, and per-symbol 24-hour market metrics.

---

## 🌐 Live AWS Demo
* **Grafana Dashboard:** [http://16.16.143.249:3000](http://16.16.143.249:3000) *(Hosted on AWS EC2)*

---

## 🧩 Core Components
* **Kafka & Zookeeper:** Real-time event ingestion and distributed buffering.
* **Spark Structured Streaming:** One-minute OHLCV, trade count, and VWAP aggregation.
* **PostgreSQL:** Operational storage for live candles, backfill history, and 24-hour reporting tables.
* **Airflow:** Automated one-time Twelve Data hourly-candle backfill (`finnhub_24h_hourly_backfill` DAG using TaskFlow API `@dag` and `@task.python`).
* **Grafana:** Real-time operational market monitoring dashboard.

### PostgreSQL Tables
* `candles_1m` – Live one-minute OHLCV candles.
* `candles_1h_backfill` – Hourly Twelve Data historical backfill candles.
* `pair_analysis_24h` – Latest rolling 24-hour market metrics per symbol.

---

## 📊 Grafana Dashboard Previews

![24 Hour Pair Analysis Summary](03-Grafana-Dashboards/24h_summary.png)

> **Note on Market Hours:** Although the pipeline tracks a rolling 24-hour window (`pair_analysis_24h`), regular US stock market trading hours (NYSE/NASDAQ) operate for **6.5 hours per day** (**8:00 PM – 2:30 AM IST** / 9:30 AM – 4:00 PM EST). Outside active market hours, dashboards reflect pre-market, after-hours, or the latest completed trading session data.

> **Note on Live Data:** Because the pipeline ingests real-time WebSocket ticks, minor price and volume fluctuations continuously update across 5-second dashboard refreshes during active market sessions.

### Real-Time Candlestick & Trading Volume (Per Symbol)

| Stock Candlestick (OHLC) | Trading Volume |
| :---: | :---: |
| **Apple Inc. (AAPL)**<br>![AAPL Candlestick](03-Grafana-Dashboards/01_aapl_candle.png) | **AAPL Volume**<br>![AAPL Volume](03-Grafana-Dashboards/02_aapl_vol.png) |
| **Amazon.com Inc. (AMZN)**<br>![AMZN Candlestick](03-Grafana-Dashboards/03_amzn_candle.png) | **AMZN Volume**<br>![AMZN Volume](03-Grafana-Dashboards/04_amzn_vol.png) |
| **Microsoft Corp. (MSFT)**<br>![MSFT Candlestick](03-Grafana-Dashboards/05_msft_candle.png) | **MSFT Volume**<br>![MSFT Volume](03-Grafana-Dashboards/06_msft_vol.png) |
| **NVIDIA Corp. (NVDA)**<br>![NVDA Candlestick](03-Grafana-Dashboards/07_nvda_candle.png) | **NVDA Volume**<br>![NVDA Volume](03-Grafana-Dashboards/08_nvda_vol.png) |
| **Tesla Inc. (TSLA)**<br>![TSLA Candlestick](03-Grafana-Dashboards/09_tsla_candle.png) | **TSLA Volume**<br>![TSLA Volume](03-Grafana-Dashboards/10_tsla_vol.png) |

---

## ⚙️ Airflow Orchestration & Historical Backfill

The `finnhub_24h_hourly_backfill` DAG orchestrates a one-time backfill (`fetch_hourly_candles` → `load_hourly_candles` → `refresh_24h_analysis`) to populate the `candles_1h_backfill` table and initialize the 24-hour summary view.

![Airflow DAG Graph](02-ETL-Pipeline-Screenshots/06_airflow_dag_graph.png)

<details>
<summary>🔍 View Airflow DAGs List Overview</summary>

![Airflow DAGs Overview](02-ETL-Pipeline-Screenshots/05_airflow_dags_dashboard.png)

</details>

---

## ⚡ Streaming Pipeline Execution (Producer, Consumer & Spark)

| Kafka Producer | Kafka Consumer | Spark Structured Streaming |
| :---: | :---: | :---: |
| ![Kafka Producer](02-ETL-Pipeline-Screenshots/02_kafka_producer.png) | ![Kafka Consumer](02-ETL-Pipeline-Screenshots/03_kafka_consumer.png) | ![Spark Streaming Stages](02-ETL-Pipeline-Screenshots/04_spark_streaming_stages.png) |

* **Kafka Producer (`finnhub_websocket_producer.py`):** Connects to Finnhub, receives live trade updates (`symbol`, `price`, `volume`, `event_time`), and sends them as JSON messages to the `market_ticks` Kafka topic.
* **Kafka Consumer (`market_ticks` Verification):** Reads messages from the `market_ticks` topic to verify that live data is arriving properly before Spark processes it.
* **Spark Structured Streaming (`spark_streaming.py`):** Reads live data batches from Kafka, handles delayed records using a watermark, calculates 1-minute OHLCV candles and VWAP, and saves the updated results into PostgreSQL without duplicates.
