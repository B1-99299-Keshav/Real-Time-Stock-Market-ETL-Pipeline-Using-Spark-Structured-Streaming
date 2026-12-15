
Real-Time Stock Market ETL Pipeline Using Spark Structured Streaming 📈

An end-to-end real-time market analytics pipeline built using Kafka, Spark Structured Streaming, PostgreSQL, Airflow, and Grafana, deployed on AWS EC2.

System Architecture


Data Flow

1. finnhub_websocket_producer.py streams live Finnhub trades in real time.
2. Kafka stores normalized market events in the market_ticks topic.
3. Spark Structured Streaming reads the topic, handles late records using an event-time watermark, and builds one-minute OHLCV candles.
4. Spark upserts candles into PostgreSQL and refreshes pair_analysis_24h.
5. Airflow performs an initial backfill of the previous 24 hours of hourly candles to fill gaps in live coverage.
6. Grafana visualizes live candlesticks, trading volume, and per-symbol 24-hour market metrics.

Repository Structure

Show Code
Download diagram SVG

Live AWS Demo

• Grafana Dashboard: http://16.16.143.249:3000 (Hosted on AWS EC2)

Core Components

• Kafka & Zookeeper: Real-time event ingestion and distributed buffering.
• Spark Structured Streaming: One-minute OHLCV, trade count, and VWAP aggregation.
• PostgreSQL: Operational storage for live candles, backfill history, and 24-hour reporting tables.
• Airflow: Automated one-time Twelve Data hourly-candle backfill (finnhub_24h_hourly_backfill DAG using TaskFlow API @dag and @task.python).
• Grafana: Real-time operational market monitoring dashboard.

PostgreSQL Tables

• candles_1m – Live one-minute OHLCV candles.
• candles_1h_backfill – Hourly Twelve Data historical backfill candles.
• pair_analysis_24h – Latest rolling 24-hour market metrics per symbol.

Real-Time Streaming Execution (Producer, Consumer & Spark)


Kafka Producer (finnhub_websocket_producer.py)	Kafka Consumer (market_ticks Topic)	Spark Structured Streaming Stages


Grafana Dashboard Previews


24-Hour Pair Analysis Summary

Note on Market Hours: Although the pipeline tracks a rolling 24-hour window (pair_analysis_24h), regular US stock market trading hours (NYSE/NASDAQ) operate for 6.5 hours per day (8:00 PM – 2:30 AM IST / 9:30 AM – 4:00 PM EST). Outside active market hours, dashboards reflect pre-market, after-hours, or the latest completed trading session data.
Note on Live Data: Because the pipeline ingests real-time WebSocket ticks, minor price and volume fluctuations continuously update across 5-second dashboard refreshes during active market sessions.

Real-Time Candlestick & Trading Volume (Per Symbol)


Stock Candlestick (OHLC)	Trading Volume
Apple Inc. (AAPL)
	AAPL Volume
Amazon.com Inc. (AMZN)
	AMZN Volume
Microsoft Corp. (MSFT)
	MSFT Volume
NVIDIA Corp. (NVDA)
	NVDA Volume
Tesla Inc. (TSLA)
	TSLA Volume


Airflow Orchestration & Historical Backfill

The finnhub_24h_hourly_backfill DAG orchestrates a one-time backfill (fetch_hourly_candles → load_hourly_candles → refresh_24h_analysis) to populate the candles_1h_backfill table and initialize the 24-hour summary view.
View Airflow DAGs List Overview