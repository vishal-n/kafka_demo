# Kafka broker address
BOOTSTRAP_SERVERS = "localhost:9092"

# Topics used in this demo
TOPICS = {
    "orders":   "demo.orders",       # raw order events
    "payments": "demo.payments",     # payment events
    "alerts":   "demo.alerts",       # high-value order alerts
}

# Consumer group IDs
CONSUMER_GROUPS = {
    "order_processor": "order-processor-group",
    "alert_monitor":   "alert-monitor-group",
}
