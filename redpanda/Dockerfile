FROM redpandadata/redpanda:v26.2.8

EXPOSE 9092 9644 29092

CMD ["redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "1G", "--overprovisioned", "--node-id", "0", "--kafka-addr", "PLAINTEXT://0.0.0.0:29092,OUTSIDE://0.0.0.0:9092", "--advertise-kafka-addr", "PLAINTEXT://redpanda:29092,OUTSIDE://localhost:9092", "--pandaproxy-addr", "0.0.0.0:8082", "--advertise-pandaproxy-addr", "localhost:8082", "--rpc-addr", "0.0.0.0:33145", "--advertise-rpc-addr", "localhost:33145"]