# Makefile – lệnh vận hành hạ tầng local
# Dùng: make help

-include .env
export

COMPOSE := docker compose -f infra/docker-compose.yml --env-file .env -p streaming
SERVICE ?=

.PHONY: help init up down reset ps logs wait-init topics test-kafka

help: ## Liệt kê các lệnh
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

init: ## Tạo file .env từ .env.example (nếu chưa có)
	@test -f .env && echo ".env already exists" || (cp .env.example .env && echo "Created .env")

up: ## Dựng toàn bộ stack
	$(COMPOSE) up -d

down: ## Dừng stack (giữ dữ liệu trong volume)
	$(COMPOSE) down

reset: ## Dừng stack và XÓA toàn bộ dữ liệu (Kafka, object storage)
	$(COMPOSE) down -v --remove-orphans

ps: ## Trạng thái các container
	$(COMPOSE) ps -a

logs: ## Xem log, ví dụ: make logs SERVICE=kafka
	$(COMPOSE) logs -f --tail=100 $(SERVICE)

wait-init: ## Chờ các container init chạy xong (dùng trong CI)
	$(COMPOSE) wait kafka-init minio-init

topics: ## Liệt kê Kafka topic
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe

test-kafka: ## Gửi và nhận thử 1 message qua topic raw
	@echo '{"probe":"hello"}' | $(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
	--bootstrap-server localhost:29092 --topic $(TOPIC_RAW)
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
	--bootstrap-server localhost:29092 --topic $(TOPIC_RAW) \
	--from-beginning --max-messages 1 --timeout-ms 15000
