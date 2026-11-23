# Makefile – lệnh vận hành hạ tầng local
# Dùng: make help

-include .env
export

COMPOSE := docker compose -f infra/docker-compose.yml --env-file .env -p streaming
SERVICE ?=

.PHONY: help init up down reset ps logs wait-init topics test-kafka validate-schemas validate-generator check-s3 validate-api

help: ## Liệt kê các lệnh
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-17s\033[0m %s\n", $$1, $$2}'

init: ## Tạo file .env từ .env.example (nếu chưa có)
	@test -f .env && echo ".env already exists" || (cp .env.example .env && echo "Created .env")

up: ## Dựng toàn bộ stack
	$(COMPOSE) up -d

down: ## Dừng stack (giữ dữ liệu trong volume)
	$(COMPOSE) down

reset: ## Dừng stack và XÓA dữ liệu Kafka local (không đụng tới S3)
	$(COMPOSE) down -v --remove-orphans

ps: ## Trạng thái các container
	$(COMPOSE) ps -a

logs: ## Xem log, ví dụ: make logs SERVICE=kafka
	$(COMPOSE) logs -f --tail=100 $(SERVICE)

wait-init: ## Chờ các container init chạy xong (dùng trong CI)
	$(COMPOSE) wait kafka-init

topics: ## Liệt kê Kafka topic
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe

test-kafka: ## Gửi và nhận thử 1 message qua topic soil-readings
	@echo '{"probe":"hello"}' | $(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
	--bootstrap-server localhost:29092 --topic $(TOPIC_SOIL)
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
	--bootstrap-server localhost:29092 --topic $(TOPIC_SOIL) \
	--from-beginning --max-messages 1 --timeout-ms 15000

validate-schemas: ## Kiểm tra dữ liệu mẫu khớp JSON Schema (cần: pip install jsonschema)
	python3 tools/validate_samples.py

validate-generator: ## Validate deterministic generator fixture contract
	python3 tests/unit/test_generator.py

check-s3: ## Kiểm tra credential và quyền đọc/ghi prefix S3 của bạn
	@test -n "$(AWS_ACCESS_KEY_ID)" || (echo "Thiếu AWS_ACCESS_KEY_ID trong .env" && exit 1)
	@echo "probe" | docker run --rm -i -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
	amazon/aws-cli:$(AWS_CLI_VERSION) s3 cp - s3://$(LAKEHOUSE_BUCKET)/$(LAKEHOUSE_PREFIX)/_probe/probe.txt
	docker run --rm -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
	amazon/aws-cli:$(AWS_CLI_VERSION) s3 ls s3://$(LAKEHOUSE_BUCKET)/$(LAKEHOUSE_PREFIX)/_probe/

validate-api: ## Kiểm tra docs/api/openapi.yaml hợp lệ (cần: pip install openapi-spec-validator)
	python3 -m openapi_spec_validator docs/api/openapi.yaml
