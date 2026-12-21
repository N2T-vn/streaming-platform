# cloudbench reads these with: terraform output -json

output "architecture" {
  value = "kafka-ec2"
}

output "region" {
  value = var.region
}

output "lakehouse_bucket" {
  value = data.aws_s3_bucket.lakehouse.id
}

output "lakehouse_prefix" {
  value = var.lakehouse_prefix
}

output "lakehouse_root" {
  description = "Where this deployment's Delta tables are written."
  value       = "s3://${data.aws_s3_bucket.lakehouse.id}/${var.lakehouse_prefix}"
}

output "iot_endpoint" {
  description = "IOT_ENDPOINT for the generator and cloudbench."
  value       = data.aws_iot_endpoint.ats.endpoint_address
}

output "farms" {
  value = var.farms
}

output "cert_dir" {
  value = pathexpand(var.cert_dir)
}

output "rule_names" {
  value = module.gateway_iot.rule_names
}

output "destination_arn" {
  value = module.gateway_iot.destination_arn
}

output "spark_instance_id" {
  value = module.spark.instance_id
}

output "spark_volume_gb" {
  value = var.spark_volume_gb
}

output "dashboard_tunnel" {
  description = "Run on your computer (AWS CLI + Session Manager plugin), then open http://localhost:8000."
  value       = "aws ssm start-session --region ${var.region} --target ${module.spark.instance_id} --document-name AWS-StartPortForwardingSession --parameters portNumber=8000,localPortNumber=8000"
}

output "kafka_instance_id" {
  value = aws_instance.kafka.id
}

output "truststore_secret_name" {
  value = aws_secretsmanager_secret.truststore.name
}

output "kafka_bootstrap" {
  description = "Bootstrap string Spark and the web backend use inside the VPC (PLAINTEXT, 9092)."
  value       = "${aws_instance.kafka.private_ip}:9092"
}

output "broker_instance_types" {
  value = { spark = var.spark_instance_type, kafka_ec2 = var.kafka_instance_type, kafka_volume_gb = var.kafka_volume_gb }
}
