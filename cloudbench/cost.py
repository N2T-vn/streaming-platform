"""Hourly cost of the running stack, from the AWS Price List API (on-demand, USD).

Items not found in the Price List API are marked source="not found" and left out of the total,
never guessed. A few small monthly items use list prices given as constants (source="constant").
IoT Core messaging, S3 requests and CloudWatch are not included (pennies at these rates).
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from .deploy import Aws, Deployment

HOURS_PER_MONTH = 730
CONSTANTS = {  # USD, from the public price pages; checked by hand, not by the API
    "public_ipv4_hour": 0.005,
    "secret_month": 0.40,
    "kms_key_month": 1.00,
}


def _first_price(price_item: str, unit: Optional[str] = None) -> Optional[float]:
    """First positive on-demand USD price; unit may list alternatives separated by '|' ("Hrs|hours")."""
    item = json.loads(price_item)
    units = {u.lower() for u in unit.split("|")} if unit else None
    for term in item.get("terms", {}).get("OnDemand", {}).values():
        for dimension in term.get("priceDimensions", {}).values():
            if units and str(dimension.get("unit", "")).lower() not in units:
                continue
            value = float(dimension.get("pricePerUnit", {}).get("USD", "0") or 0)
            if value > 0:
                return value
    return None


def _products(pricing, service: str, filters: Dict[str, str]) -> List[str]:
    terms = [{"Type": "TERM_MATCH", "Field": key, "Value": value} for key, value in filters.items()]
    out, token = [], None
    while True:
        kwargs = {"ServiceCode": service, "Filters": terms, "MaxResults": 100}
        if token:
            kwargs["NextToken"] = token
        response = pricing.get_products(**kwargs)
        out += response.get("PriceList", [])
        token = response.get("NextToken")
        if not token or len(out) > 2000:
            return out


def ec2_hour(pricing, region: str, instance_type: str) -> Optional[float]:
    items = _products(pricing, "AmazonEC2", {"instanceType": instance_type, "regionCode": region, "operatingSystem": "Linux",
                                             "tenancy": "Shared", "preInstalledSw": "NA", "capacitystatus": "Used"})
    prices = [p for p in (_first_price(item, "Hrs") for item in items) if p]
    return min(prices) if prices else None


def gp3_gb_month(pricing, region: str) -> Optional[float]:
    items = _products(pricing, "AmazonEC2", {"productFamily": "Storage", "volumeApiName": "gp3", "regionCode": region})
    prices = [p for p in (_first_price(item, "GB-Mo") for item in items) if p]
    return min(prices) if prices else None


def msk_prices(pricing, region: str, broker_type: str) -> Dict[str, Optional[float]]:
    """Broker hour and storage GB-month; MSK attribute names are not documented, so match values."""
    broker = storage = None
    for raw in _products(pricing, "AmazonMSK", {"regionCode": region}):
        item = json.loads(raw)
        attributes = item.get("product", {}).get("attributes", {})
        values = " ".join(str(value) for value in attributes.values())
        # The price list names a broker "t3.small" (instanceType) / "APS1-Kafka.t3.small" (usagetype), unit "hours".
        size = broker_type.lower().removeprefix("kafka.")
        usage = str(attributes.get("usagetype", "")).lower()
        if broker is None and (usage.endswith(f"kafka.{size}") or broker_type in values.split()):
            broker = _first_price(raw, "Hrs|hours")
        if storage is None and "storage" in values.lower() and "provisioned" not in values.lower() and "tiered" not in values.lower():
            storage = _first_price(raw, "GB-Mo")
    return {"broker_hour": broker, "storage_gb_month": storage}


def estimate(dep: Deployment, aws: Aws) -> Dict[str, Any]:
    pricing = aws.client("pricing", region="us-east-1")
    types = dep.instance_types
    items: List[Dict[str, Any]] = []

    def add(name: str, qty: float, unit_price: Optional[float], unit: str, source: str) -> None:
        hourly = None if unit_price is None else round(qty * unit_price / (HOURS_PER_MONTH if unit.endswith("month") else 1), 5)
        items.append({"item": name, "quantity": qty, "unit": unit, "unit_price_usd": unit_price,
                      "usd_per_hour": hourly, "source": source if unit_price is not None else "not found"})

    spark_type = types.get("spark", "t3.large")
    add(f"EC2 Spark {spark_type}", 1, ec2_hour(pricing, dep.region, spark_type), "hour", "price list")
    gp3 = gp3_gb_month(pricing, dep.region)
    add("EBS gp3 Spark", dep.spark_volume_gb, gp3, "GB-month", "price list")
    public_ips = 1
    if dep.architecture == "msk":
        broker_type = types.get("msk_broker", "kafka.t3.small")
        msk = msk_prices(pricing, dep.region, broker_type)
        add(f"MSK broker {broker_type}", int(types.get("msk_brokers", 2)), msk["broker_hour"], "hour", "price list")
        add("MSK storage", int(types.get("msk_brokers", 2)) * int(types.get("msk_volume_gb", 10)), msk["storage_gb_month"],
            "GB-month", "price list")
        add("Secrets Manager secret", 1, CONSTANTS["secret_month"], "month", "constant")
        add("KMS key (SCRAM secret)", 1, CONSTANTS["kms_key_month"], "month", "constant")
    else:
        kafka_type = types.get("kafka_ec2", "t3.small")
        add(f"EC2 Kafka {kafka_type}", 1, ec2_hour(pricing, dep.region, kafka_type), "hour", "price list")
        add("EBS gp3 Kafka", int(types.get("kafka_volume_gb", 20)), gp3, "GB-month", "price list")
        add("Secrets Manager secrets", 2, CONSTANTS["secret_month"], "month", "constant")
        public_ips = 2
    add("Public IPv4", public_ips, CONSTANTS["public_ipv4_hour"], "hour", "constant")
    known = [item["usd_per_hour"] for item in items if item["usd_per_hour"] is not None]
    return {"architecture": dep.architecture, "region": dep.region, "items": items,
            "usd_per_hour": round(sum(known), 4), "usd_per_month_24x7": round(sum(known) * HOURS_PER_MONTH, 2),
            "incomplete": any(item["usd_per_hour"] is None for item in items),
            "excluded": "IoT Core messages and rules, S3 storage/requests, CloudWatch, data transfer"}
