#!/usr/bin/env python3
"""Read-only checks of deployed EC2 Kafka, Lambda ingestion, and successful logs."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]


def load_json(command):
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "Command failed")
    return json.loads(result.stdout)


def check(profile, region):
    outputs = load_json(["terraform", "-chdir=terraform", "output", "-json"])
    if not outputs:
        raise RuntimeError("No deployed Terraform outputs; apply the stack first")

    def output(name):
        return outputs[name]["value"]

    def aws(*args):
        return load_json(["aws", *args, "--profile", profile, "--region", region, "--output", "json", "--no-cli-pager"])

    healthy = True
    instances = aws("ec2", "describe-instances", "--instance-ids", output("kafka_instance_id"))["Reservations"]
    broker = instances[0]["Instances"][0]
    if outputs.get("demo_paused", {}).get("value", False):
        rule = output("eventbridge_rule_arn").rsplit("/", 1)[-1]
        schedule = aws("events", "describe-rule", "--name", rule)
        mappings = aws("lambda", "list-event-source-mappings", "--function-name", output("ingestion_function_name"))["EventSourceMappings"]
        endpoints = aws("ec2", "describe-vpc-endpoints", "--filters", f"Name=vpc-id,Values={output('vpc_id')}")["VpcEndpoints"]
        interfaces = [endpoint for endpoint in endpoints if endpoint["VpcEndpointType"] == "Interface"]
        healthy = broker["State"]["Name"] == "stopped" and schedule["State"] == "DISABLED"
        healthy &= bool(mappings) and all(mapping["State"] == "Disabled" for mapping in mappings)
        healthy &= not interfaces
        print(f"Kafka broker: {broker['State']['Name']}; schedule: {schedule['State']}")
        print(f"Kafka mappings: {[mapping['State'] for mapping in mappings]}; interface endpoints: {len(interfaces)}")
        print("PASS: demo paused; disk/data retained, storage charges remain" if healthy else "NOT PAUSED: inspect resources")
        return 0 if healthy else 1
    healthy &= broker["State"]["Name"] == "running"
    print(f"Private Kafka broker: state={broker['State']['Name']} type={broker['InstanceType']}")
    for name in ("lambda_function_name", "ingestion_function_name"):
        function = output(name)
        config = aws("lambda", "get-function-configuration", "--function-name", function)
        ready = config["State"] == "Active" and config["LastUpdateStatus"] == "Successful"
        healthy &= ready
        print(f"{function}: state={config['State']} update={config['LastUpdateStatus']}")

    mappings = aws("lambda", "list-event-source-mappings", "--function-name", output("ingestion_function_name"))["EventSourceMappings"]
    healthy &= bool(mappings)
    for mapping in mappings:
        healthy &= mapping["State"] == "Enabled"
        print(f"Kafka mapping: state={mapping['State']} result={mapping.get('LastProcessingResult', 'pending')}")

    since = str(int((time.time() - 900) * 1000))
    for name, marker in (("lambda_function_name", "published"), ("ingestion_function_name", "enriched")):
        result = aws("logs", "filter-log-events", "--log-group-name", f"/aws/lambda/{output(name)}", "--start-time", since)
        successes = [event["message"].strip() for event in result["events"] if re.search(rf"\b{marker}=[1-9][0-9]*\b", event["message"])]
        healthy &= bool(successes)
        print(f"Recent {marker} records: {successes[-1] if successes else 'not observed yet'}")

    for name, url in output("failure_queue_urls").items():
        attributes = aws("sqs", "get-queue-attributes", "--queue-url", url, "--attribute-names", "ApproximateNumberOfMessages")["Attributes"]
        count = int(attributes["ApproximateNumberOfMessages"])
        healthy &= count == 0
        print(f"Failure queue {name}: visible_messages={count}")

    print(f"Downstream topic: {output('kafka_topics')['enriched']}")
    print(f"Downstream configuration: {output('downstream_config_parameter_name')} (URLs not displayed)")
    print("PASS: generation and ingestion observed" if healthy else "NOT READY: inspect results; a newly created poller may need several minutes")
    return 0 if healthy else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="cluj-terraform")
    parser.add_argument("--region", default="eu-central-1")
    args = parser.parse_args()
    try:
        raise SystemExit(check(args.profile, args.region))
    except (RuntimeError, KeyError, ValueError) as error:
        parser.exit(1, f"Deployment check failed: {error}\n")