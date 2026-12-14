# Dynamic generation

Simulated traffic for Cluj-Napoca. Every minute, a Go Lambda moves a fleet of cars along
the real road network and publishes one event per car to Kafka.

```mermaid
flowchart LR
    EB[EventBridge<br/>every minute] --> L[Go Lambda<br/>simulate + match to road]
    L --> K[(Kafka on EC2<br/>cluj-traffic-events)]
```

## How it works

- Roads come from the Hugging Face dataset
  [victors3136/cluj-napoca-road-network](https://huggingface.co/datasets/victors3136/cluj-napoca-road-network)
  (7,427 segments). They are built into the Lambda.
- 1,000 cars (`car_0` … `car_999`) each drive a 30-minute trip, moving to a connected road
  segment every minute, then start a new trip elsewhere.
- Speed is based on the segment's free-flow and TomTom speeds. It is 30% lower at rush
  hour (07–10, 16–19 local time), varies by ±20%, and never exceeds the speed limit.
- Kafka runs on one EC2 instance with a fixed public IP, so its address never changes.

## Files

| Path | Purpose |
|---|---|
| `producer/traffic.go` | Simulation and event format |
| `producer/main.go` | Lambda handler: publishes events to Kafka |
| `producer/traffic_test.go` | Tests |
| `prepare_dataset.py` | Downloads the roads into `producer/roads.json` |
| `terraform/kafka.tf` | EC2 instance running Kafka |
| `terraform/lambda.tf` | Lambda and its every-minute schedule |
| `terraform/main.tf` | Settings and outputs |
| `Makefile` | Shortcuts for the commands below |

## Run

Requires Go, Python 3, Terraform and AWS credentials.

```sh
make dataset   # once: download the roads
make test      # run the Go tests
make deploy    # build and apply; prints kafka_brokers
make stop      # pause: stops Kafka and the schedule, keeps data
make destroy   # delete everything
```

Logs: `aws logs tail /aws/lambda/cluj-traffic-generator --follow`. Each run logs
`published=1000`.

## Configuration

Set in `terraform/terraform.tfvars`:

| Variable | Default | Meaning |
|---|---|---|
| `aws_profile` | none | Local AWS CLI profile, e.g. `cluj-terraform` |
| `aws_region` | `eu-central-1` | AWS region |
| `running` | `true` | `false` stops Kafka and the schedule |
| `fleet_size` | `1000` | Number of simulated cars |

## Data format

Topic `cluj-traffic-events`, message key = `segment_id`, one JSON object per message:

```json
{
  "event_id": "car_42-29451230",
  "stream_id": "car_42",
  "segment_id": "5040332043_3281734363_0",
  "timestamp": 1767073800000,
  "latitude": 46.7554476,
  "longitude": 23.5604593,
  "speed_kmh": 13,
  "road_name": "Strada Izlazului",
  "highway": "secondary",
  "length_m": 21.7,
  "free_flow_kmh": 38,
  "congestion_ratio": 0.34
}
```

| Field | Meaning |
|---|---|
| `event_id` | Unique per car per minute; repeats if a run is retried, so use it to drop duplicates |
| `stream_id` | Car ID, stays the same across events |
| `segment_id` | Road segment, equal to `edge_id` in the road dataset |
| `timestamp` | Event time, UTC epoch **milliseconds** |
| `latitude`, `longitude` | Centre of the road segment |
| `speed_kmh` | Integer speed; 0 on closed roads |
| `road_name`, `highway` | OSM street name (may be empty) and road type |
| `length_m`, `free_flow_kmh` | Segment length and normal free-flow speed |
| `congestion_ratio` | `speed_kmh / free_flow_kmh`, between 0 and 1 |

## Notes

- Kafka is plain TCP on port 9092 with **no authentication**, open to the internet.
  This is fine for a short demo only.
- One broker, 3 partitions, events kept for 24 hours.
- Cost: about USD 0.03/hour while running. Run `make stop` when not demoing.
