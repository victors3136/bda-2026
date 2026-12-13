# Dynamic generation — simulated Cluj-Napoca traffic

Every minute, EventBridge runs a Go Lambda. The Lambda simulates a fleet of cars driving
on the real Cluj-Napoca road network and publishes one JSON event per car to a
single-node Kafka broker on EC2.

```mermaid
flowchart LR
    HF[Hugging Face road dataset] -->|make dataset| G
    EB[EventBridge: every minute] --> G[Go Lambda: generate + match to road]
    G --> K[(Kafka on EC2: cluj-traffic-events)]
    K --> S[Speed layer: Spark -> Redis]
    K --> B[Batch layer: Delta Lake]
```

## How the simulation works

- The road network has 7,427 road segments, taken from
  [victors3136/cluj-napoca-road-network](https://huggingface.co/datasets/victors3136/cluj-napoca-road-network).
  The dataset is embedded in the Lambda binary.
- `FLEET_SIZE` cars (default 200) have stable IDs `car_0`, `car_1`, ... Each car drives
  a 30-minute trip and moves to a connected road segment every minute. After the trip,
  it starts a new one somewhere else. Positions are calculated from the time alone,
  so the Lambda keeps no state between runs.
- Speed starts from the road's free-flow speed and its TomTom speed. It is lowered at rush
  hour (07–10 and 16–19 local time), varied by ±20%, capped at the speed limit, and set
  to 0 on closed roads.

## Event format (topic `cluj-traffic-events`, key = `segment_id`)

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

The speed layer uses `stream_id`, `timestamp` (UTC epoch ms), `latitude`, `longitude`,
`speed_kmh` (integer) and `segment_id` (the dataset's `edge_id`). The other fields add
road context. `event_id` is the same if a run is retried, so consumers can use it
to remove duplicates.

## Usage

Requires Go, Python 3, Terraform and AWS CLI credentials
(`aws login --profile cluj-login`). Put `aws_profile = "cluj-terraform"` in
`terraform/terraform.tfvars`.

```sh
make dataset   # download roads into producer/roads.json
make test
make deploy    # build the Lambda, then terraform apply
make stop      # stop the EC2 broker and the schedule (keeps data)
make deploy    # start again
make destroy   # delete everything
```

`terraform output kafka_brokers` prints the broker address (a fixed Elastic IP). The
speed layer only needs this in its `.env`:

```dotenv
KAFKA_BROKERS=<kafka_brokers output>
KAFKA_TOPIC=cluj-traffic-events
```

Leave `KAFKA_USERNAME`/`KAFKA_PASSWORD` empty. The broker uses plain TCP on port 9092
without authentication, and the port is open to the internet. This is fine for a short
university demo but must not be used for anything real. When the topic does not exist
yet, Kafka creates it on the first publish (3 partitions, 24 h retention).

The demo costs roughly USD 0.03/hour while running (t3.small + public IP). After
`make stop`, only the disk and the Elastic IP are billed.
