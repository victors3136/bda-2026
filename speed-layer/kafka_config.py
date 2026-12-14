import os
from dotenv import load_dotenv
load_dotenv()

BROKERS = os.environ["KAFKA_BROKERS"].split(",")
TOPIC = os.environ["KAFKA_TOPIC"]

def consumer_kwargs():
    user, pwd = os.getenv("KAFKA_USERNAME"), os.getenv("KAFKA_PASSWORD")
    if user and pwd:
        return dict(security_protocol="SASL_SSL",
                    sasl_mechanism="SCRAM-SHA-512",
                    sasl_plain_username=user,
                    sasl_plain_password=pwd)
    return {}

def spark_kafka_options():
    """Options for spark.readStream.format("kafka"), incl. SASL when credentials are set."""
    options = {
        "kafka.bootstrap.servers": ",".join(BROKERS),
        "subscribe": TOPIC,
        "startingOffsets": os.getenv("KAFKA_STARTING_OFFSETS", "latest"),
        "failOnDataLoss": "false",
    }
    user, pwd = os.getenv("KAFKA_USERNAME"), os.getenv("KAFKA_PASSWORD")
    if user and pwd:
        options.update({
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "SCRAM-SHA-512",
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.scram.ScramLoginModule required "
                f'username="{user}" password="{pwd}";'
            ),
        })
    return options
