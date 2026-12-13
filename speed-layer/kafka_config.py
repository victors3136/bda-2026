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