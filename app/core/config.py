import json
from typing import Optional
from pydantic import field_validator 
from pydantic_core.core_schema import NoneSchema
from pydantic_settings import BaseSettings


class KafkaClusterConfigs:
    #Configurations for Kafka Cluster
    def __init__(
        self,
        name:str,
        boostrap_servers:str,
        sasl_mechanism: Optional[str] = None,
        sasl_username: Optional[str] = None,
        sasl_password: Optional[str] = None
    ):
        self.name = name
        self.boostrap_servers = boostrap_servers
        self.boostrap_servers = boostrap_servers
        self.sasl_mechanism = sasl_mechanism
        self.sasl_username = sasl_username
        self.sasl_password = sasl_password

    def to_kafka_config(self) -> dict:
        # Convert to Kafka config format
        config = {
           "bootstrap.servers": self.boostrap_servers,
           "security.protocol": self.security_protocol
        }
        if self.sasl_mechanism:
            config["sasl.mechanisms"] = self.sasl_mechanism

        if self.sasl_username and self.sasl_password:
            config["sasl.username"] = self.sasl_username
            config["sasl.password"] = self.sasl_password
        
        return config

class Settings(BaseSettings):
    #Application Settings

    app_name:str = "Kafka Admin API"
    app_debug:bool = False

    #default Kafka Cluster Configurations
    kafka_bootstrap_servers:str = "anstakeover1.infra.alephys.com:9095"
    kafka_security_protocol:str = "SASL_PLAINTEXT"
    kafka_sasl_mechanism: Optional[str] = "PLAIN"
    kafka_sasl_username: Optional[str] = "gireesh"
    kafka_sasl_password: Optional[str] = "4lph@123"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        extra = "ignore"

    def get_default_cluster(self) -> KafkaClusterConfigs:
        #getting the default kafka cluster configurations
        return KafkaClusterConfigs(
            name="default",
            boostrap_servers=self.kafka_bootstrap_servers,
            security_protocol=self.kafka_security_protocol,
            sasl_mechanism=self.kafka_sasl_mechanism,
            sasl_username=self.kafka_sasl_username,
            sasl_password=self.kafka_sasl_password
        )


settings = Settings()



