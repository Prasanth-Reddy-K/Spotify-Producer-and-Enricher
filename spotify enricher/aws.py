import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from datetime import datetime

import gzip
import json
import logging
import os

env = os.environ.get('ENV')
AWS_REGION = 'us-west-2'
AWS_KEY = os.environ.get('AWS_ACCESS_KEY')
AWS_SECRET = os.environ.get('AWS_SECRET_KEY')
TIMESCALE_DB = os.environ.get("TIMESCALE_SECRET_NAME")

class AWS:
    def __init__(self):
        self.logger = logging.getLogger(__name__)
        self.session = boto3.Session(
            aws_access_key_id=AWS_KEY,
            aws_secret_access_key=AWS_SECRET, 
            region_name=AWS_REGION
            )
        my_config = Config(
            region_name=AWS_REGION
        )
        self.secrets_client = self.session.client(
            service_name='secretsmanager',
            region_name=AWS_REGION
        )


        self.presences_to_send = []
    
    def get_spotify_secrets(self):
        secret_name = "prod/spotify"
        
        try:
            get_secret_value_response = self.secrets_client.get_secret_value(
                SecretId=secret_name
            )
        except ClientError as e:
            raise e

        # Decrypts secret using the associated KMS key.
        return json.loads(get_secret_value_response['SecretString'])
        
    def get_db_info(self):

        try:
            get_secret_value_response = self.secrets_client.get_secret_value(
                SecretId=TIMESCALE_DB
            )
        except ClientError as e:
            raise e

        # Decrypts secret using the associated KMS key.
        return json.loads(get_secret_value_response['SecretString'])
    
    def receive_messages(self, queue, max_number, wait_time):
        """
        Receive a batch of messages in a single request from an SQS queue.

        :param queue: The queue from which to receive messages.
        :param max_number: The maximum number of messages to receive. The actual number
                        of messages received might be less.
        :param wait_time: The maximum time to wait (in seconds) before returning. When
                        this number is greater than zero, long polling is used. This
                        can result in reduced costs and fewer false empty responses.
        :return: The list of Message objects received. These each contain the body
                of the message and metadata and custom attributes.
        """
        self.logger.info("Receiving messages from queue %s", queue.url)
        try:
            messages = queue.receive_messages(
                MessageAttributeNames=['All'],
                MaxNumberOfMessages=max_number,
                WaitTimeSeconds=wait_time
            )
            for msg in messages:
                self.logger.info("Received message: %s: %s", msg.message_id, msg.body)
        except ClientError as error:
            self.logger.exception("Couldn't receive messages from queue: %s", queue)
            raise error
        else:
            return messages
    
    def load_secrets(self, secret_name, region_name="us-west-2"):
        """
        Fetch secrets from AWS Secrets Manager and export them into environment variables.
        """
        get_secret_value_response = self.secrets_client.get_secret_value(
            SecretId=secret_name
        )

        # Extract and parse the secret string
        secret_string = get_secret_value_response["SecretString"]
        secrets = json.loads(secret_string)

        # Export parsed secrets into environment variables
        for key, value in secrets.items():
            os.environ[key.upper()] = str(value)

        return secrets

    
