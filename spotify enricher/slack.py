import os
import json
import requests
import logging

def send_slack_message(message):
    """
    Sends a message to Slack using a webhook URL defined in the environment variable 'webhook_url'.
    """
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook_url:
        logging.error("Slack webhook URL not set in environment variables!")
        return

    payload = {"text": message}

    try:
        response = requests.post(webhook_url, data=json.dumps(payload))
        if response.status_code != 200:
            logging.error("Failed to send message to Slack: %s", response.text)
    except Exception as e:
        logging.error("Exception occurred while sending Slack message: %s", e)
