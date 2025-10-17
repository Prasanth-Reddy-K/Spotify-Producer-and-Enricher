FROM python:3.11.0

COPY requirements.txt /opt/app/requirements.txt
WORKDIR /opt/app
RUN pip install -r requirements.txt
COPY . /opt/app

RUN mkdir -p /usr/src/enricher
WORKDIR /usr/src/enricher

COPY . .


CMD [ "python3", "main.py"]