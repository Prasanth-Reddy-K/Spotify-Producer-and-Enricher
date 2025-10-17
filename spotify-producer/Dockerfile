FROM openjdk:11-jdk-slim

RUN apt-get update && \
    apt-get install -y wget && \
    MAVEN_VERSION=3.9.11 && \
    wget https://downloads.apache.org/maven/maven-3/$MAVEN_VERSION/binaries/apache-maven-$MAVEN_VERSION-bin.tar.gz && \
    tar xzf apache-maven-$MAVEN_VERSION-bin.tar.gz -C /opt && \
    ln -s /opt/apache-maven-$MAVEN_VERSION /opt/maven && \
    ln -s /opt/maven/bin/mvn /usr/bin/mvn && \
    rm apache-maven-$MAVEN_VERSION-bin.tar.gz


WORKDIR /app

COPY pom.xml /app
COPY src /app/src
COPY .env /app

RUN mvn clean install

CMD ["java", "-jar", "target/Spotify-Presences-Producer-1.0-SNAPSHOT.jar"]

