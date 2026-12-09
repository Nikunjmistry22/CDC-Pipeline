# Debezium's Kafka Connect image already contains the Debezium PostgreSQL connector.
# We add the Snowflake Kafka connector (v4, Snowpipe Streaming) on top.
FROM quay.io/debezium/connect:3.7

ARG SNOWFLAKE_CONNECTOR_VERSION=4.5.0
ARG BC_FIPS_VERSION=2.1.0
ARG BCPKIX_FIPS_VERSION=2.1.8
ARG MAVEN=https://repo1.maven.org/maven2

# The Maven build of the connector needs the Bouncy Castle FIPS jars next to it.
RUN mkdir -p /kafka/connect/snowflake-kafka-connector \
 && cd /kafka/connect/snowflake-kafka-connector \
 && curl -fsSLO ${MAVEN}/com/snowflake/snowflake-kafka-connector/${SNOWFLAKE_CONNECTOR_VERSION}/snowflake-kafka-connector-${SNOWFLAKE_CONNECTOR_VERSION}.jar \
 && curl -fsSLO ${MAVEN}/org/bouncycastle/bc-fips/${BC_FIPS_VERSION}/bc-fips-${BC_FIPS_VERSION}.jar \
 && curl -fsSLO ${MAVEN}/org/bouncycastle/bcpkix-fips/${BCPKIX_FIPS_VERSION}/bcpkix-fips-${BCPKIX_FIPS_VERSION}.jar
