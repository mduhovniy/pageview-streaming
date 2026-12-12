# syntax=docker/dockerfile:1.7
# One build, four runtime images. Maven, the JDK and Terraform run only inside containers.

ARG MAVEN_IMAGE=maven:3.9.16-eclipse-temurin-17
ARG JRE_IMAGE=eclipse-temurin:17-jre
ARG FLINK_IMAGE=flink:2.3.1-java17
ARG TERRAFORM_IMAGE=hashicorp/terraform:1.17.3

# ---------------------------------------------------------------- build and unit tests
FROM ${MAVEN_IMAGE} AS build
WORKDIR /src
COPY pom.xml ./
COPY pageview-common/pom.xml pageview-common/
COPY pageview-generator/pom.xml pageview-generator/
COPY pageview-raw-stream/pom.xml pageview-raw-stream/
COPY pageview-postcode-agg-stream/pom.xml pageview-postcode-agg-stream/
COPY pageview-monitoring/pom.xml pageview-monitoring/
COPY pageview-common/src pageview-common/src
COPY pageview-generator/src pageview-generator/src
COPY pageview-raw-stream/src pageview-raw-stream/src
COPY pageview-postcode-agg-stream/src pageview-postcode-agg-stream/src
COPY pageview-monitoring/src pageview-monitoring/src
ARG SKIP_TESTS=false
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp package -DskipTests=${SKIP_TESTS} \
 && mkdir /out \
 && cp pageview-generator/target/pageview-generator.jar \
       pageview-raw-stream/target/pageview-raw-stream.jar \
       pageview-postcode-agg-stream/target/pageview-postcode-agg-stream.jar \
       pageview-monitoring/target/pageview-monitoring.jar /out/

# ---------------------------------------------------------------- generator and topic setup
FROM ${JRE_IMAGE} AS generator
RUN groupadd --system app && useradd --system --gid app --no-create-home app
COPY --from=build /out/pageview-generator.jar /app/app.jar
USER app
EXPOSE 9400
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]

# ---------------------------------------------------------------- DuckDB verifier and watcher
FROM ${JRE_IMAGE} AS monitoring
RUN groupadd --system app && useradd --system --gid app --create-home app
COPY --from=build /out/pageview-monitoring.jar /app/app.jar
USER app
WORKDIR /home/app
EXPOSE 9500
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
CMD ["verify"]

# ---------------------------------------------------------------- Flink session cluster with both job jars
FROM ${FLINK_IMAGE} AS flink
COPY --from=build --chown=flink:flink /out/pageview-raw-stream.jar /out/pageview-postcode-agg-stream.jar /opt/flink/usrlib/
COPY --chown=flink:flink docker/flink/flink-admin.sh /opt/pageview/flink-admin.sh
USER root
RUN chmod 0755 /opt/pageview/flink-admin.sh \
 && mkdir -p /flink-data/checkpoints /flink-data/savepoints /flink-data/jobs \
 && chown -R flink:flink /flink-data
USER flink

# ---------------------------------------------------------------- Terraform with providers baked in
FROM ${TERRAFORM_IMAGE} AS terraform
COPY infra /infra
RUN cd /infra && terraform init -backend=false -input=false >/dev/null \
 && terraform providers mirror /opt/tf-providers && rm -rf /infra/.terraform
ENTRYPOINT ["/bin/sh", "/infra/launch.sh"]
CMD ["apply"]
