# syntax=docker/dockerfile:1.7

ARG MAVEN_IMAGE=maven:3.9.16-eclipse-temurin-17
ARG JRE_IMAGE=eclipse-temurin:17-jre
ARG FLINK_IMAGE=flink:2.3.1-java17
ARG TERRAFORM_IMAGE=hashicorp/terraform:1.17.3

FROM ${MAVEN_IMAGE} AS build
WORKDIR /src
COPY pom.xml ./
COPY pageview-common/pom.xml pageview-common/
COPY pageview-generator/pom.xml pageview-generator/
COPY pageview-generator-stream/pom.xml pageview-generator-stream/
COPY pageview-raw-stream/pom.xml pageview-raw-stream/
COPY pageview-postcode-agg-stream/pom.xml pageview-postcode-agg-stream/
COPY pageview-monitoring/pom.xml pageview-monitoring/
COPY pageview-common/src pageview-common/src
COPY pageview-generator/src pageview-generator/src
COPY pageview-generator-stream/src pageview-generator-stream/src
COPY pageview-raw-stream/src pageview-raw-stream/src
COPY pageview-postcode-agg-stream/src pageview-postcode-agg-stream/src
COPY pageview-monitoring/src pageview-monitoring/src
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp package \
 && mkdir /out \
 && cp pageview-generator/target/pageview-generator.jar \
       pageview-generator-stream/target/pageview-generator-stream.jar \
       pageview-raw-stream/target/pageview-raw-stream.jar \
       pageview-postcode-agg-stream/target/pageview-postcode-agg-stream.jar \
       pageview-monitoring/target/pageview-monitoring.jar \
       pageview-monitoring/target/pageview-monitoring-*-lambda.jar /out/ \
 && mv /out/pageview-monitoring-*-lambda.jar /out/pageview-monitoring-lambda.jar

FROM ${JRE_IMAGE} AS monitoring
RUN groupadd --system app && useradd --system --gid app --create-home app
COPY --from=build /out/pageview-monitoring.jar /app/app.jar
USER app
WORKDIR /home/app
EXPOSE 9500
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
CMD ["verify"]

FROM ${FLINK_IMAGE} AS flink
COPY --from=build --chown=flink:flink /out/pageview-generator-stream.jar /out/pageview-raw-stream.jar \
     /out/pageview-postcode-agg-stream.jar /opt/flink/usrlib/
COPY --from=build --chown=flink:flink /out/pageview-generator.jar /opt/pageview/pageview-generator.jar
COPY --chown=flink:flink docker/flink/flink-admin.sh docker/flink/fixture.sh /opt/pageview/
USER root
RUN chmod 0755 /opt/pageview/flink-admin.sh /opt/pageview/fixture.sh \
 && mkdir -p /flink-data/checkpoints /flink-data/savepoints /flink-data/jobs \
 && chown -R flink:flink /flink-data
USER flink

FROM ${TERRAFORM_IMAGE} AS terraform
WORKDIR /infra
COPY infra/*.tf infra/.terraform.lock.hcl ./
COPY infra/modules/storage/*.tf modules/storage/
RUN terraform init -input=false -lockfile=readonly
CMD ["apply", "-input=false", "-auto-approve"]

FROM scratch AS release-jars
COPY --from=build /out/pageview-generator-stream.jar /out/pageview-raw-stream.jar \
     /out/pageview-postcode-agg-stream.jar /out/pageview-monitoring-lambda.jar /
