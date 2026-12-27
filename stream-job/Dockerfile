FROM gradle:8.11.1-jdk17 AS build
WORKDIR /workspace
COPY . .
RUN gradle :stream-job:shadowJar --no-daemon

FROM flink:1.20.1-java17
COPY --from=build /workspace/stream-job/build/libs/stream-job-0.1.0-SNAPSHOT-all.jar /opt/flink/usrlib/telemetry-stream-job.jar
