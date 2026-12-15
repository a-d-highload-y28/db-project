FROM gradle:9.6.0-jdk21 AS build
WORKDIR /workdir
COPY . .
RUN --mount=type=cache,target=/home/gradle/.gradle,sharing=locked gradle :service-component:bootJar --no-daemon

FROM amazoncorretto:21-headless
WORKDIR /app
COPY --from=build /workdir/service-component/build/libs/service-component-1.0-SNAPSHOT.jar /app/tsdb.jar
ENV SERVER_PORT=8080
ENV DB_DIRECTORY=/var/lib/tsdb
EXPOSE 8080 9090
ENTRYPOINT ["java", "-jar", "/app/tsdb.jar"]
