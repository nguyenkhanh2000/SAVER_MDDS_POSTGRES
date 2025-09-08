# Stage 1: Base runtime image
FROM mcr.microsoft.com/dotnet/runtime:8.0 AS base
WORKDIR /app

# Stage 2: Build with SDK
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
ARG http_proxy=http://proxy.fpts.com.vn:8080
ARG https_proxy=http://proxy.fpts.com.vn:8080
WORKDIR /src
COPY ["SAVER_MDDS_POSTGRES/SAVER_MDDS_POSTGRES.csproj", "SAVER_MDDS_POSTGRES/"]
RUN dotnet restore "./SAVER_MDDS_POSTGRES/SAVER_MDDS_POSTGRES.csproj"
COPY . .
WORKDIR "/src/SAVER_MDDS_POSTGRES"
RUN dotnet build "./SAVER_MDDS_POSTGRES.csproj" -c Release -o /app/build

# Stage 3: Publish
FROM build AS publish
RUN dotnet publish "./SAVER_MDDS_POSTGRES.csproj" -c Release -o /app/publish /p:UseAppHost=false

# Stage 4: Final runtime image
FROM base AS final
WORKDIR /app
COPY --from=publish /app/publish .

# Khai báo các ENV mặc định (có thể override bằng ConfigMap trong K8s)

# LoggingSetting
ENV LoggingSetting_Targets_Json_Template="{'DateTime':'{date:format=yyyy-MM-dd HH:mm:ss.fff}','Level':'{level:uppercase=true:truncate=short}','App':'{appName}','Host':'{hostName}','IP':'{iPv4s}','Logger':'{logger}','Message':'{message}'}"
ENV LoggingSetting_Targets_Json_Topic="log-savermdds_postgres"
ENV LoggingSetting_Targets_Json_AllowFieldsFromMessage="true"
ENV LoggingSetting_Targets_Json_AutoRemoveFieldsFromMessage="true"
ENV LoggingSetting_Rules_0_MaxLevel="Crit"
ENV LoggingSetting_Rules_0_WriteTo="Json"
ENV LoggingSetting_BootstrapServers="10.26.7.58:9092,10.26.7.59:9092,10.26.7.60:9092"
ENV LoggingSetting_AllowConsoleLog="true"

# RabbitMQ - HNX
ENV RabbitMQ_HnxQueue_HostName="localhost"
ENV RabbitMQ_HnxQueue_Port="5672"
ENV RabbitMQ_HnxQueue_Username="agent"
ENV RabbitMQ_HnxQueue_Password="agent"
ENV RabbitMQ_HnxQueue_QueueName="QueueHNXSaverKRX"
ENV RabbitMQ_HnxQueue_ExchangeName="ExchangeHNXSaverKRX"
ENV RabbitMQ_HnxQueue_RoutingKey="RoutingHNXSaverKRX"

# RabbitMQ - HSX
ENV RabbitMQ_HsxQueue_HostName="localhost"
ENV RabbitMQ_HsxQueue_Port="5672"
ENV RabbitMQ_HsxQueue_Username="agent"
ENV RabbitMQ_HsxQueue_Password="agent"
ENV RabbitMQ_HsxQueue_QueueName="QueueHSXSaverKRX"
ENV RabbitMQ_HsxQueue_ExchangeName="ExchangeHSXSaverKRX"
ENV RabbitMQ_HsxQueue_RoutingKey="RoutingHSXSaverKRX"

ENV RabbitMQ_BatchSize="5000"
ENV RabbitMQ_TIME_DELAY="500"

# Postgres
ENV ConnectionStrings_PostgresConnection="Host=10.26.244.10;Port=5000;Username=saver_price;Password=sAver_pr1ce;Database=stockprices"

# Redis
ENV Redis_ConnectionString="10.26.7.84:6379"

RUN echo "#!/bin/bash\n\
export TZ=Asia/Ho_Chi_Minh\n\
export LoggingSetting__Targets__Json__Template=$"LoggingSetting_Targets_Json_Template"\n\
export LoggingSetting__Targets__Json__Topic=$"LoggingSetting_Targets_Json_Topic"\n\
export LoggingSetting__Targets__Json__AllowFieldsFromMessage=$"LoggingSetting_Targets_Json_AllowFieldsFromMessage"\n\
export LoggingSetting__Targets__Json__AutoRemoveFieldsFromMessage=$"LoggingSetting_Targets_Json_AutoRemoveFieldsFromMessage"\n\
export LoggingSetting__Rules__0__MaxLevel=$"LoggingSetting_Rules_0_MaxLevel"\n\
export LoggingSetting__Rules__0__WriteTo=$"LoggingSetting_Rules_0_WriteTo"\n\
export LoggingSetting__BootstrapServers=$"LoggingSetting_BootstrapServers"\n\
export LoggingSetting__AllowConsoleLog=$"LoggingSetting_AllowConsoleLog"\n\
export RabbitMQ__HnxQueue__HostName=$"RabbitMQ_HnxQueue_HostName"\n\
export RabbitMQ__HnxQueue__Port=$"RabbitMQ_HnxQueue_Port"\n\
export RabbitMQ__HnxQueue__Username=$"RabbitMQ_HnxQueue_Username"\n\
export RabbitMQ__HnxQueue__Password=$"RabbitMQ_HnxQueue_Password"\n\
export RabbitMQ__HnxQueue__QueueName=$"RabbitMQ_HnxQueue_QueueName"\n\
export RabbitMQ__HnxQueue__ExchangeName=$"RabbitMQ_HnxQueue_ExchangeName"\n\
export RabbitMQ__HnxQueue__RoutingKey=$"RabbitMQ_HnxQueue_RoutingKey"\n\
export RabbitMQ__HsxQueue__HostName=$"RabbitMQ_HsxQueue_HostName"\n\
export RabbitMQ__HsxQueue__Port=$"RabbitMQ_HsxQueue_Port"\n\
export RabbitMQ__HsxQueue__Username=$"RabbitMQ_HsxQueue_Username"\n\
export RabbitMQ__HsxQueue__Password=$"RabbitMQ_HsxQueue_Password"\n\
export RabbitMQ__HsxQueue__QueueName=$"RabbitMQ_HsxQueue_QueueName"\n\
export RabbitMQ__HsxQueue__ExchangeName=$"RabbitMQ_HsxQueue_ExchangeName"\n\
export RabbitMQ__HsxQueue__RoutingKey=$"RabbitMQ_HsxQueue_RoutingKey"\n\
export RabbitMQ__BatchSize=$"RabbitMQ_BatchSize"\n\
export RabbitMQ__TIME_DELAY=$"RabbitMQ_TIME_DELAY"\n\
export ConnectionStrings__PostgresConnection=$"ConnectionStrings_PostgresConnection"\n\
export Redis__ConnectionString=$"Redis_ConnectionString"\n\
dotnet ./SAVER_MDDS_POSTGRES.dll" > startup.sh
RUN chmod +x ./startup.sh

CMD [ "./startup.sh" ]
# ENTRYPOINT để chạy app
#ENTRYPOINT ["dotnet", "SAVER_MDDS_POSTGRES.dll"]


## See https://aka.ms/customizecontainer to learn how to customize your debug container and how Visual Studio uses this Dockerfile to build your images for faster debugging.
#
## This stage is used when running from VS in fast mode (Default for Debug configuration)
#FROM mcr.microsoft.com/dotnet/runtime:8.0 AS base
#USER app
#WORKDIR /app
#
#
## This stage is used to build the service project
#FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
#ARG BUILD_CONFIGURATION=Release
#WORKDIR /src
#COPY ["SAVER_MDDS_POSTGRES/SAVER_MDDS_POSTGRES.csproj", "SAVER_MDDS_POSTGRES/"]
#RUN dotnet restore "./SAVER_MDDS_POSTGRES/SAVER_MDDS_POSTGRES.csproj"
#COPY . .
#WORKDIR "/src/SAVER_MDDS_POSTGRES"
#RUN dotnet build "./SAVER_MDDS_POSTGRES.csproj" -c $BUILD_CONFIGURATION -o /app/build
#
## This stage is used to publish the service project to be copied to the final stage
#FROM build AS publish
#ARG BUILD_CONFIGURATION=Release
#RUN dotnet publish "./SAVER_MDDS_POSTGRES.csproj" -c $BUILD_CONFIGURATION -o /app/publish /p:UseAppHost=false
#
## This stage is used in production or when running from VS in regular mode (Default when not using the Debug configuration)
#FROM base AS final
#WORKDIR /app
#COPY --from=publish /app/publish .
#ENTRYPOINT ["dotnet", "SAVER_MDDS_POSTGRES.dll"]