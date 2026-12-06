FROM mcr.microsoft.com/dotnet/runtime:9.0 AS prebuilt
WORKDIR /app
COPY ci-publish/ ./
EXPOSE 5000
ENTRYPOINT ["dotnet", "Server.dll"]

FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src
COPY Server.csproj ./
RUN dotnet restore
COPY . ./
RUN dotnet publish -c Release -o /app --no-restore
FROM mcr.microsoft.com/dotnet/runtime:9.0
WORKDIR /app
COPY --from=build /app ./
EXPOSE 5000
ENTRYPOINT ["dotnet", "Server.dll"]
