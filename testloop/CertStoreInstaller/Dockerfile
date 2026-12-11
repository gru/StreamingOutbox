# CertStoreInstaller: multi-stage build .NET 8 (строго net8.0).
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

# Слой restore кэшируется отдельно от исходников
COPY CertStoreInstaller.csproj .
RUN dotnet restore CertStoreInstaller.csproj

COPY . .
RUN dotnet publish CertStoreInstaller.csproj -c Release -o /app /p:UseAppHost=false

# Тот же базовый образ и тот же пользователь app (uid 1654, HOME=/home/app), что у
# cdc-outbox: хранилище сертификатов пользователя .NET живёт в домашнем каталоге
FROM mcr.microsoft.com/dotnet/aspnet:8.0
# Каталог хранилища создаётся владельцем app — том с хранилищем наследует права
RUN mkdir -p /home/app/.dotnet/corefx/cryptography/x509stores \
    && chown -R app:app /home/app/.dotnet
WORKDIR /app
COPY --from=build /app .
USER app
ENTRYPOINT ["dotnet", "CertStoreInstaller.dll"]
