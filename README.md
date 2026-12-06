# Bank Transaction Service

Reactive Spring Boot microservice for account deposits and withdrawals, credit payments, card consumptions, and transaction history. It uses RxJava 3, MongoDB, an OpenAPI-generated REST contract, and a hexagonal structure with domain, application ports, and REST/Mongo/account-service/credit-service adapters.

## Requirements

- Java 17
- MongoDB
- Config Server and the shared `bank-config-repo`
- Account Service and Credit Service running at their configured URLs
- Maven Wrapper included in this repository

## Configuration

The application name and Config Server import are the only bootstrap settings kept in this repository. The API base path (`/api/v1`) is declared by the REST controller. The listening port, MongoDB URI/index setting, Account Service URL, and Credit Service URL are provided by `bank-config-repo/transaction-service.yml`.

For local development, the shared configuration defaults to port `8084`, MongoDB at `mongodb://localhost:27017/db_transactions`, Account Service at `http://localhost:8082/api/v1/accounts`, and Credit Service at `http://localhost:8083/api/v1/credits`. Override values with environment variables such as `CONFIG_SERVER_URL`, `TRANSACTION_SERVER_PORT`, `MONGODB_TRANSACTION_URI`, `ACCOUNT_SERVICE_URL`, and `CREDIT_SERVICE_URL`; do not commit credentials or environment-specific secrets.

## Phase 1 behavior

- Implements the OpenAPI transaction CRUD routes, deposits, withdrawals, credit payments, card consumptions, and product movement history.
- Validates account balances, savings monthly movement limits, and fixed-term operation day/one-movement-per-month rules.
- Validates available credit and debt for card consumptions and credit payments.
- Updates account or credit product balances through their own service APIs; it never accesses their databases directly.
- Updating or deleting a transaction reconciles the associated product balance. If a local save/delete fails after a remote balance change, the service attempts a compensating update.
- Handwritten production classes and methods document their responsibilities and contracts with Javadoc. Lambdas, method references, RxJava streams, and Java Stream are used for reactive flows and collection mapping.
- Source code is maintained in the GitHub repository: https://github.com/BryanPool99/bank-transaction-service

## OpenAPI code generation

The contract is `src/main/resources/openapi/transaction-service-openapi.yml`. OpenAPI Generator creates the REST interfaces and request/response models during `generate-sources`; generated files live under `target/` and must not be edited manually.

```powershell
.\mvnw.cmd clean generate-sources
```

## Run and test

Start MongoDB, Config Server, Account Service, and Credit Service, then run:

```powershell
.\mvnw.cmd spring-boot:run
.\mvnw.cmd test
```
