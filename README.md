# Cron Distribuído — TP2 (ISEL)

Repositório consolidado a partir dos dois arquivos fornecidos: a implementação Java/Gradle e os artefactos oficiais de apoio do TP2 (tarefas Docker, dados, enunciado e `SchedulerMock.java`).

## Estrutura

```text
CronDistribuido_TP2/
├── client/                 # Cliente gRPC
├── contracts/              # Contratos Protocol Buffers
├── scheduler/              # Serviço de agendamento
├── worker/                 # Workers e execução de tarefas
├── tasks/                  # Imagem Docker e código das tarefas report/archive/checksum
├── data.zip                # Dados de entrada fornecidos para o TP2
├── docs/
│   ├── cron-distribuido-fases-fase-1-2-3.md  # Enunciado/material das fases
│   ├── SchedulerMock.java                  # Exemplo fornecido
│   └── README_IMPLEMENTACAO_ORIGINAL.md    # Notas originais da implementação
├── gradle/                 # Gradle Wrapper
├── build.gradle.kts
├── settings.gradle.kts
├── gradlew
└── gradlew.bat
```

## Componentes

- **Client / Scheduler / Worker:** implementação Java organizada como projeto Gradle multi-módulo.
- **Contracts:** definição gRPC em `contracts/src/main/proto/scheduler.proto`.
- **Tasks:** `tasks/Dockerfile` constrói a imagem `tp2-tasks:1.0`, que disponibiliza os tipos `report`, `archive` e `checksum`.
- **Dados:** `data.zip` contém os dados de entrada e a estrutura inicial de resultados. Consultar `tasks/README.md` e o material em `docs/` antes de extrair ou executar.

## Requisitos conhecidos

- JDK 21 (configurado no Gradle Toolchain).
- Docker para construir/executar a imagem de tarefas.
- RabbitMQ para a comunicação entre scheduler e workers.
- Gradle Wrapper incluído no repositório.

## Compilar o projeto Java

Em Linux/macOS/WSL:

```bash
chmod +x gradlew
./gradlew build
```

Em Windows:

```powershell
.\gradlew.bat build
```

## Construir a imagem das tarefas

A partir da raiz do repositório:

```bash
docker build -t tp2-tasks:1.0 ./tasks
```

A utilização da imagem, os argumentos e os códigos de saída estão descritos em [`tasks/README.md`](tasks/README.md).

## Dados de entrada

O arquivo fornecido é [`data.zip`](data.zip). Antes de o extrair, consultar o enunciado e o README das tarefas para confirmar o diretório de destino esperado no ambiente de execução. Na infraestrutura GlusterFS preparada para o laboratório, o ponto de montagem atualmente utilizado é `/mnt/tp2vol`; o enunciado pode referir `/data`, pelo que a configuração final dos workers deverá manter estes caminhos consistentes.

## Documentação

- [Material das fases do TP2](docs/cron-distribuido-fases-fase-1-2-3.md)
- [README das tarefas Docker](tasks/README.md)
- [SchedulerMock.java](docs/SchedulerMock.java)
- [Notas originais da implementação](docs/README_IMPLEMENTACAO_ORIGINAL.md)

## Nota sobre o estado do trabalho

Este repositório reúne os ficheiros dos dois ZIPs fornecidos. A inclusão dos ficheiros não significa, por si só, que todas as fases estejam implementadas ou validadas. A implementação, a integração com RabbitMQ, Spread e GlusterFS e os testes distribuídos devem ser verificados fase a fase, de acordo com o enunciado.
