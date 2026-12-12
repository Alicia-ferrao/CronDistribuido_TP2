# Correção da identificação das réplicas Spread

## Problema observado

Na execução local, `SpreadGroup.toString()` apresentou o identificador `#s1#localhost`. A função histórica `ElectionPolicy.extractReplicaName()` era testada com o formato `#u1#s1`, no qual o nome pretendido é o último componente. Os dois formatos têm semânticas diferentes e não devem ser tratados pela mesma regra.

## Alteração aplicada

- `extractReplicaName()` mantém o contrato anterior (`#u1#s1` -> `s1`) para preservar os testes existentes.
- `extractReplicaNameFromPrivateGroup()` trata o formato observado na execução (`#s1#localhost` -> `s1`).
- `SpreadCoordinator.handleMembership()` usa explicitamente o segundo método.
- Foi acrescentado um teste unitário para `#s1#localhost`, `#s2#localhost` e `#s3#localhost`.

## Verificações efetuadas nesta preparação

- Compilação Java dos ficheiros-fonte do módulo `scheduler` com JDK 21, usando as dependências já empacotadas em `deploy/scheduler.jar`: concluída.
- Compilação Java dos ficheiros-fonte do módulo `client` com JDK 21, usando as dependências já empacotadas em `deploy/client.jar`: concluída.
- Compilação Java dos ficheiros-fonte do módulo `worker` com JDK 21, usando as dependências já empacotadas em `deploy/worker.jar`: concluída.
- Teste executável isolado da extração legada, extração do identificador Spread observado, eleição lexicográfica e quórum: concluído com sucesso.
- `deploy/scheduler.jar` atualizado com as classes Scheduler compiladas a partir dos fontes desta versão.
- Checksums SHA-256 dos JARs em `deploy/` regenerados.

## Limitações da validação

O Gradle Wrapper não conseguiu descarregar Gradle 9.7.1 neste ambiente porque `services.gradle.org` não estava acessível (erro DNS `UnknownHostException`). Por isso, não se afirma que `./gradlew clean build` ou a suite JUnit completa tenham sido executados nesta preparação.

Também não foram executados aqui testes de integração com um daemon Spread real, três réplicas Scheduler, RabbitMQ, Workers, Docker e GlusterFS. Esses testes dependem da infraestrutura do utilizador. A correção da extração resolve o formato observado, mas não substitui a validação distribuída de ponta a ponta.
