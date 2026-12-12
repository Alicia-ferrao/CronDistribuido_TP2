# Plano de validação final — TP2

Este documento regista as verificações a executar depois de compilar a versão-fonte atualizada nas três VMs.

## 1. Compilação

Na VM1, na raiz do projeto:

```bash
./gradlew clean build --no-daemon
```

Resultado esperado: `BUILD SUCCESSFUL`.

Confirmar os artefactos:

```bash
find . -path '*/build/libs/*.jar' -type f -printf '%p %s bytes\\n'
```

## 2. Distribuição

Copiar os JARs recém-compilados para as VMs2 e VM3. Não reutilizar JARs de versões anteriores.

Comparar os SHA-256 dos três JARs nas três máquinas:

```bash
sha256sum ~/deploy/*.jar
```

Os hashes devem coincidir entre as máquinas para cada componente.

## 3. Arranque

- RabbitMQ ativo na VM1.
- Spread ativo nas três VMs, com os nomes `s1`, `s2` e `s3`.
- Scheduler ativo nas três VMs.
- Worker ativo em cada máquina prevista para executar tarefas.
- Cliente gRPC ligado ao Scheduler.

Confirmar nos logs que existe uma única réplica líder com quórum e que apenas essa réplica ativa o consumidor da fila `results`.

## 4. Testes funcionais

1. Registar uma tarefa e confirmar que o `REGISTER` aparece nas três réplicas.
2. Aguardar uma execução e confirmar a sequência `DISPATCHED` → `DONE` (ou `FAILED` no teste de falha).
3. Confirmar que o resultado é refletido nas três réplicas.
4. Executar com `JOB_FAIL=true` e confirmar que o estado final é `FAILED` e contém a mensagem de erro.
5. Parar o Scheduler líder e confirmar nova eleição; o novo líder deve ativar o consumidor `results`.
6. Reiniciar a réplica parada e confirmar a sincronização do snapshot.
7. Enviar/forçar uma mensagem de resultado duplicada e confirmar que um estado terminal existente não é substituído.
8. Confirmar que a fila `results` não acumula mensagens após processamento normal.

## 5. Teste de publicação

A publicação dos jobs pelo Scheduler usa Publisher Confirms. O Scheduler só aplica e difunde `DISPATCHED` depois de o RabbitMQ confirmar a publicação. Se o broker rejeitar ou não confirmar a publicação, o método falha e a execução não é registada como `DISPATCHED` nessa tentativa.

## 6. Limites da validação

A compilação Java isolada dos ficheiros alterados pode ser usada como verificação rápida, mas não substitui `./gradlew clean build` nem os testes de integração nas três VMs. Registar no relatório apenas os testes efetivamente executados e os respetivos resultados.
