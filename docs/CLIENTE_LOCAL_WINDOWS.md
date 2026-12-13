# Executar o cliente gRPC nos computadores pessoais

O guião de apresentação determina que as três VMs GCP executam Spread, Scheduler, Workers, RabbitMQ e GlusterFS, enquanto as instâncias do Client gRPC são executadas nos computadores pessoais dos elementos do grupo.

## 1. Requisitos no computador pessoal

- Windows 10/11 (ou Linux/macOS).
- Java/JDK 21 instalado e disponível no `PATH` (`java -version`).
- `deploy/client.jar` copiado juntamente com o projeto, ou o ZIP extraído.
- Ligação à Internet.

O cliente é um JAR executável e não necessita de IntelliJ, Gradle ou instalação do código-fonte no computador pessoal.

## 2. Preparar o Scheduler na VM GCP

O Scheduler que recebe os pedidos gRPC tem de escutar numa interface acessível pela rede. A aplicação usa `GRPC_BIND_ADDRESS`, cujo valor predefinido é `0.0.0.0`, e a porta predefinida `50051`.

Na VM escolhida, iniciar o Scheduler normalmente. Confirmar no log a linha `gRPC em 0.0.0.0:50051` e na VM:

```bash
sudo ss -lntp | grep 50051
```

Obter o endereço IP externo da VM na consola GCP. O endereço `10.142.0.x` é privado e **não pode ser usado diretamente a partir de um computador pessoal fora da VPC**.

## 3. Regra de firewall GCP

Criar uma regra de entrada TCP para a porta `50051`, aplicada apenas às VMs que executam Scheduler e limitada aos endereços IP públicos dos computadores dos elementos do grupo (origens `/32`). Se o cliente tiver de se ligar a s2 ou s3 durante a demonstração de failover, aplicar a regra também a essas VMs.

Não expor à Internet as portas internas do RabbitMQ (`5672`), Spread (`4803`) nem GlusterFS. Estas comunicações devem permanecer na rede privada entre as VMs.

O serviço gRPC desta versão usa plaintext, sem autenticação TLS. Por isso, a regra de firewall deve ficar limitada às origens autorizadas e ser removida/restringida depois da demonstração.

## 4. Executar no Windows

A partir da raiz do projeto extraído, abrir PowerShell ou CMD:

```powershell
java -version
java -jar .\deploy\client.jar IP_PUBLICO_DA_VM1:50051
```

Alternativamente, executar `client\run-client.bat`; o script pede o endereço do Scheduler. Também se pode definir previamente:

```powershell
$env:SCHEDULER_TARGET = "IP_PUBLICO_DA_VM1:50051"
java -jar .\deploy\client.jar
```

Substituir `IP_PUBLICO_DA_VM1` pelo endereço IP externo real da VM. Não usar literalmente o marcador.

## 5. Executar em Linux/macOS

```bash
export SCHEDULER_TARGET="IP_PUBLICO_DA_VM1:50051"
java -jar deploy/client.jar
```

Ou passar o destino diretamente:

```bash
java -jar deploy/client.jar IP_PUBLICO_DA_VM1:50051
```

## 6. Comandos disponíveis

```text
registar <report|archive|checksum> <segundos> <input_dir>
agora <taskId>
tarefas
historico <taskId>
ajuda
sair
```

O cliente apresenta também as atualizações recebidas através de `WatchExecutions`.

## 7. Durante a falha do Scheduler líder

Se o Scheduler ao qual o cliente está ligado for terminado, essa ligação gRPC cai. Para continuar a demonstração, reiniciar o cliente apontando-o ao endereço externo de outra VM cujo Scheduler esteja ativo (por exemplo, VM2/s2). O estado deve ser consultado através de `tarefas` e `historico` depois da ligação à réplica sobrevivente.

## 8. Diagnóstico rápido

- `Connection refused`: confirmar que o Scheduler está ativo e a escutar na porta `50051`.
- Timeout: confirmar IP externo, regra de firewall GCP, firewall do sistema operativo e conectividade.
- `UNAVAILABLE`: confirmar o destino e que o processo Scheduler não foi terminado.
- Erro de provider/load balancer gRPC: usar o `client.jar` atualizado em `deploy/`; os descritores `META-INF/services/io.grpc.LoadBalancerProvider` e `META-INF/services/io.grpc.NameResolverProvider` devem incluir, respetivamente, `io.grpc.internal.PickFirstLoadBalancerProvider` e `io.grpc.internal.DnsNameResolverProvider`.
