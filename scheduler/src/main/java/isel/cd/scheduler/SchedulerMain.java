package isel.cd.scheduler;

import com.rabbitmq.client.*;
import io.grpc.Server;
import io.grpc.ServerBuilder;

/**
 * Scheduler (fases 1 e 2: uma única réplica, sem eleição de líder).
 * Uso: SchedulerMain [amqpUri] [portoGrpc]
 */
public class SchedulerMain {

    public static void main(String[] args) throws Exception {
        String uri = args.length > 0 ? args[0] : "amqp://guest:guest@localhost:5672";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 50051;

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri);
        Connection conn = factory.newConnection();
        Channel ch = conn.createChannel();

        // Topologia (declarações idempotentes: workers e scheduler declaram o mesmo)
        ch.exchangeDeclare(Topology.JOBS, BuiltinExchangeType.DIRECT, true);
        for (String tipo : Topology.TYPES) {
            ch.queueDeclare("jobs." + tipo, true, false, false, null);
            ch.queueBind("jobs." + tipo, Topology.JOBS, tipo);
        }
        ch.exchangeDeclare(Topology.RESULTS, BuiltinExchangeType.FANOUT, true);
        ch.queueDeclare(Topology.RESULTS, true, false, false, null);
        ch.queueBind(Topology.RESULTS, Topology.RESULTS, "");

        SchedulerService service = new SchedulerService(ch);

        // Consumir resultados dos workers (ack manual: só depois de atualizar o estado)
        ch.basicConsume(Topology.RESULTS, false, (tag, msg) -> {
            try {
                service.onResult(new String(msg.getBody(), java.nio.charset.StandardCharsets.UTF_8));
            } finally {
                ch.basicAck(msg.getEnvelope().getDeliveryTag(), false);
            }
        }, tag -> {});

        service.start();   // ciclo de disparo (tick de 1 s)

        Server server = ServerBuilder.forPort(port).addService(service).build().start();
        System.out.println("Scheduler a escutar gRPC no porto " + port + ", RabbitMQ em " + uri);
        server.awaitTermination();
    }
}
