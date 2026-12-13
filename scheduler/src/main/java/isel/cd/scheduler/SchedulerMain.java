package isel.cd.scheduler;

import com.rabbitmq.client.*;
import java.net.InetSocketAddress;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;

/**
 * Uso: SchedulerMain <replicaName> <spreadDaemon> [amqpUri] [portoGrpc]
 * Exemplo: SchedulerMain s1 4803@localhost amqp://tp2:<password>@10.142.0.2:5672/%2F 50051
 */
public class SchedulerMain {

    public static void main(String[] args) throws Exception {
        String replicaName = args.length > 0 ? args[0] : "s1";
        String spreadDaemon = args.length > 1 ? args[1] : "4803@localhost";
        String uri = args.length > 2 ? args[2] : "amqp://guest:guest@localhost:5672";
        int port = args.length > 3 ? Integer.parseInt(args[3]) : 50051;
        String bindAddress = System.getenv().getOrDefault("GRPC_BIND_ADDRESS", "0.0.0.0");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri);
        Connection conn = factory.newConnection();
        Channel publisherCh = conn.createChannel();

        publisherCh.confirmSelect();

        publisherCh.exchangeDeclare(Topology.JOBS, BuiltinExchangeType.DIRECT, true);
        for (String tipo : Topology.TYPES) {
            publisherCh.queueDeclare("jobs." + tipo, true, false, false, null);
            publisherCh.queueBind("jobs." + tipo, Topology.JOBS, tipo);
        }
        publisherCh.exchangeDeclare(Topology.RESULTS, BuiltinExchangeType.FANOUT, true);
        publisherCh.queueDeclare(Topology.RESULTS, true, false, false, null);
        publisherCh.queueBind(Topology.RESULTS, Topology.RESULTS, "");

        SchedulerService service = new SchedulerService(conn, publisherCh);
        SpreadCoordinator coordinator = new SpreadCoordinator(replicaName, spreadDaemon, "sched", service);
        service.setSpread(coordinator);

        coordinator.connectAndJoin();
        service.start();

        Server server = NettyServerBuilder
                .forAddress(new InetSocketAddress(bindAddress, port))
                .addService(service)
                .build()
                .start();
        System.out.println("[" + replicaName + "] gRPC em " + bindAddress + ":" + port
                + ", Spread " + spreadDaemon + ", RabbitMQ configurado.");
        server.awaitTermination();
    }
}