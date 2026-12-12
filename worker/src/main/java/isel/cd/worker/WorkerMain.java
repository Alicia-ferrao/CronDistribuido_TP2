package isel.cd.worker;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.rabbitmq.client.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Worker sem estado. Consome jobs.<tipo>, executa e publica o resultado.
 *
 * Uso: WorkerMain <nome> [amqpUri] [modo]
 *   modo "log"    (fase 1): só regista o job (e dorme JOB_DURATION s)
 *   modo "docker" (fase 2): lança um contentor tp2-tasks por job
 *
 * Variáveis de ambiente opcionais: DATA_DIR (default /data), JOB_DURATION (s), JOB_FAIL (true).
 */
public class WorkerMain {

    static final String[] TYPES = {"report", "archive", "checksum"};
    static final Gson gson = new Gson();

    static String nome;
    static boolean modoDocker;
    static String dataDir = System.getenv().getOrDefault("DATA_DIR", "/data");
    static int duration = Integer.parseInt(System.getenv().getOrDefault("JOB_DURATION", "0"));
    static boolean fail = Boolean.parseBoolean(System.getenv().getOrDefault("JOB_FAIL", "false"));

    public static void main(String[] args) throws Exception {
        nome = args.length > 0 ? args[0] : "worker-1";
        String uri = args.length > 1 ? args[1] : "amqp://guest:guest@localhost:5672";
        modoDocker = args.length > 2 && args[2].equals("docker");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(uri);
        Connection conn = factory.newConnection();
        Channel consumerCh = conn.createChannel();
        Channel publisherCh = conn.createChannel();
        publisherCh.confirmSelect();

        consumerCh.exchangeDeclare("jobs", BuiltinExchangeType.DIRECT, true);
        publisherCh.exchangeDeclare("results", BuiltinExchangeType.FANOUT, true);
        consumerCh.basicQos(1);

        for (String tipo : TYPES) {
            consumerCh.queueDeclare("jobs." + tipo, true, false, false, null);
            consumerCh.queueBind("jobs." + tipo, "jobs", tipo);
            consumerCh.basicConsume(
                    "jobs." + tipo, false,
                    (tag, msg) -> handle(consumerCh, publisherCh, msg),
                    tag -> {});
        }
        System.out.println("[" + nome + "] pronto (modo " + (modoDocker ? "docker" : "log") + "), à espera de jobs...");
    }

    static void handle(Channel consumerCh, Channel publisherCh, Delivery msg) {
        long deliveryTag = msg.getEnvelope().getDeliveryTag();
        JsonObject job = gson.fromJson(new String(msg.getBody(), StandardCharsets.UTF_8), JsonObject.class);
        String execId = job.get("exec_id").getAsString();
        String taskId = job.get("task_id").getAsString();
        System.out.println("[" + nome + "] recebeu job " + execId + " (" + job.get("type").getAsString() + ")");

        String state;
        String resultPath = "";
        String error = "";
        try {
            if (modoDocker) {
                String[] r = runDocker(job);
                state = r[0];
                resultPath = r[1];
                error = r[2];
            } else {
                if (duration > 0) {
                    TimeUnit.SECONDS.sleep(duration);
                }
                state = fail ? "FAILED" : "DONE";
                if (fail) {
                    error = "Simulação de falha (JOB_FAIL=true)";
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            state = "FAILED";
            error = "Interrompido: " + e.getMessage();
        } catch (Exception e) {
            state = "FAILED";
            error = String.valueOf(e.getMessage());
        }

        JsonObject res = new JsonObject();
        res.addProperty("exec_id", execId);
        res.addProperty("task_id", taskId);
        res.addProperty("scheduled_time", job.get("scheduled_time").getAsLong());
        res.addProperty("state", state);
        res.addProperty("worker", nome);
        res.addProperty("result_path", resultPath);
        res.addProperty("error", error);

        try {
            synchronized (publisherCh) {
                publisherCh.basicPublish("results", "", MessageProperties.PERSISTENT_TEXT_PLAIN,
                        gson.toJson(res).getBytes(StandardCharsets.UTF_8));
                publisherCh.waitForConfirmsOrDie(10_000);
            }
            synchronized (consumerCh) {
                consumerCh.basicAck(deliveryTag, false);
            }
            System.out.println("[" + nome + "] " + execId + " -> " + state);
        } catch (Exception e) {
            System.err.println("[" + nome + "] falha ao publicar/ack " + execId + ": " + e.getMessage());
            try {
                synchronized (consumerCh) {
                    consumerCh.basicNack(deliveryTag, false, true);
                }
            } catch (Exception ignored) {
            }
        }
    }

    static String[] runDocker(JsonObject job) throws Exception {
        String taskId = job.get("task_id").getAsString();
        String type = job.get("type").getAsString();
        String execId = job.get("exec_id").getAsString();
        long scheduled = job.get("scheduled_time").getAsLong();

        String input = relativo(job.get("input_dir").getAsString());
        String output = "results/" + taskId + "/" + scheduled;

        Files.createDirectories(Path.of(dataDir, output));

        new ProcessBuilder("docker", "rm", "-f", "job-" + execId)
                .redirectErrorStream(true).start().waitFor();

        List<String> cmd = new ArrayList<>(List.of(
                "docker", "run", "--rm", "--name", "job-" + execId,
                "-v", dataDir + ":/data",
                "tp2-tasks:1.0", type, "--input", input, "--output", output));
        if (duration > 0) {
            cmd.add("--duration");
            cmd.add(String.valueOf(duration));
        }
        if (fail) {
            cmd.add("--fail");
        }

        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String saida = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        int code = p.waitFor();

        return code == 0
                ? new String[]{"DONE", output, ""}
                : new String[]{"FAILED", "", saida.isEmpty() ? ("exit code " + code) : saida};
    }

    static String relativo(String p) {
        return p.startsWith("/data/") ? p.substring("/data/".length()) : p;
    }
}