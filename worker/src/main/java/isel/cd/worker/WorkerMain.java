package isel.cd.worker;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.rabbitmq.client.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.concurrent.TimeUnit;

/**
 * Worker sem estado. Consome jobs.<tipo>, executa e publica o resultado.
 *
 * Uso: WorkerMain <nome> [amqpUri] [modo]
 *   modo "log"    (fase 1): só regista o job (e dorme JOB_DURATION s, para simular trabalho)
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
        Channel ch = conn.createChannel();

        ch.exchangeDeclare("jobs", BuiltinExchangeType.DIRECT, true);
        ch.exchangeDeclare("results", BuiltinExchangeType.FANOUT, true);
        ch.basicQos(1);   // um job de cada vez: o trabalho distribui-se pelos workers livres

        for (String tipo : TYPES) {
            ch.queueDeclare("jobs." + tipo, true, false, false, null);
            ch.queueBind("jobs." + tipo, "jobs", tipo);
            ch.basicConsume("jobs." + tipo, false, (tag, msg) -> {
                handle(ch, msg);
            }, tag -> {});
        }
        System.out.println("[" + nome + "] pronto (modo " + (modoDocker ? "docker" : "log") + "), à espera de jobs...");
    }

    static void handle(Channel ch, Delivery msg) throws IOException {
        JsonObject job = gson.fromJson(new String(msg.getBody(), StandardCharsets.UTF_8), JsonObject.class);
        String execId = job.get("exec_id").getAsString();
        System.out.println("[" + nome + "] recebeu job " + execId + " (" + job.get("type").getAsString() + ")");

        String state, resultPath = "", error = "";
        try {
            if (modoDocker) {
                String[] r = runDocker(job);          // {estado, resultPath, erro}
                state = r[0]; resultPath = r[1]; error = r[2];
            } else {
                TimeUnit.SECONDS.sleep(duration);     // fase 1: só simula
                state = "DONE";
            }
        } catch (Exception e) {
            state = "FAILED";
            error = String.valueOf(e.getMessage());
        }

        JsonObject res = new JsonObject();
        res.addProperty("exec_id", execId);
        res.addProperty("task_id", job.get("task_id").getAsString());
        res.addProperty("state", state);
        res.addProperty("worker", nome);
        res.addProperty("result_path", resultPath);
        res.addProperty("error", error);

        // 1) publicar o resultado, 2) só depois ack do job (at-least-once)
        ch.basicPublish("results", "", null, gson.toJson(res).getBytes(StandardCharsets.UTF_8));
        ch.basicAck(msg.getEnvelope().getDeliveryTag(), false);
        System.out.println("[" + nome + "] " + execId + " -> " + state);
    }

    /** Fase 2: um contentor tp2-tasks por job. Devolve {estado, result_path, erro}. */
    static String[] runDocker(JsonObject job) throws Exception {
        String taskId = job.get("task_id").getAsString();
        String type = job.get("type").getAsString();
        String execId = job.get("exec_id").getAsString();
        long scheduled = job.get("scheduled_time").getAsLong();

        // caminhos dentro do contentor são relativos a /data
        String input = relativo(job.get("input_dir").getAsString());
        String output = "results/" + taskId + "/" + scheduled;

        // o worker é dono das pastas de resultado (reutiliza se já existir: re-execução)
        Files.createDirectories(Path.of(dataDir, output));

        // contentor deixado por um worker que morreu a meio
        new ProcessBuilder("docker", "rm", "-f", "job-" + execId).redirectErrorStream(true).start().waitFor();

        java.util.List<String> cmd = new java.util.ArrayList<>(java.util.List.of(
                "docker", "run", "--rm", "--name", "job-" + execId, "-v", dataDir + ":/data",
                "tp2-tasks:1.0", type, "--input", input, "--output", output));
        if (duration > 0) { cmd.add("--duration"); cmd.add(String.valueOf(duration)); }
        if (fail) cmd.add("--fail");

        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String saida = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        int code = p.waitFor();

        return code == 0 ? new String[]{"DONE", output, ""} : new String[]{"FAILED", "", saida};
    }

    static String relativo(String p) {
        return p.startsWith("/data/") ? p.substring("/data/".length()) : p;
    }
}
