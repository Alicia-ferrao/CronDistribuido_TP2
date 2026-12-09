package isel.cd.scheduler;

public final class Topology {
    public static final String JOBS = "jobs";       // direct: routing key = tipo da tarefa
    public static final String RESULTS = "results"; // fanout (+ fila "results" consumida pelo scheduler)
    public static final String[] TYPES = {"report", "archive", "checksum"};
    private Topology() {}
}
