
package isel.cd.scheduler;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

/**
 * Política determinística de eleição do Scheduler.
 *
 * O líder é o membro com o nome lexicograficamente menor.
 * Para um cluster fixo de três réplicas, exige-se maioria (2).
 *
 * Esta classe não depende do transporte Spread.
 */
public final class ElectionPolicy {

    public static final int REQUIRED_QUORUM = 2;

    public record Decision(
            boolean hasQuorum,
            String leaderName,
            List<String> members,
            boolean isNewJoiner
    ) { }

    private final String localReplicaName;
    private boolean joinedOnce;

    public ElectionPolicy(String localReplicaName) {
        if (localReplicaName == null || localReplicaName.isBlank()) {
            throw new IllegalArgumentException(
                    "O nome da réplica não pode ser vazio"
            );
        }

        this.localReplicaName = localReplicaName.trim();
    }

    /**
     * Avalia a vista atual do grupo Spread.
     */
    public synchronized Decision evaluate(
            Collection<String> currentMembers
    ) {
        TreeSet<String> sorted = new TreeSet<>();

        if (currentMembers != null) {
            for (String member : currentMembers) {
                if (member != null && !member.isBlank()) {
                    sorted.add(member.trim());
                }
            }
        }

        List<String> members = Collections.unmodifiableList(
                new ArrayList<>(sorted)
        );

        boolean containsLocal = sorted.contains(localReplicaName);

        boolean isNewJoiner = containsLocal && !joinedOnce;

        if (containsLocal) {
            joinedOnce = true;
        }

        return new Decision(
                members.size() >= REQUIRED_QUORUM,
                members.isEmpty() ? null : members.get(0),
                members,
                isNewJoiner
        );
    }

    /**
     * Extrai o último elemento de uma representação Spread.
     *
     * Exemplos:
     * #u1#s1 -> s1
     * #u2#s2 -> s2
     * #s1#01 -> 01
     */
    public static String extractReplicaName(String spreadGroupName) {

        if (spreadGroupName == null) {
            return null;
        }

        String value = spreadGroupName.trim();

        if (value.isEmpty()) {
            return null;
        }

        if (value.startsWith("#")) {
            int idx = value.lastIndexOf('#');

            if (idx >= 0 && idx < value.length() - 1) {
                return value.substring(idx + 1);
            }

            return null;
        }

        return value;
    }

    /**
     * Extrai o nome da réplica de um grupo privado Spread.
     *
     * Exemplos:
     * #s1#localhost -> s1
     * #s2#localhost -> s2
     * #s3#localhost -> s3
     */
    public static String extractReplicaNameFromPrivateGroup(
            String privateGroupName
    ) {

        if (privateGroupName == null) {
            return null;
        }

        String value = privateGroupName.trim();

        if (value.isEmpty()) {
            return null;
        }

        if (value.startsWith("#")) {
            int first = value.indexOf('#', 1);

            if (first > 1) {
                return value.substring(1, first);
            }

            return null;
        }

        return value;
    }
}
